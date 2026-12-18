// ==================== IMPORT MODULES ====================
// Import P2P Swarm module for peer-to-peer chunk sharing
import('./swarm.js').then(() => {
    console.log('[System] Swarm module loaded successfully');
}).catch(err => {
    console.warn('[System] Failed to load swarm module:', err);
    // Continue without swarm if loading fails
    swarmEnabled = false;
});

const downloadJobs = new Map();
const probingDownloadIds = new Set();
const exportDownloadMap = new Map();
let activeJobId = null;
let jobSequence = 0;

const MAX_CHUNK_RETRIES = 5;
const REQUEST_TIMEOUT_MS = 30000;
const PARTIAL_FLUSH_INTERVAL_MS = 2000;
const PARTIAL_FLUSH_MIN_BYTES = 256 * 1024;

let swarmEnabled = true; // Enable P2P swarm by default
let popupWindowId = null;
let isCreatingPopup = false;

function generateJobId(nativeDownloadId = null) {
    jobSequence += 1;
    const suffix = nativeDownloadId !== null && nativeDownloadId !== undefined ? nativeDownloadId : Date.now();
    return `job_${suffix}_${jobSequence}`;
}

function createDownloadJob({
    id,
    nativeDownloadId = null,
    url,
    filename = "downloaded_file",
    mimeType = "application/octet-stream",
    totalBytes,
    validators = null,
    chunkSize,
    activeThreads,
    chunks = []
}) {
    const job = {
        id: id || generateJobId(nativeDownloadId),
        nativeDownloadId,
        url,
        filename,
        mimeType,
        totalBytes,
        validators: validators || { strongETag: null, etag: null, lastModified: null, ifRange: null },
        status: "downloading",
        isDownloading: true,
        isPaused: false,
        downloadCompleted: false,
        errorMessage: null,
        chunkSize,
        activeThreads,
        chunkQueue: chunks.map(c => ({ start: c.start, end: c.end, retryCount: c.retryCount || 0 })),
        results: [],
        completedBytes: 0,
        threadProgress: {},
        globalDownloadedBytes: 0,
        sessionDownloadedBytes: 0,
        startTime: Date.now(),
        lastProgressBroadcastTime: 0,
        lastCheckpointTime: 0,
        broadcastTimeoutId: null,
        bandwidthDetector: new BandwidthDetector(),
        workerPoolGeneration: 0,
        activeWorkers: new Map(),
        poolPromise: null,
        pausePromise: null,
        resumePromise: null,
        stopPromise: null,
        exportDownloadId: null,
        createdAt: Date.now(),
        updatedAt: Date.now()
    };
    downloadJobs.set(job.id, job);
    activeJobId = job.id;
    return job;
}

function getTargetJob(message = null) {
    if (message?.downloadId && downloadJobs.has(message.downloadId)) {
        return downloadJobs.get(message.downloadId);
    }
    if (activeJobId && downloadJobs.has(activeJobId)) {
        return downloadJobs.get(activeJobId);
    }
    // Fallback to most recently added non-stopped job
    const jobs = Array.from(downloadJobs.values()).reverse();
    return jobs.find(j => j.status !== "stopped") || jobs[0] || null;
}

function recomputeJobDownloadedBytes(job) {
    let inFlight = 0;
    for (const worker of job.activeWorkers.values()) {
        inFlight += worker.downloaded || 0;
    }
    job.globalDownloadedBytes = Math.min(job.totalBytes, job.completedBytes + inFlight);
    return job.globalDownloadedBytes;
}

// ==================== HTTP RANGE & METADATA HELPERS ====================
function parsePositiveIntegerHeader(value) {
    if (value === null || value === undefined) return null;
    const trimmed = String(value).trim();
    if (!/^\d+$/.test(trimmed)) return null;
    const num = Number(trimmed);
    if (!Number.isSafeInteger(num) || num <= 0) return null;
    return num;
}

function parseContentRange(headerValue) {
    if (typeof headerValue !== "string") return null;
    const match = /^bytes\s+(\d+)-(\d+)\/(\d+|\*)$/i.exec(headerValue.trim());
    if (!match) return null;

    const start = Number(match[1]);
    const end = Number(match[2]);
    const total = match[3] === "*" ? null : Number(match[3]);

    if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) || start < 0 || end < start) {
        return null;
    }
    if (total !== null && (!Number.isSafeInteger(total) || total <= 0 || end >= total)) {
        return null;
    }
    return { start, end, total };
}

function isStrongETag(etag) {
    if (typeof etag !== "string") return false;
    const trimmed = etag.trim();
    return trimmed.length > 0 && !trimmed.startsWith("W/");
}

function selectFileValidators(headers) {
    const rawETag = headers?.get("ETag");
    const rawLastModified = headers?.get("Last-Modified");
    const etag = rawETag && rawETag.trim() ? rawETag.trim() : null;
    const strongETag = isStrongETag(etag) ? etag : null;
    const lastModified = rawLastModified && rawLastModified.trim() ? rawLastModified.trim() : null;
    // RFC 9110 §13.1.5: If-Range requires a strong ETag or HTTP-date, never a weak ETag
    const ifRange = strongETag || lastModified || null;
    return { strongETag, etag, lastModified, ifRange };
}

function validateFragmentResponse(response, expectedStart, expectedEnd, expectedTotal, validators) {
    const expectedLength = expectedEnd - expectedStart + 1;

    if (response.status === 200) {
        return {
            ok: false,
            reason: validators?.ifRange
                ? "Server returned 200 OK to If-Range (remote file changed)"
                : "Server returned 200 OK instead of 206 Partial Content",
            fileChanged: Boolean(validators?.ifRange),
            fatalRangeUnsupported: !validators?.ifRange
        };
    }

    if (response.status !== 206) {
        return {
            ok: false,
            reason: `HTTP ${response.status}`,
            fileChanged: false,
            fatalStatus: [401, 403, 404, 416].includes(response.status) ? response.status : null
        };
    }

    const contentRangeHeader = response.headers?.get("Content-Range");
    const parsedRange = parseContentRange(contentRangeHeader);
    if (!parsedRange || parsedRange.total === null) {
        return { ok: false, reason: `Invalid or missing Content-Range: ${contentRangeHeader}`, fileChanged: false };
    }
    if (parsedRange.start !== expectedStart || parsedRange.end !== expectedEnd) {
        return {
            ok: false,
            reason: `Content-Range mismatch: expected ${expectedStart}-${expectedEnd}, got ${parsedRange.start}-${parsedRange.end}`,
            fileChanged: false
        };
    }
    if (parsedRange.total !== expectedTotal) {
        return {
            ok: false,
            reason: `Total size mismatch: expected ${expectedTotal}, got ${parsedRange.total}`,
            fileChanged: true
        };
    }

    const contentLengthHeader = response.headers?.get("Content-Length");
    if (contentLengthHeader !== null && contentLengthHeader !== undefined) {
        const parsedLength = parsePositiveIntegerHeader(contentLengthHeader);
        if (parsedLength !== expectedLength) {
            return {
                ok: false,
                reason: `Content-Length mismatch: expected ${expectedLength}, got ${contentLengthHeader}`,
                fileChanged: false
            };
        }
    }

    const respETagRaw = response.headers?.get("ETag");
    const respETag = respETagRaw && respETagRaw.trim() ? respETagRaw.trim() : null;
    if (validators?.etag && respETag && respETag !== validators.etag) {
        return { ok: false, reason: "ETag changed mid-download", fileChanged: true };
    }

    const respLMRaw = response.headers?.get("Last-Modified");
    const respLM = respLMRaw && respLMRaw.trim() ? respLMRaw.trim() : null;
    if (!validators?.strongETag && validators?.lastModified && respLM && respLM !== validators.lastModified) {
        return { ok: false, reason: "Last-Modified changed mid-download", fileChanged: true };
    }

    return { ok: true, expectedLength };
}

function sanitizeFilename(name) {
    let cleaned = String(name || "")
        .split(/[\\/]/)
        .pop()
        .replace(/[<>:"/\\|?*\x00-\x1f]+/g, "_")
        .trim();
    if (!cleaned || cleaned === "." || cleaned === "..") {
        return "download";
    }
    return cleaned;
}

function parseContentDispositionFilename(contentDisposition) {
    if (typeof contentDisposition !== "string" || !contentDisposition) return null;

    // Prefer RFC 5987 / 6266 filename*
    const extMatch = /filename\*\s*=\s*(?:[a-zA-Z0-9_-]+)?'[^']*'([^;\r\n]+)/i.exec(contentDisposition);
    if (extMatch && extMatch[1]) {
        const raw = extMatch[1].trim().replace(/^["']|["']$/g, "");
        try {
            return sanitizeFilename(decodeURIComponent(raw));
        } catch (_) {
            return sanitizeFilename(raw);
        }
    }

    const plainMatch = /filename\s*=\s*(?:"([^"]+)"|'([^']+)'|([^;\r\n]+))/i.exec(contentDisposition);
    const value = plainMatch ? (plainMatch[1] || plainMatch[2] || plainMatch[3]) : null;
    return value ? sanitizeFilename(value) : null;
}

function extractFilename({ contentDisposition, url, downloadItemFilename, mimeType }) {
    let name = parseContentDispositionFilename(contentDisposition);

    if (!name && downloadItemFilename) {
        const candidate = sanitizeFilename(downloadItemFilename);
        if (candidate && candidate !== "download") {
            name = candidate;
        }
    }

    if (!name && url) {
        try {
            const pathname = new URL(url).pathname;
            const lastSeg = pathname.substring(pathname.lastIndexOf("/") + 1);
            if (lastSeg) {
                let decoded = lastSeg;
                try {
                    decoded = decodeURIComponent(lastSeg);
                } catch (_) {}
                const candidate = sanitizeFilename(decoded);
                if (candidate && candidate !== "download") {
                    name = candidate;
                }
            }
        } catch (_) {}
    }

    if (!name) {
        name = "download";
    }

    const cleanMime = (mimeType || "").split(";")[0].trim().toLowerCase();
    if (!name.includes(".") && cleanMime) {
        const mimeExtensions = {
            "application/pdf": ".pdf",
            "application/zip": ".zip",
            "application/x-zip-compressed": ".zip",
            "video/mp4": ".mp4",
            "image/jpeg": ".jpg",
            "image/png": ".png",
            "application/x-msdownload": ".exe",
            "application/vnd.microsoft.portable-executable": ".exe"
        };
        if (mimeExtensions[cleanMime]) {
            name += mimeExtensions[cleanMime];
        } else if (cleanMime.includes("pdf")) {
            name += ".pdf";
        } else if (cleanMime.includes("zip")) {
            name += ".zip";
        } else if (cleanMime.includes("mp4")) {
            name += ".mp4";
        } else if (cleanMime.includes("jpeg") || cleanMime.includes("jpg")) {
            name += ".jpg";
        } else if (cleanMime.includes("png")) {
            name += ".png";
        } else if (cleanMime.includes("msdownload") || cleanMime.includes("exe")) {
            name += ".exe";
        }
    }

    return sanitizeFilename(name);
}

function isEligibleDownload(downloadItem) {
    if (!downloadItem) return false;
    const targetUrl = downloadItem.finalUrl || downloadItem.url || "";
    if (!/^https?:\/\//i.test(targetUrl)) return false;
    if (downloadItem.byExtensionId === chrome.runtime.id) return false;
    if (downloadItem.state && downloadItem.state !== "in_progress") return false;
    if (downloadItem.totalBytes === 0) return false;
    if (downloadItem.id !== undefined && probingDownloadIds.has(downloadItem.id)) return false;
    return true;
}

async function probeDownloadSupport(url, fallbackTotalBytes = null) {
    let headHeaders = null;
    let headLength = null;

    try {
        const headRes = await fetch(url, {
            method: "HEAD",
            credentials: "include",
            signal: AbortSignal.timeout(15000)
        });

        if (headRes.ok) {
            headHeaders = headRes.headers;
            const acceptRanges = headRes.headers.get("Accept-Ranges");
            if (acceptRanges && acceptRanges.trim().toLowerCase() === "none") {
                return { supported: false, reason: "Server explicitly advertises Accept-Ranges: none" };
            }
            const rawCL = headRes.headers.get("Content-Length");
            if (rawCL !== null) {
                headLength = parsePositiveIntegerHeader(rawCL);
                if (headLength === null) {
                    return { supported: false, reason: `Zero or invalid HEAD Content-Length: ${rawCL}` };
                }
            }
        } else if (headRes.status !== 405 && headRes.status !== 501) {
            // Never interpret error response Content-Length as file size; fall back to native download
            return { supported: false, reason: `HEAD failed with HTTP ${headRes.status}` };
        }
    } catch (err) {
        return { supported: false, reason: `HEAD request error: ${err.message}` };
    }

    // Controlled GET Range: bytes=0-0 probe to verify real 206 Partial Content support
    let probeRes;
    try {
        probeRes = await fetch(url, {
            method: "GET",
            headers: { Range: "bytes=0-0" },
            credentials: "include",
            signal: AbortSignal.timeout(15000)
        });
    } catch (err) {
        return { supported: false, reason: `Range probe error: ${err.message}` };
    }

    try {
        if (probeRes.status !== 206) {
            return { supported: false, reason: `Range probe returned HTTP ${probeRes.status} (expected 206)` };
        }

        const parsedRange = parseContentRange(probeRes.headers.get("Content-Range"));
        if (!parsedRange || parsedRange.start !== 0 || parsedRange.end !== 0 || parsedRange.total === null) {
            return { supported: false, reason: `Invalid probe Content-Range: ${probeRes.headers.get("Content-Range")}` };
        }

        const probeCL = probeRes.headers.get("Content-Length");
        if (probeCL !== null && parsePositiveIntegerHeader(probeCL) !== 1) {
            return { supported: false, reason: `Unexpected probe Content-Length: ${probeCL}` };
        }

        const totalBytes = parsedRange.total;
        if (headLength !== null && headLength !== totalBytes) {
            return { supported: false, reason: `HEAD Content-Length (${headLength}) != Content-Range total (${totalBytes})` };
        }

        const resolvedTotal = totalBytes || parsePositiveIntegerHeader(fallbackTotalBytes);
        if (!resolvedTotal) {
            return { supported: false, reason: "Unknown or zero total file size" };
        }

        const getHeader = (name) => probeRes.headers.get(name) || headHeaders?.get(name) || null;
        const headerAccessor = { get: getHeader };
        const validators = selectFileValidators(headerAccessor);

        return {
            supported: true,
            totalBytes: resolvedTotal,
            contentDisposition: getHeader("Content-Disposition"),
            contentType: getHeader("Content-Type"),
            validators
        };
    } finally {
        probeRes.body?.cancel().catch(() => {});
    }
}

// ==================== DURABLE INDEXEDDB STORAGE & RECOVERY ====================
const IDB_NAME = "FragmentFlowDB";
const IDB_VERSION = 1;
const STORE_JOBS = "downloadJobs";
const STORE_CHUNKS = "downloadChunks";
const LEGACY_CHECKPOINT_KEY = "download_checkpoint_wal";
const MAX_RESUME_ATTEMPTS = 3;

let dbInstance = null;
let dbOpenPromise = null;
let recoveryPromise = null;
let resumeAttempts = 0;

function makeChunkId(downloadId, startByte) {
    return `${downloadId}:${startByte}`;
}

function classifyStorageError(err, context = "Storage operation") {
    const name = err?.name || "";
    const msg = err?.message || String(err || "Unknown storage error");
    if (name === "QuotaExceededError") {
        return { isQuota: true, message: `${context}: Storage quota exceeded (${msg})`, error: err };
    }
    return { isQuota: false, message: `${context}: ${msg}`, error: err };
}

function resetDatabaseConnection() {
    if (dbInstance) {
        try {
            dbInstance.close();
        } catch (_) {}
        dbInstance = null;
    }
    dbOpenPromise = null;
}

function openFragmentDB() {
    if (dbInstance) {
        return Promise.resolve(dbInstance);
    }
    if (dbOpenPromise) {
        return dbOpenPromise;
    }

    if (typeof indexedDB === "undefined") {
        return Promise.reject(new Error("IndexedDB is unavailable in this environment"));
    }

    dbOpenPromise = new Promise((resolve, reject) => {
        let request;
        try {
            request = indexedDB.open(IDB_NAME, IDB_VERSION);
        } catch (err) {
            dbOpenPromise = null;
            reject(err);
            return;
        }

        request.onupgradeneeded = (event) => {
            const db = event.target.result;
            const tx = event.target.transaction;

            let jobStore;
            if (!db.objectStoreNames.contains(STORE_JOBS)) {
                jobStore = db.createObjectStore(STORE_JOBS, { keyPath: "id" });
            } else {
                jobStore = tx.objectStore(STORE_JOBS);
            }
            if (!jobStore.indexNames.contains("by_status")) {
                jobStore.createIndex("by_status", "status", { unique: false });
            }
            if (!jobStore.indexNames.contains("by_updatedAt")) {
                jobStore.createIndex("by_updatedAt", "updatedAt", { unique: false });
            }

            let chunkStore;
            if (!db.objectStoreNames.contains(STORE_CHUNKS)) {
                chunkStore = db.createObjectStore(STORE_CHUNKS, { keyPath: "chunkId" });
            } else {
                chunkStore = tx.objectStore(STORE_CHUNKS);
            }
            if (!chunkStore.indexNames.contains("by_downloadId")) {
                chunkStore.createIndex("by_downloadId", "downloadId", { unique: false });
            }
            if (!chunkStore.indexNames.contains("by_status")) {
                chunkStore.createIndex("by_status", "status", { unique: false });
            }
            if (!chunkStore.indexNames.contains("by_downloadId_status")) {
                chunkStore.createIndex("by_downloadId_status", ["downloadId", "status"], { unique: false });
            }
        };

        request.onsuccess = (event) => {
            const db = event.target.result;
            db.onversionchange = () => {
                resetDatabaseConnection();
            };
            db.onclose = () => {
                if (dbInstance === db) {
                    dbInstance = null;
                    dbOpenPromise = null;
                }
            };
            dbInstance = db;
            dbOpenPromise = null;
            resolve(db);
        };

        request.onerror = (event) => {
            dbOpenPromise = null;
            reject(event.target.error || new Error("Failed to open IndexedDB"));
        };

        request.onblocked = () => {
            dbOpenPromise = null;
            reject(new Error("IndexedDB upgrade blocked by an open connection"));
        };
    });

    return dbOpenPromise;
}

function idbRequestToPromise(req) {
    return new Promise((resolve, reject) => {
        req.onsuccess = () => resolve(req.result);
        req.onerror = () => reject(req.error || new Error("IndexedDB request failed"));
    });
}

function idbTransactionToPromise(tx) {
    return new Promise((resolve, reject) => {
        tx.oncomplete = () => resolve();
        tx.onabort = () => reject(tx.error || new Error("IndexedDB transaction aborted"));
        tx.onerror = () => reject(tx.error || new Error("IndexedDB transaction failed"));
    });
}

function serializeJobRecord(job, timestamp = Date.now()) {
    job.updatedAt = timestamp;
    return {
        id: job.id,
        nativeDownloadId: job.nativeDownloadId ?? null,
        url: job.url,
        filename: job.filename,
        mimeType: job.mimeType || "application/octet-stream",
        totalBytes: job.totalBytes,
        validators: job.validators || { strongETag: null, etag: null, lastModified: null, ifRange: null },
        chunkSize: job.chunkSize,
        activeThreads: job.activeThreads,
        status: job.status,
        isPaused: Boolean(job.isPaused),
        downloadCompleted: Boolean(job.downloadCompleted),
        errorMessage: job.errorMessage || null,
        exportDownloadId: job.exportDownloadId ?? null,
        completedBytes: job.completedBytes || 0,
        remainingChunks: Array.isArray(job.chunkQueue)
            ? job.chunkQueue.map(c => ({ start: c.start, end: c.end, retryCount: c.retryCount || 0 }))
            : [],
        threadProgress: job.threadProgress || {},
        createdAt: job.createdAt || timestamp,
        updatedAt: timestamp
    };
}

function isJobWriteAllowed(job, generation = null) {
    if (!job) return false;
    if (job.status === "stopping" || job.status === "stopped") return false;
    if (generation !== null && job.workerPoolGeneration !== generation) return false;
    return true;
}

async function saveJobToDB(job, generation = null) {
    if (!isJobWriteAllowed(job, generation)) return false;
    try {
        const db = await openFragmentDB();
        if (!isJobWriteAllowed(job, generation)) return false;

        const record = serializeJobRecord(job);
        const tx = db.transaction([STORE_JOBS], "readwrite");
        const jobStore = tx.objectStore(STORE_JOBS);
        jobStore.put(record);
        await idbTransactionToPromise(tx);
        return true;
    } catch (err) {
        if (err && typeof err === "object") err._isStorageError = true;
        throw err;
    }
}

/**
 * Atomically persist a completed or partial chunk payload together with updated job metadata.
 * A chunk is never marked completed in memory unless this transaction commits.
 */
async function saveChunkAndJobToDB(job, chunkRecord, generation = null) {
    if (!isJobWriteAllowed(job, generation)) return false;
    if (!chunkRecord || !(chunkRecord.payload instanceof Blob)) {
        const err = new Error("Chunk payload must be a valid Blob");
        err._isStorageError = true;
        throw err;
    }
    const expectedLen = chunkRecord.end - chunkRecord.start + 1;
    if (expectedLen <= 0 || chunkRecord.payload.size !== expectedLen || chunkRecord.receivedBytes !== expectedLen) {
        const err = new Error(`Invalid chunk payload size (${chunkRecord.payload.size} vs expected ${expectedLen})`);
        err._isStorageError = true;
        throw err;
    }

    try {
        const db = await openFragmentDB();
        if (!isJobWriteAllowed(job, generation)) return false;

        const jobRecord = serializeJobRecord(job);
        return await new Promise((resolve, reject) => {
            const tx = db.transaction([STORE_CHUNKS, STORE_JOBS], "readwrite");
            const chunkStore = tx.objectStore(STORE_CHUNKS);
            const jobStore = tx.objectStore(STORE_JOBS);
            let abortedByPolicy = false;

            tx.oncomplete = () => resolve(!abortedByPolicy);
            tx.onabort = () => {
                if (abortedByPolicy) resolve(false);
                else reject(tx.error || new Error("IndexedDB transaction aborted"));
            };
            tx.onerror = () => reject(tx.error || new Error("IndexedDB transaction failed"));

            const getReq = jobStore.get(job.id);
            getReq.onsuccess = () => {
                const existingJob = getReq.result;
                if (
                    (existingJob && (existingJob.status === "stopped" || existingJob.status === "stopping")) ||
                    !isJobWriteAllowed(job, generation)
                ) {
                    abortedByPolicy = true;
                    try { tx.abort(); } catch (_) {}
                    return;
                }
                chunkStore.put(chunkRecord);
                jobStore.put(jobRecord);
            };
            getReq.onerror = () => {
                try { tx.abort(); } catch (_) {}
            };
        });
    } catch (err) {
        if (err && typeof err === "object") err._isStorageError = true;
        throw err;
    }
}

async function getJobChunksFromDB(downloadId) {
    const db = await openFragmentDB();
    const tx = db.transaction([STORE_CHUNKS], "readonly");
    const chunkStore = tx.objectStore(STORE_CHUNKS);
    const index = chunkStore.index("by_downloadId");
    const records = await idbRequestToPromise(index.getAll(downloadId));
    await idbTransactionToPromise(tx);
    return Array.isArray(records) ? records : [];
}

async function getAllJobsFromDB() {
    const db = await openFragmentDB();
    const tx = db.transaction([STORE_JOBS], "readonly");
    const jobStore = tx.objectStore(STORE_JOBS);
    const records = await idbRequestToPromise(jobStore.getAll());
    await idbTransactionToPromise(tx);
    return Array.isArray(records) ? records : [];
}

async function deleteChunkRecordsByIds(chunkIds) {
    if (!Array.isArray(chunkIds) || chunkIds.length === 0) return;
    const db = await openFragmentDB();
    const tx = db.transaction([STORE_CHUNKS], "readwrite");
    const chunkStore = tx.objectStore(STORE_CHUNKS);
    for (const chunkId of chunkIds) {
        chunkStore.delete(chunkId);
    }
    await idbTransactionToPromise(tx);
}

async function deleteJobFromDB(downloadId) {
    if (!downloadId) return;
    const db = await openFragmentDB();
    const tx = db.transaction([STORE_JOBS, STORE_CHUNKS], "readwrite");
    const jobStore = tx.objectStore(STORE_JOBS);
    const chunkStore = tx.objectStore(STORE_CHUNKS);
    const index = chunkStore.index("by_downloadId");
    const chunkKeys = await idbRequestToPromise(index.getAllKeys(downloadId));
    for (const key of chunkKeys) {
        chunkStore.delete(key);
    }
    jobStore.delete(downloadId);
    await idbTransactionToPromise(tx);
    console.log(`[IDB] Deleted job ${downloadId} and ${chunkKeys.length} chunk record(s)`);
}

async function clearJobChunksFromDB(downloadId) {
    if (!downloadId) return;
    const db = await openFragmentDB();
    const tx = db.transaction([STORE_CHUNKS], "readwrite");
    const chunkStore = tx.objectStore(STORE_CHUNKS);
    const index = chunkStore.index("by_downloadId");
    const chunkKeys = await idbRequestToPromise(index.getAllKeys(downloadId));
    for (const key of chunkKeys) {
        chunkStore.delete(key);
    }
    await idbTransactionToPromise(tx);
}

async function normalizeChunkPayload(payload) {
    if (payload instanceof Blob) return payload;
    if (payload instanceof ArrayBuffer || ArrayBuffer.isView(payload)) {
        return new Blob([payload]);
    }
    return null;
}

async function validateAndNormalizeJobChunks(jobId, totalBytes, rawRecords) {
    const valid = [];
    const corruptChunkIds = [];

    for (const rec of rawRecords) {
        if (!rec || rec.downloadId !== jobId) {
            if (rec?.chunkId) corruptChunkIds.push(rec.chunkId);
            continue;
        }
        const start = rec.start;
        const end = rec.end;
        const blob = await normalizeChunkPayload(rec.payload);
        if (
            !Number.isSafeInteger(start) ||
            !Number.isSafeInteger(end) ||
            start < 0 ||
            end < start ||
            end >= totalBytes ||
            !blob
        ) {
            if (rec.chunkId) corruptChunkIds.push(rec.chunkId);
            continue;
        }

        const expectedLen = end - start + 1;
        if (blob.size !== expectedLen || rec.receivedBytes !== expectedLen) {
            if (rec.chunkId) corruptChunkIds.push(rec.chunkId);
            continue;
        }

        valid.push({
            chunkId: rec.chunkId || makeChunkId(jobId, start),
            downloadId: jobId,
            start,
            end,
            receivedBytes: expectedLen,
            payload: blob,
            status: rec.status || "completed",
            retryCount: rec.retryCount || 0,
            updatedAt: rec.updatedAt || 0
        });
    }

    // Sort by start ascending, and prefer larger/newer record if duplicate start exists
    valid.sort((a, b) => (a.start - b.start) || (b.end - a.end) || (b.updatedAt - a.updatedAt));

    const deduped = [];
    let coveredUntil = -1;
    for (const rec of valid) {
        if (rec.start <= coveredUntil) {
            // Overlapping or duplicate interval: discard redundant/overlapping record
            corruptChunkIds.push(rec.chunkId);
            continue;
        }
        deduped.push(rec);
        coveredUntil = rec.end;
    }

    return { validChunks: deduped, corruptChunkIds };
}

function computeMissingChunkRanges(totalBytes, chunkSize, validChunks, previousQueue = []) {
    const retryByStart = new Map();
    if (Array.isArray(previousQueue)) {
        for (const item of previousQueue) {
            if (item && Number.isSafeInteger(item.start)) {
                retryByStart.set(item.start, item.retryCount || 0);
            }
        }
    }

    const missing = [];
    let cursor = 0;
    const effectiveChunkSize = Math.max(1, Math.floor(chunkSize || 2 * 1024 * 1024));

    function pushSplitRange(rangeStart, rangeEnd) {
        let s = rangeStart;
        while (s <= rangeEnd) {
            const e = Math.min(s + effectiveChunkSize - 1, rangeEnd);
            missing.push({
                start: s,
                end: e,
                retryCount: retryByStart.get(s) || 0
            });
            s = e + 1;
        }
    }

    for (const rec of validChunks) {
        if (rec.start > cursor) {
            pushSplitRange(cursor, rec.start - 1);
        }
        if (rec.end + 1 > cursor) {
            cursor = rec.end + 1;
        }
    }

    if (cursor < totalBytes) {
        pushSplitRange(cursor, totalBytes - 1);
    }

    return missing;
}

/**
 * Persist job state snapshot (throttled unless force === true).
 */
async function saveCheckpoint(job, force = false) {
    if (!job || !isJobWriteAllowed(job) || job.status === "completed") {
        return false;
    }

    const now = Date.now();
    if (!force && now - job.lastCheckpointTime < CHECKPOINT_INTERVAL) {
        return true;
    }
    job.lastCheckpointTime = now;

    try {
        return await saveJobToDB(job);
    } catch (err) {
        const info = classifyStorageError(err, "Checkpoint save failed");
        console.error("[IDB]", info.message);
        throw err;
    }
}

const CHECKPOINT_INTERVAL = 1000;

/**
 * Restore persisted jobs and chunk payloads from IndexedDB on service worker startup.
 * Idempotent: skips jobs already present in downloadJobs and serializes concurrent calls.
 */
async function restoreCheckpoint() {
    if (recoveryPromise) {
        return recoveryPromise;
    }

    recoveryPromise = (async () => {
        try {
            // Clear any legacy metadata-only checkpoint key from pre-Prompt-3 versions
            if (typeof chrome !== "undefined" && chrome.storage?.local) {
                chrome.storage.local.remove(LEGACY_CHECKPOINT_KEY).catch(() => {});
            }

            const persistedJobs = await getAllJobsFromDB();
            if (persistedJobs.length === 0) return false;

            let restoredAny = false;

            for (const record of persistedJobs) {
                if (!record || !record.id) continue;

                // Never resurrect stopped, completed, or permanently errored downloads
                if (record.status === "stopped" || record.status === "stopping") {
                    await deleteJobFromDB(record.id).catch(() => {});
                    continue;
                }
                if (record.status === "completed" || record.status === "error") {
                    continue;
                }

                // Validate required job metadata
                if (
                    !record.url ||
                    !Number.isSafeInteger(record.totalBytes) ||
                    record.totalBytes <= 0
                ) {
                    console.warn(`[IDB] Corrupt job metadata for ${record.id}; deleting.`);
                    await deleteJobFromDB(record.id).catch(() => {});
                    continue;
                }

                // Idempotency: do not recreate an already-loaded job
                if (downloadJobs.has(record.id)) {
                    continue;
                }

                const rawChunks = await getJobChunksFromDB(record.id);
                const { validChunks, corruptChunkIds } = await validateAndNormalizeJobChunks(
                    record.id,
                    record.totalBytes,
                    rawChunks
                );

                if (corruptChunkIds.length > 0) {
                    console.warn(`[IDB] Removed ${corruptChunkIds.length} corrupt/duplicate chunk(s) for ${record.id}`);
                    await deleteChunkRecordsByIds(corruptChunkIds).catch(() => {});
                }

                const chunkSize = Number.isSafeInteger(record.chunkSize) && record.chunkSize > 0
                    ? record.chunkSize
                    : getDynamicChunkSize(record.totalBytes);
                const activeThreads = Number.isSafeInteger(record.activeThreads) && record.activeThreads > 0
                    ? record.activeThreads
                    : calculateDynamicThreads(record.totalBytes);

                const missingChunks = computeMissingChunkRanges(
                    record.totalBytes,
                    chunkSize,
                    validChunks,
                    record.remainingChunks
                );

                const completedBytes = validChunks.reduce((sum, c) => sum + c.receivedBytes, 0);
                const wasPaused = Boolean(
                    record.isPaused || record.status === "paused" || record.status === "pausing"
                );

                const job = createDownloadJob({
                    id: record.id,
                    nativeDownloadId: record.nativeDownloadId ?? null,
                    url: record.url,
                    filename: record.filename || "downloaded_file",
                    mimeType: record.mimeType || "application/octet-stream",
                    totalBytes: record.totalBytes,
                    validators: record.validators || null,
                    chunkSize,
                    activeThreads,
                    chunks: missingChunks
                });

                job.createdAt = record.createdAt || Date.now();
                job.updatedAt = record.updatedAt || Date.now();
                job.results = validChunks.map(c => ({
                    start: c.start,
                    end: c.end,
                    chunkId: c.chunkId,
                    size: c.receivedBytes
                }));
                job.completedBytes = completedBytes;
                job.globalDownloadedBytes = completedBytes;
                job.threadProgress = record.threadProgress || {};

                if (wasPaused) {
                    job.status = "paused";
                    job.isPaused = true;
                    job.isDownloading = false;
                    await saveJobToDB(job).catch(() => {});
                    restoredAny = true;
                    console.log(`[IDB] Restored paused job ${job.id} (${completedBytes}/${job.totalBytes} bytes cached)`);
                    continue;
                }

                // Active or exporting job interrupted by SW termination
                job.status = "downloading";
                job.isPaused = false;
                job.isDownloading = true;
                restoredAny = true;

                if (missingChunks.length === 0) {
                    console.log(`[IDB] All ${job.totalBytes} bytes already persisted for ${job.id}; exporting`);
                    openCenteredPopup();
                    mergeChunks(job);
                    continue;
                }

                // Revalidate remote file identity before resuming missing intervals
                const identityCheck = await verifyJobIdentityBeforeResume(job);
                if (!identityCheck.ok) {
                    await failJob(job, identityCheck.reason, null, { clearData: true });
                    continue;
                }

                // Re-check status in case user paused or stopped during identity probe
                if (job.status !== "downloading") {
                    continue;
                }

                console.log(`[IDB] Resuming interrupted job ${job.id}: ${completedBytes}/${job.totalBytes} bytes persisted, ${missingChunks.length} chunk(s) remaining`);
                openCenteredPopup();
                startWorkers(job);
            }

            return restoredAny;
        } catch (err) {
            const info = classifyStorageError(err, "Recovery failed");
            console.error("[IDB]", info.message);
            return false;
        } finally {
            recoveryPromise = null;
        }
    })();

    return recoveryPromise;
}

async function clearCheckpoint(jobId = null) {
    try {
        if (jobId) {
            await deleteJobFromDB(jobId);
        } else {
            const jobs = await getAllJobsFromDB();
            for (const j of jobs) {
                await deleteJobFromDB(j.id);
            }
        }
    } catch (err) {
        console.error("[IDB] Checkpoint clear failed:", err);
    }
}

async function cleanupOrphanedChunks() {
    try {
        const db = await openFragmentDB();
        const jobs = await getAllJobsFromDB();
        const validJobIds = new Set(jobs.map(j => j.id));

        const tx = db.transaction([STORE_CHUNKS], "readwrite");
        const chunkStore = tx.objectStore(STORE_CHUNKS);
        const allChunks = await idbRequestToPromise(chunkStore.getAll());
        for (const c of allChunks) {
            if (!c || !validJobIds.has(c.downloadId)) {
                chunkStore.delete(c.chunkId);
            }
        }
        await idbTransactionToPromise(tx);
    } catch (err) {
        console.warn("[IDB] Orphan cleanup warning:", err);
    }
}

async function attemptRestoreCheckpoint() {
    resumeAttempts++;
    if (resumeAttempts > MAX_RESUME_ATTEMPTS) {
        console.warn("[IDB] Max recovery attempts reached in this session");
        return false;
    }
    const restored = await restoreCheckpoint();
    await cleanupOrphanedChunks();
    return restored;
}

attemptRestoreCheckpoint();

// ==================== ADAPTIVE BANDWIDTH DETECTION ====================
/**
 * BandwidthDetector - Measures real-time download speed
 * Dynamically recommends thread count based on network conditions
 */
class BandwidthDetector {
    constructor() {
        this.measurements = [];
        this.maxMeasurements = 10; // Keep rolling average of last 10 measurements
        this.lastMeasurementTime = 0;
        this.lastMeasuredBytes = 0;
        this.measurementInterval = 2000; // Measure every 2 seconds
    }

    /**
     * Record bandwidth measurement
     * Returns the bandwidth in Mbps or null if measurement interval hasn't passed
     */
    recordMeasurement(totalBytesDownloaded, currentTime = Date.now()) {
        if (this.lastMeasurementTime === 0) {
            this.lastMeasurementTime = currentTime;
            this.lastMeasuredBytes = totalBytesDownloaded;
            return null;
        }

        const timeSinceLastMeasure = currentTime - this.lastMeasurementTime;
        
        // Only measure every measurementInterval ms to avoid noise
        if (timeSinceLastMeasure < this.measurementInterval) {
            return null;
        }

        const bytesDelta = totalBytesDownloaded - this.lastMeasuredBytes;
        const seconds = timeSinceLastMeasure / 1000;
        const mbps = (bytesDelta * 8) / (1_000_000 * seconds);

        this.measurements.push(mbps);
        if (this.measurements.length > this.maxMeasurements) {
            this.measurements.shift();
        }

        this.lastMeasurementTime = currentTime;
        this.lastMeasuredBytes = totalBytesDownloaded;

        return mbps;
    }

    /**
     * Get average bandwidth from recent measurements
     */
    getAverageBandwidth() {
        if (this.measurements.length === 0) return 0;
        const sum = this.measurements.reduce((a, b) => a + b, 0);
        return sum / this.measurements.length;
    }

    /**
     * Get current bandwidth (latest measurement)
     */
    getCurrentBandwidth() {
        return this.measurements.length > 0 ? this.measurements[this.measurements.length - 1] : 0;
    }

    /**
     * Recommend thread count based on bandwidth
     * Ranges from 1 to 16 threads
     */
    recommendThreadCount(mbps = null) {
        const bandwidth = mbps !== null ? mbps : this.getAverageBandwidth();

        if (bandwidth < 5) return 2;        // Slow: minimal threads
        if (bandwidth < 25) return 4;       // Medium: 4 threads
        if (bandwidth < 100) return 8;      // Fast: 8 threads
        return 16;                           // Very fast: 16 threads
    }

    /**
     * Reset detector for new download
     */
    reset() {
        this.measurements = [];
        this.lastMeasurementTime = 0;
        this.lastMeasuredBytes = 0;
    }
}

/**
 * DynamicChunkOptimizer - Combines file size + bandwidth for optimal chunking
 * Ensures chunks are sized appropriately for network conditions
 */
class DynamicChunkOptimizer {
    /**
     * Calculate optimal chunk size based on file size and current bandwidth
     * Chunk should complete in 2-5 seconds at current bandwidth for responsiveness
     */
    static getOptimalChunkSize(totalBytes, bandwidthMbps = 0) {
        const MB = 1024 * 1024;
        const sizeMB = totalBytes / MB;
        let baseChunkSize;

        // Base chunk size on file size
        if (sizeMB < 50) {
            baseChunkSize = 1 * MB;
        } else if (sizeMB < 200) {
            baseChunkSize = 2 * MB;
        } else if (sizeMB < 1000) {
            baseChunkSize = 4 * MB;
        } else {
            baseChunkSize = 8 * MB;
        }

        // If we have bandwidth info, adjust chunk size for 3-second download per chunk
        if (bandwidthMbps > 0.1) {
            // Target: chunk completes in 3 seconds
            const targetBytes = (bandwidthMbps * 1_000_000 / 8) * 3;
            // Use average of base size and bandwidth-based size for stability
            baseChunkSize = (baseChunkSize + targetBytes) / 2;
        }

        // Clamp between reasonable integer limits
        return Math.floor(Math.max(512 * 1024, Math.min(16 * MB, baseChunkSize)));
    }

    /**
     * Calculate optimal thread count considering BOTH file size AND bandwidth
     * Combines both factors using a weighted average for optimal performance
     * Returns { threads, reason }
     */
    static calculateOptimalThreads(totalBytes, bandwidthMbps = 0, fileSizeBased = null) {
        const MB = 1024 * 1024;
        const sizeMB = totalBytes / MB;

        // ==================== FILE SIZE BASED CALCULATION ====================
        let fileThreads = 1;
        if (sizeMB < 5) {
            fileThreads = 1;
        } else if (sizeMB < 50) {
            fileThreads = Math.min(4, Math.ceil(sizeMB / 15));
        } else if (sizeMB < 200) {
            fileThreads = Math.min(8, Math.ceil(sizeMB / 25));
        } else {
            fileThreads = Math.min(16, Math.ceil(sizeMB / 50));
        }

        let threads = fileThreads;
        let reason = 'file-size-based';

        // ==================== BANDWIDTH BASED CALCULATION ====================
        if (bandwidthMbps > 0.1) {
            const bandwidthDetector = new BandwidthDetector();
            const bandwidthThreads = bandwidthDetector.recommendThreadCount(bandwidthMbps);
            
            // Combine both approaches: average them for balanced optimization
            threads = Math.round((fileThreads + bandwidthThreads) / 2);
            reason = `combined (${sizeMB.toFixed(0)}MB + ${bandwidthMbps.toFixed(1)} Mbps)`;
        }

        // Safety limits
        threads = Math.max(1, Math.min(16, threads));

        return { threads, reason };
    }
}

// Initialize global bandwidth detector
let bandwidthDetector = new BandwidthDetector();

function calculateDynamicThreads(totalBytes) {
    // First estimate: use file size
    const MB = 1024 * 1024;
    const sizeMB = totalBytes / MB;

    let threads;

    if (sizeMB < 5) {
        threads = 1;
    } else if (sizeMB < 50) {
        threads = Math.min(4, Math.ceil(sizeMB / 15));
    } else if (sizeMB < 200) {
        threads = Math.min(8, Math.ceil(sizeMB / 25));
    } else {
        threads = Math.min(16, Math.ceil(sizeMB / 50));
    }

    // Safety limits
    const MAX_THREADS = 16;
    const MIN_THREADS = 1;

    return Math.max(MIN_THREADS, Math.min(MAX_THREADS, threads));
}

function getDynamicChunkSize(totalBytes) {
    // Use bandwidth-aware optimizer if we have collected enough bandwidth data
    const avgBandwidth = bandwidthDetector.getAverageBandwidth();
    return DynamicChunkOptimizer.getOptimalChunkSize(totalBytes, avgBandwidth);
}

function createChunks(totalBytes, chunkSize = 2 * 1024 * 1024, targetQueue = null) {
    const chunks = [];
    if (!Number.isSafeInteger(totalBytes) || totalBytes <= 0) return chunks;
    const normalizedChunkSize = Math.floor(chunkSize);
    if (!Number.isFinite(normalizedChunkSize) || normalizedChunkSize <= 0) return chunks;

    let start = 0;
    while (start < totalBytes) {
        let end = Math.min(start + normalizedChunkSize - 1, totalBytes - 1);
        chunks.push({ start, end, retryCount: 0 });
        start = end + 1;
    }
    if (Array.isArray(targetQueue)) {
        targetQueue.push(...chunks);
    }
    return chunks;
}

/**
 * Rebalance thread count (disabled in Prompt 2; fixed bounded worker pool per job)
 */
function rebalanceThreadCount() {
    // Intentionally disabled in Prompt 2 to keep worker pool size fixed per job
    return;
}

function broadcastProgress(job, force = false) {
    if (!job || job.status !== "downloading" || job.isPaused) return;

    const now = Date.now();
    if (!force && now - job.lastProgressBroadcastTime < 500) return;
    job.lastProgressBroadcastTime = now;

    recomputeJobDownloadedBytes(job);
    const elapsed = (now - job.startTime) / 1000;
    const speedBps = elapsed > 0 ? job.sessionDownloadedBytes / elapsed : 0;

    const measuredMbps = job.bandwidthDetector.recordMeasurement(job.sessionDownloadedBytes, now);
    if (measuredMbps !== null) {
        console.log(`[Bandwidth][${job.id}] Measured: ${measuredMbps.toFixed(2)} Mbps, Avg: ${job.bandwidthDetector.getAverageBandwidth().toFixed(2)} Mbps`);
    }

    let speedText = `${(speedBps / 1024).toFixed(2)} KB/s`;
    if (speedBps > 1024 * 1024) {
        speedText = `${(speedBps / (1024 * 1024)).toFixed(2)} MB/s`;
    }

    const globalPercent = job.totalBytes > 0 ? Math.round((job.globalDownloadedBytes / job.totalBytes) * 100) : 0;
    const threadsData = Object.keys(job.threadProgress).map(id => ({
        id: id,
        percent: job.threadProgress[id].percent,
        downloadedMB: job.threadProgress[id].downloadedMB,
        totalMB: job.threadProgress[id].totalMB
    }));
    const avgBandwidth = job.bandwidthDetector.getAverageBandwidth();

    chrome.runtime.sendMessage({
        action: "updateProgress",
        downloadId: job.id,
        filename: job.filename,
        globalPercent: globalPercent,
        speed: speedText,
        globalDownloadedMB: job.globalDownloadedBytes / (1024 * 1024),
        globalTotalMB: job.totalBytes / (1024 * 1024),
        threadsData: threadsData,
        bandwidth: avgBandwidth > 0 ? avgBandwidth.toFixed(2) : "--",
        activeThreads: job.activeThreads,
        chunkCount: job.chunkQueue.length
    }).catch(() => {});
}

function abortableSleep(ms, signal) {
    if (signal?.aborted) {
        return Promise.reject(new DOMException("Aborted", "AbortError"));
    }
    return new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
            signal?.removeEventListener("abort", onAbort);
            resolve();
        }, ms);
        function onAbort() {
            clearTimeout(timer);
            reject(new DOMException("Aborted", "AbortError"));
        }
        signal?.addEventListener("abort", onAbort, { once: true });
    });
}

function abortJobWorkers(job, reason = "Aborted") {
    for (const worker of job.activeWorkers.values()) {
        try {
            worker.controller.abort(new DOMException(reason, "AbortError"));
        } catch (_) {}
    }
}

async function failJob(job, reason, generation = null, { clearData = false } = {}) {
    if (!job || job.status === "stopped" || job.status === "completed" || job.status === "error") return;
    if (generation !== null && job.workerPoolGeneration !== generation) return;

    job.status = "error";
    job.isDownloading = false;
    job.isPaused = false;
    job.errorMessage = reason;
    job.workerPoolGeneration += 1;
    abortJobWorkers(job, reason);

    if (job.broadcastTimeoutId) {
        clearTimeout(job.broadcastTimeoutId);
        job.broadcastTimeoutId = null;
    }

    if (clearData) {
        job.chunkQueue = [];
        job.results = [];
        job.completedBytes = 0;
        await clearJobChunksFromDB(job.id).catch(() => {});
    }

    await saveJobToDB(job).catch(err => {
        console.warn(`[IDB] Could not persist error state for ${job.id}:`, err);
    });

    chrome.runtime.sendMessage({
        action: "downloadError",
        downloadId: job.id,
        error: reason
    }).catch(() => {});
}

async function persistChunkSegment(job, generation, start, dataBlob, chunkStatus = "completed", retryCount = 0) {
    if (!isJobWriteAllowed(job, generation)) return { ok: false, aborted: true };
    if (!dataBlob || dataBlob.size <= 0) return { ok: false, aborted: true };

    const end = start + dataBlob.size - 1;
    const chunkId = makeChunkId(job.id, start);
    const chunkRecord = {
        chunkId,
        downloadId: job.id,
        start,
        end,
        receivedBytes: dataBlob.size,
        payload: dataBlob,
        status: chunkStatus,
        retryCount,
        updatedAt: Date.now()
    };

    // Upsert lightweight metadata in memory only AFTER IndexedDB commit succeeds
    const existingIdx = job.results.findIndex(r => r.start === start);
    const prevSize = existingIdx >= 0 ? job.results[existingIdx].size : 0;
    const prevEntry = existingIdx >= 0 ? job.results[existingIdx] : null;
    const nextEntry = { start, end, chunkId, size: dataBlob.size };

    if (existingIdx >= 0) {
        job.results[existingIdx] = nextEntry;
    } else {
        job.results.push(nextEntry);
    }
    job.completedBytes += (dataBlob.size - prevSize);
    recomputeJobDownloadedBytes(job);

    try {
        const committed = await saveChunkAndJobToDB(job, chunkRecord, generation);
        if (!committed) {
            // Rollback in-memory metadata if job was stopped/stale
            if (existingIdx >= 0) {
                job.results[existingIdx] = prevEntry;
            } else {
                const idx = job.results.indexOf(nextEntry);
                if (idx >= 0) job.results.splice(idx, 1);
            }
            job.completedBytes -= (dataBlob.size - prevSize);
            recomputeJobDownloadedBytes(job);
            return { ok: false, aborted: true };
        }
        return { ok: true, size: dataBlob.size };
    } catch (err) {
        // Rollback in-memory metadata so memory and IDB never disagree on failure
        if (existingIdx >= 0) {
            job.results[existingIdx] = prevEntry;
        } else {
            const idx = job.results.indexOf(nextEntry);
            if (idx >= 0) job.results.splice(idx, 1);
        }
        job.completedBytes -= (dataBlob.size - prevSize);
        recomputeJobDownloadedBytes(job);
        throw err;
    }
}

function requeueChunkIfAllowed(job, generation, chunk) {
    if (job.workerPoolGeneration !== generation) return false;
    if (job.status !== "downloading" && job.status !== "pausing") return false;
    if (!chunk || chunk.start > chunk.end) return false;
    job.chunkQueue.unshift({
        start: chunk.start,
        end: chunk.end,
        retryCount: chunk.retryCount || 0
    });
    return true;
}

async function downloadWorker(job, id, generation) {
    const workerEntry = {
        id,
        generation,
        controller: new AbortController(),
        chunk: null,
        downloaded: 0
    };
    job.activeWorkers.set(id, workerEntry);

    try {
        while (true) {
            if (
                job.workerPoolGeneration !== generation ||
                job.status !== "downloading" ||
                workerEntry.controller.signal.aborted
            ) {
                break;
            }

            const chunk = job.chunkQueue.shift();
            if (!chunk) break;

            workerEntry.chunk = chunk;
            workerEntry.downloaded = 0;

            const chunkSize = chunk.end - chunk.start + 1;
            job.threadProgress[id] = {
                percent: 0,
                downloadedMB: 0,
                totalMB: chunkSize / (1024 * 1024),
                source: "server",
                chunkStart: chunk.start,
                chunkEnd: chunk.end
            };

            let downloaded = 0;
            let persistedOffset = 0;
            let lastPartialFlushTime = Date.now();
            let chunks = [];
            let attemptController = new AbortController();
            let timeoutId = null;

            const forwardAbort = () => attemptController.abort(workerEntry.controller.signal.reason);
            workerEntry.controller.signal.addEventListener("abort", forwardAbort, { once: true });

            async function flushPartialBytes(force = false) {
                if (downloaded <= persistedOffset) return;
                const now = Date.now();
                if (
                    !force &&
                    (now - lastPartialFlushTime < PARTIAL_FLUSH_INTERVAL_MS ||
                     downloaded - persistedOffset < PARTIAL_FLUSH_MIN_BYTES)
                ) {
                    return;
                }
                const partialBlob = new Blob(chunks);
                const snapshotLen = partialBlob.size;
                if (snapshotLen <= persistedOffset) return;
                const res = await persistChunkSegment(
                    job,
                    generation,
                    chunk.start,
                    partialBlob,
                    "partial",
                    chunk.retryCount || 0
                );
                if (res.ok) {
                    persistedOffset = snapshotLen;
                    lastPartialFlushTime = Date.now();
                }
            }

            try {
                const headers = { Range: `bytes=${chunk.start}-${chunk.end}` };
                if (job.validators?.ifRange) {
                    headers["If-Range"] = job.validators.ifRange;
                }

                timeoutId = setTimeout(() => {
                    attemptController.abort(new DOMException("Request timeout", "TimeoutError"));
                }, REQUEST_TIMEOUT_MS);

                const response = await fetch(job.url, {
                    headers,
                    credentials: "include",
                    signal: attemptController.signal
                });

                const validation = validateFragmentResponse(
                    response,
                    chunk.start,
                    chunk.end,
                    job.totalBytes,
                    job.validators
                );

                if (!validation.ok) {
                    await response.body?.cancel().catch(() => {});
                    if (validation.fileChanged || validation.fatalRangeUnsupported || validation.fatalStatus) {
                        console.error(`[Worker ${job.id}:${id}] Fatal response: ${validation.reason}`);
                        await failJob(job, validation.reason, generation, {
                            clearData: Boolean(validation.fileChanged || validation.fatalRangeUnsupported)
                        });
                        return;
                    }
                    throw new Error(validation.reason);
                }

                if (!response.body) {
                    throw new Error("Missing response body stream");
                }

                const reader = response.body.getReader();

                while (true) {
                    if (
                        job.workerPoolGeneration !== generation ||
                        job.status !== "downloading" ||
                        workerEntry.controller.signal.aborted
                    ) {
                        await reader.cancel().catch(() => {});
                        break;
                    }

                    const { done, value } = await reader.read();
                    if (done) break;

                    if (
                        job.workerPoolGeneration !== generation ||
                        job.status !== "downloading" ||
                        workerEntry.controller.signal.aborted
                    ) {
                        await reader.cancel().catch(() => {});
                        break;
                    }

                    if (downloaded + value.length > chunkSize) {
                        await reader.cancel().catch(() => {});
                        throw new Error(`Chunk exceeded expected size (${downloaded + value.length} > ${chunkSize})`);
                    }

                    chunks.push(value);
                    downloaded += value.length;
                    workerEntry.downloaded = Math.max(0, downloaded - persistedOffset);
                    job.sessionDownloadedBytes += value.length;

                    job.threadProgress[id].percent = Math.round((downloaded / chunkSize) * 100);
                    job.threadProgress[id].downloadedMB = downloaded / (1024 * 1024);

                    broadcastProgress(job);
                    await flushPartialBytes(false);
                }

                // Handle interruption caused by pause/stop/stale generation
                if (
                    job.workerPoolGeneration !== generation ||
                    job.status !== "downloading" ||
                    workerEntry.controller.signal.aborted
                ) {
                    if (job.status === "pausing" && job.workerPoolGeneration === generation) {
                        try {
                            await flushPartialBytes(true);
                        } catch (storageErr) {
                            const info = classifyStorageError(storageErr, "Failed to persist partial chunk on pause");
                            requeueChunkIfAllowed(job, generation, {
                                start: chunk.start + persistedOffset,
                                end: chunk.end,
                                retryCount: chunk.retryCount || 0
                            });
                            await failJob(job, info.message, generation);
                            return;
                        }
                        const nextStart = chunk.start + persistedOffset;
                        if (nextStart <= chunk.end) {
                            requeueChunkIfAllowed(job, generation, {
                                start: nextStart,
                                end: chunk.end,
                                retryCount: chunk.retryCount || 0
                            });
                        }
                    }
                    return;
                }

                if (downloaded !== chunkSize) {
                    throw new Error(`Incomplete chunk payload (${downloaded} !== ${chunkSize})`);
                }

                const blob = new Blob(chunks);
                const saveRes = await persistChunkSegment(
                    job,
                    generation,
                    chunk.start,
                    blob,
                    "completed",
                    chunk.retryCount || 0
                );
                if (!saveRes.ok) return;

                chunks = [];
                persistedOffset = downloaded;
                job.threadProgress[id].percent = 100;
                workerEntry.downloaded = 0;
                workerEntry.chunk = null;
            } catch (err) {
                // Distinguish pause/stop/stale abort from real network errors
                if (
                    job.workerPoolGeneration !== generation ||
                    job.status === "stopping" ||
                    job.status === "stopped" ||
                    job.status === "error"
                ) {
                    return;
                }

                if (job.status === "pausing" || job.status === "paused") {
                    try {
                        await flushPartialBytes(true);
                    } catch (storageErr) {
                        const info = classifyStorageError(storageErr, "Failed to persist partial chunk on pause");
                        requeueChunkIfAllowed(job, generation, {
                            start: chunk.start + persistedOffset,
                            end: chunk.end,
                            retryCount: chunk.retryCount || 0
                        });
                        await failJob(job, info.message, generation);
                        return;
                    }
                    const nextStart = chunk.start + persistedOffset;
                    if (nextStart <= chunk.end) {
                        requeueChunkIfAllowed(job, generation, {
                            start: nextStart,
                            end: chunk.end,
                            retryCount: chunk.retryCount || 0
                        });
                    }
                    return;
                }

                console.warn(`[Worker ${job.id}:${id}] Error on [${chunk.start}-${chunk.end}]:`, err.message);

                // If the failure itself was a storage/quota error, fail immediately without claiming persistence
                if (
                    err?._isStorageError ||
                    err?.name === "QuotaExceededError" ||
                    err?.message?.includes("IndexedDB") ||
                    err?.message?.includes("transaction") ||
                    err?.message?.includes("Invalid chunk payload size")
                ) {
                    requeueChunkIfAllowed(job, generation, {
                        start: chunk.start + persistedOffset,
                        end: chunk.end,
                        retryCount: chunk.retryCount || 0
                    });
                    const info = classifyStorageError(err, "Chunk persistence failed");
                    await failJob(job, info.message, generation);
                    return;
                }

                // Persist any verified partial bytes received before the network interruption
                if (downloaded > persistedOffset && downloaded < chunkSize) {
                    try {
                        await flushPartialBytes(true);
                    } catch (storageErr) {
                        requeueChunkIfAllowed(job, generation, {
                            start: chunk.start + persistedOffset,
                            end: chunk.end,
                            retryCount: chunk.retryCount || 0
                        });
                        const info = classifyStorageError(storageErr, "Partial chunk persistence failed");
                        await failJob(job, info.message, generation);
                        return;
                    }
                }
                workerEntry.downloaded = 0;
                workerEntry.chunk = null;
                recomputeJobDownloadedBytes(job);

                // Only advance past bytes durably persisted in IndexedDB
                const remainingStart = chunk.start + persistedOffset;
                const nextRetryCount = (chunk.retryCount || 0) + 1;

                if (nextRetryCount > MAX_CHUNK_RETRIES) {
                    if (remainingStart <= chunk.end) {
                        requeueChunkIfAllowed(job, generation, {
                            start: remainingStart,
                            end: chunk.end,
                            retryCount: nextRetryCount
                        });
                    }
                    await failJob(
                        job,
                        `Chunk ${chunk.start}-${chunk.end} failed after ${MAX_CHUNK_RETRIES} retries: ${err.message}`,
                        generation
                    );
                    return;
                }

                if (remainingStart <= chunk.end) {
                    requeueChunkIfAllowed(job, generation, {
                        start: remainingStart,
                        end: chunk.end,
                        retryCount: nextRetryCount
                    });
                }

                try {
                    await saveCheckpoint(job, true);
                } catch (storageErr) {
                    const info = classifyStorageError(storageErr, "Checkpoint persistence failed");
                    await failJob(job, info.message, generation);
                    return;
                }

                const delay = Math.min(1000 * Math.pow(2, nextRetryCount - 1), 15000);
                try {
                    await abortableSleep(delay, workerEntry.controller.signal);
                } catch (_) {
                    // Woken immediately by pause or stop during retry backoff
                    return;
                }
            } finally {
                if (timeoutId !== null) clearTimeout(timeoutId);
                workerEntry.controller.signal.removeEventListener("abort", forwardAbort);
                workerEntry.downloaded = 0;
                workerEntry.chunk = null;
            }
        }
    } finally {
        if (job.activeWorkers.get(id) === workerEntry) {
            job.activeWorkers.delete(id);
        }
        recomputeJobDownloadedBytes(job);
    }
}

async function startWorkers(job) {
    if (!job || job.status !== "downloading") return;
    if (job.activeWorkers.size > 0 || job.poolPromise) {
        console.warn(`[Workers][${job.id}] Worker pool already active; skipping duplicate start.`);
        return;
    }

    job.workerPoolGeneration += 1;
    const generation = job.workerPoolGeneration;
    job.sessionDownloadedBytes = 0;
    job.startTime = Date.now();

    const workerCount = Math.max(1, Math.min(job.activeThreads, Math.max(1, job.chunkQueue.length)));
    const workers = [];
    for (let i = 0; i < workerCount; i++) {
        workers.push(downloadWorker(job, i, generation));
    }

    const poolPromise = Promise.all(workers).then(async () => {
        if (job.poolPromise === poolPromise) {
            job.poolPromise = null;
        }
        if (
            job.workerPoolGeneration === generation &&
            job.status === "downloading" &&
            job.chunkQueue.length === 0 &&
            job.activeWorkers.size === 0
        ) {
            await mergeChunks(job);
        } else if (
            job.workerPoolGeneration === generation &&
            job.status === "downloading" &&
            job.chunkQueue.length > 0 &&
            job.activeWorkers.size === 0
        ) {
            failJob(job, "All download workers terminated with pending chunks", generation);
        }
    });

    job.poolPromise = poolPromise;
    return poolPromise;
}

async function initDownload(url, totalBytes, validators = null, options = {}) {
    const filename = options.filename || "downloaded_file";
    const mimeType = options.mimeType || "application/octet-stream";
    const nativeDownloadId = options.nativeDownloadId ?? null;

    const activeThreads = calculateDynamicThreads(totalBytes);
    const chunkSize = DynamicChunkOptimizer.getOptimalChunkSize(totalBytes, 0);
    const chunks = createChunks(totalBytes, chunkSize);

    const job = createDownloadJob({
        nativeDownloadId,
        url,
        filename,
        mimeType,
        totalBytes,
        validators,
        chunkSize,
        activeThreads,
        chunks
    });

    try {
        await saveJobToDB(job);
    } catch (storageErr) {
        const info = classifyStorageError(storageErr, "Cannot start durable download");
        console.error(`[IDB][${job.id}]`, info.message);
        await failJob(job, info.message);
        return job;
    }

    console.log(`[Init][${job.id}] Starting with ${job.activeThreads} threads, chunk ${(chunkSize / (1024 * 1024)).toFixed(2)} MB for ${(totalBytes / (1024 * 1024)).toFixed(2)} MB file`);

    // ==================== SWARM: Initialize P2P swarm ====================
    if (swarmEnabled && typeof initializeSwarm === "function") {
        initializeSwarm(url);
        console.log('[SWARM] P2P swarm initialized for distributed downloading');
    }

    chrome.runtime.sendMessage({
        action: "updateProgress",
        downloadId: job.id,
        filename: job.filename,
        globalPercent: 0,
        speed: "0 KB/s",
        globalDownloadedMB: 0,
        globalTotalMB: (job.totalBytes / (1024 * 1024)).toFixed(2),
        threadsData: [],
        bandwidth: null,
        activeThreads: job.activeThreads
    }).catch(() => {});

    startWorkers(job);
    return job;
}

async function verifyJobIdentityBeforeResume(job) {
    try {
        const probe = await probeDownloadSupport(job.url, job.totalBytes);
        if (!probe.supported) {
            return { ok: false, reason: `Cannot resume safely: ${probe.reason}` };
        }
        if (probe.totalBytes !== job.totalBytes) {
            return { ok: false, reason: `Remote file size changed (${job.totalBytes} -> ${probe.totalBytes})` };
        }
        if (job.validators?.etag && probe.validators?.etag && probe.validators.etag !== job.validators.etag) {
            return { ok: false, reason: "Remote ETag changed while paused" };
        }
        if (
            !job.validators?.strongETag &&
            job.validators?.lastModified &&
            probe.validators?.lastModified &&
            probe.validators.lastModified !== job.validators.lastModified
        ) {
            return { ok: false, reason: "Remote Last-Modified changed while paused" };
        }
        return { ok: true };
    } catch (err) {
        return { ok: false, reason: `Resume identity check failed: ${err.message}` };
    }
}

async function pauseJob(jobId = null) {
    const job = jobId ? downloadJobs.get(jobId) : getTargetJob();
    if (!job) return null;
    if (job.status === "stopped" || job.status === "completed" || job.status === "error") return job;
    if (job.status === "paused") return job;
    if (job.pausePromise) return job.pausePromise;

    job.pausePromise = (async () => {
        job.status = "pausing";
        job.isDownloading = false;
        job.isPaused = true;

        abortJobWorkers(job, "Paused by user");
        if (job.poolPromise) {
            await job.poolPromise.catch(() => {});
        }

        if (job.status === "pausing") {
            job.chunkQueue.sort((a, b) => a.start - b.start);
            recomputeJobDownloadedBytes(job);
            job.status = "paused";
            try {
                await saveCheckpoint(job, true);
            } catch (storageErr) {
                const info = classifyStorageError(storageErr, "Failed to persist paused state");
                await failJob(job, info.message);
            }
        }
    })();

    try {
        await job.pausePromise;
    } finally {
        job.pausePromise = null;
    }
    return job;
}

async function resumeJob(jobId = null) {
    const job = jobId ? downloadJobs.get(jobId) : getTargetJob();
    if (!job) return null;
    if (job.resumePromise) return job.resumePromise;

    job.resumePromise = (async () => {
        if (job.pausePromise) {
            await job.pausePromise;
        }
        if (job.stopPromise) {
            await job.stopPromise;
        }
        if (job.status !== "paused") {
            return job;
        }
        if (job.activeWorkers.size > 0 || job.poolPromise) {
            return job;
        }

        const identityCheck = await verifyJobIdentityBeforeResume(job);
        if (!identityCheck.ok) {
            await failJob(job, identityCheck.reason, null, { clearData: true });
            return job;
        }

        // Re-check status after async identity probe in case stopJob ran concurrently
        if (job.status !== "paused") {
            return job;
        }

        job.chunkQueue.sort((a, b) => a.start - b.start);
        job.status = "downloading";
        job.isDownloading = true;
        job.isPaused = false;
        job.bandwidthDetector.reset();

        try {
            await saveJobToDB(job);
        } catch (storageErr) {
            const info = classifyStorageError(storageErr, "Failed to persist resume state");
            await failJob(job, info.message);
            return job;
        }

        if (job.chunkQueue.length === 0) {
            await mergeChunks(job);
            return job;
        }

        startWorkers(job);
        return job;
    })();

    try {
        return await job.resumePromise;
    } finally {
        job.resumePromise = null;
    }
}

async function stopJob(jobId = null) {
    const job = jobId ? downloadJobs.get(jobId) : getTargetJob();
    if (!job) return null;
    if (job.status === "stopped") return job;
    if (job.stopPromise) return job.stopPromise;

    job.stopPromise = (async () => {
        job.status = "stopping";
        job.isDownloading = false;
        job.isPaused = true;
        job.downloadCompleted = false;
        job.workerPoolGeneration += 1;
        job.chunkQueue = [];

        if (job.broadcastTimeoutId) {
            clearTimeout(job.broadcastTimeoutId);
            job.broadcastTimeoutId = null;
        }

        abortJobWorkers(job, "Stopped by user");
        if (job.poolPromise) {
            await job.poolPromise.catch(() => {});
        }

        if (swarmEnabled && typeof cleanupSwarm === "function") {
            cleanupSwarm();
        }

        job.results = [];
        job.completedBytes = 0;
        job.threadProgress = {};
        job.globalDownloadedBytes = 0;
        job.sessionDownloadedBytes = 0;
        job.lastProgressBroadcastTime = 0;
        job.status = "stopped";

        await clearCheckpoint(job.id);
        if (activeJobId === job.id) {
            const nextActive = Array.from(downloadJobs.values()).find(
                j => j.id !== job.id && (j.status === "downloading" || j.status === "paused")
            );
            activeJobId = nextActive ? nextActive.id : null;
        }
    })();

    try {
        await job.stopPromise;
    } finally {
        job.stopPromise = null;
    }
    return job;
}

async function finalizeJobExportSuccess(job) {
    if (!job || job.status === "stopped" || job.status === "completed") return;

    job.status = "completed";
    job.isDownloading = false;
    job.downloadCompleted = true;

    if (swarmEnabled && typeof cleanupSwarm === "function") {
        cleanupSwarm();
    }

    await deleteJobFromDB(job.id).catch(err => {
        console.error(`[IDB] Cleanup after export failed for ${job.id}:`, err);
    });
    resumeAttempts = 0;

    if (job.broadcastTimeoutId) {
        clearTimeout(job.broadcastTimeoutId);
        job.broadcastTimeoutId = null;
    }

    chrome.runtime.sendMessage({
        action: "downloadComplete",
        downloadId: job.id,
        totalMB: (job.totalBytes / (1024 * 1024)).toFixed(2),
        downloadedMB: (job.globalDownloadedBytes / (1024 * 1024)).toFixed(2)
    }).catch(() => {});

    setTimeout(() => {
        job.results = [];
        job.chunkQueue = [];
        job.threadProgress = {};
        job.sessionDownloadedBytes = 0;
    }, 2000);
}

async function mergeChunks(job) {
    if (!job || job.status !== "downloading") return;

    job.status = "exporting";
    await saveJobToDB(job).catch(() => {});

    let rawRecords;
    try {
        rawRecords = await getJobChunksFromDB(job.id);
    } catch (storageErr) {
        const info = classifyStorageError(storageErr, "Failed to read persisted chunks for merge");
        await failJob(job, info.message);
        return;
    }

    const { validChunks, corruptChunkIds } = await validateAndNormalizeJobChunks(
        job.id,
        job.totalBytes,
        rawRecords
    );

    if (corruptChunkIds.length > 0) {
        await deleteChunkRecordsByIds(corruptChunkIds).catch(() => {});
    }

    const missing = computeMissingChunkRanges(job.totalBytes, job.chunkSize, validChunks, job.chunkQueue);
    if (missing.length > 0) {
        // Missing or corrupt chunk detected — retain valid chunks and report error instead of exporting corrupt file
        job.results = validChunks.map(c => ({ start: c.start, end: c.end, chunkId: c.chunkId, size: c.receivedBytes }));
        job.completedBytes = validChunks.reduce((s, c) => s + c.receivedBytes, 0);
        job.chunkQueue = missing;
        recomputeJobDownloadedBytes(job);
        await failJob(
            job,
            `Cannot reconstruct file: ${missing.length} missing or corrupt fragment(s) in storage`
        );
        return;
    }

    const blobs = validChunks.map(c => c.payload);
    const finalBlob = new Blob(blobs, { type: job.mimeType || "application/octet-stream" });

    return new Promise((resolve) => {
        const reader = new FileReader();
        reader.onloadend = async function () {
            if (reader.error || !reader.result) {
                await failJob(job, `File export encoding failed: ${reader.error?.message || "Empty result"}`);
                resolve();
                return;
            }

            try {
                chrome.downloads.download({
                    url: reader.result,
                    filename: job.filename,
                    saveAs: true
                }, async (exportDownloadId) => {
                    const lastErr = chrome.runtime.lastError;
                    if (lastErr || exportDownloadId === undefined || exportDownloadId === null) {
                        const errMsg = lastErr?.message || "File export cancelled or failed";
                        await failJob(job, errMsg);
                        resolve();
                        return;
                    }

                    job.exportDownloadId = exportDownloadId;
                    exportDownloadMap.set(exportDownloadId, job.id);
                    await saveJobToDB(job).catch(() => {});

                    // Check immediate completion in case download finished synchronously
                    try {
                        const items = await chrome.downloads.search({ id: exportDownloadId });
                        if (items?.length && items[0].state === "complete") {
                            exportDownloadMap.delete(exportDownloadId);
                            await finalizeJobExportSuccess(job);
                        } else if (items?.length && items[0].state === "interrupted") {
                            exportDownloadMap.delete(exportDownloadId);
                            await failJob(job, `Export interrupted: ${items[0].error || "unknown"}`);
                        }
                    } catch (_) {}
                    resolve();
                });
            } catch (dlErr) {
                await failJob(job, `chrome.downloads.download failed: ${dlErr.message}`);
                resolve();
            }
        };
        reader.readAsDataURL(finalBlob);
    });
}

if (chrome.downloads?.onChanged?.addListener) {
    chrome.downloads.onChanged.addListener(async (delta) => {
        if (!delta || !delta.id || !exportDownloadMap.has(delta.id)) return;
        const jobId = exportDownloadMap.get(delta.id);
        const job = downloadJobs.get(jobId);

        if (delta.state?.current === "complete") {
            exportDownloadMap.delete(delta.id);
            if (job) {
                await finalizeJobExportSuccess(job);
            } else {
                await deleteJobFromDB(jobId).catch(() => {});
            }
        } else if (delta.state?.current === "interrupted") {
            exportDownloadMap.delete(delta.id);
            if (job) {
                await failJob(job, `Export interrupted: ${delta.error?.current || "user cancelled"}`);
            }
        }
    });
}

function openCenteredPopup() {
    if (isCreatingPopup) return; // Stop rapid-fire duplicate requests from Chrome startup

    // If we think a popup is already open, check if it actually still exists
    if (popupWindowId !== null) {
        chrome.windows.get(popupWindowId, (win) => {
            if (chrome.runtime.lastError || !win) {
                // Window was closed by the user, safe to make a new one
                popupWindowId = null;
                launchPopup();
            } else {
                // Window is already open! Just bring it to the front
                chrome.windows.update(popupWindowId, { focused: true });
            }
        });
    } else {
        launchPopup();
    }
}

function launchPopup() {
    isCreatingPopup = true;
    chrome.windows.getLastFocused((win) => {
        // Handle edge case where Chrome just started and has no focused window yet
        const baseWin = win || { left: 0, top: 0, width: 800, height: 600 };
        const width = 420;
        const height = 450;
        const left = Math.max(0, Math.round(baseWin.left + (baseWin.width / 2) - (width / 2)));
        const top = Math.max(0, Math.round(baseWin.top + (baseWin.height / 2) - (height / 2)));

        chrome.windows.create({
            url: chrome.runtime.getURL("popup.html"),
            type: "popup",
            width: width,
            height: height,
            left: left,
            top: top,
            focused: true
        }, (newWindow) => {
            if (newWindow) {
                popupWindowId = newWindow.id;
            }
            isCreatingPopup = false;
        });
    });
}
chrome.downloads.onCreated.addListener(async (downloadItem) => {
    if (!isEligibleDownload(downloadItem)) return;

    const targetUrl = downloadItem.finalUrl || downloadItem.url;
    if (downloadItem.id !== undefined) {
        probingDownloadIds.add(downloadItem.id);
    }

    try {
        // Verify server range support BEFORE cancelling the native download
        const probe = await probeDownloadSupport(targetUrl, downloadItem.totalBytes);
        if (!probe.supported) {
            console.log(`[System] Preserving native download (${probe.reason})`);
            return;
        }

        const existing = await chrome.downloads.search({ id: downloadItem.id });
        if (!existing.length || existing[0].state !== "in_progress") {
            console.log("[System] Native download no longer in progress; skipping interception.");
            return;
        }

        const contentType = probe.contentType || downloadItem.mime || "";
        const mimeType = contentType ? contentType.split(";")[0].trim() : "application/octet-stream";
        const filename = extractFilename({
            contentDisposition: probe.contentDisposition,
            url: targetUrl,
            downloadItemFilename: existing[0].filename || downloadItem.filename,
            mimeType
        });

        // Cancel native download only after range strategy is verified safe
        try {
            await chrome.downloads.cancel(downloadItem.id);
        } catch (cancelErr) {
            console.warn("[System] Could not cancel native download, aborting interception:", cancelErr);
            return;
        }

        openCenteredPopup();
        await initDownload(targetUrl, probe.totalBytes, probe.validators, {
            filename,
            mimeType,
            nativeDownloadId: downloadItem.id
        });
    } catch (err) {
        console.warn("[System] Interception probe failed; preserving native download:", err);
    } finally {
        if (downloadItem.id !== undefined) {
            probingDownloadIds.delete(downloadItem.id);
        }
    }
});

chrome.runtime.onMessage.addListener((message, sender, sendResponse) => {
    const job = getTargetJob(message);

    if (message.action === "getStatus") {
        sendResponse({
            downloadId: job ? job.id : null,
            filename: job ? job.filename : null,
            status: job ? job.status : "idle",
            isDownloading: job ? job.isDownloading : false,
            isPaused: job ? job.isPaused : false,
            downloadCompleted: job ? job.downloadCompleted : false,
            threads: job ? job.activeThreads : 4,
            error: job ? job.errorMessage : null
        });

        if (job && job.isDownloading && !job.isPaused) {
            if (job.broadcastTimeoutId) {
                clearTimeout(job.broadcastTimeoutId);
            }

            job.broadcastTimeoutId = setTimeout(() => {
                chrome.runtime.sendMessage({
                    action: "downloadInfo",
                    downloadId: job.id,
                    filename: job.filename,
                    supported: true,
                    sizeMB: (job.totalBytes / (1024 * 1024)).toFixed(2),
                    threads: job.activeThreads
                }).catch(() => {});
                broadcastProgress(job, true);
                job.broadcastTimeoutId = null;
            }, 200);
        }
        return true;
    }

    if (message.action === "pause") {
        pauseJob(message.downloadId).then((updated) => {
            sendResponse({ ok: true, status: updated?.status || "idle" });
        });
        return true;
    }

    if (message.action === "resume") {
        resumeJob(message.downloadId).then((updated) => {
            sendResponse({ ok: true, status: updated?.status || "idle" });
        });
        return true;
    }

    if (message.action === "stop") {
        stopJob(message.downloadId).then((updated) => {
            sendResponse({ ok: true, status: updated?.status || "stopped" });
        });
        return true;
    }

    // ==================== SWARM: Get swarm statistics ====================
    if (message.action === "getSwarmStats") {
        const stats = (swarmEnabled && typeof getSwarmStats === "function")
            ? getSwarmStats()
            : { swarmEnabled: false };
        sendResponse(stats);
        return true;
    }

    return true;
});