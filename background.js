// ==================== SWARM ISOLATION (MV3 SERVICE WORKER) ====================
// P2P Swarm (swarm.js) relies on dynamic import() and WebRTC APIs unavailable in
// MV3 ServiceWorkerGlobalScope. Keep swarm.js in the repo but isolate/disable it
// safely so core HTTP Range parallel downloads remain unaffected.
const swarmEnabled = false;

function getSwarmAvailability() {
    return {
        swarmEnabled: false,
        available: false,
        status: "unavailable",
        reason: "P2P Swarm is unavailable in MV3 service worker mode",
        connectedPeers: 0,
        localChunks: 0,
        totalChunksInSwarm: 0
    };
}

const downloadJobs = new Map();
const probingDownloadIds = new Set();
const exportDownloadMap = new Map();
const exportLocks = new Map();
const retryLocks = new Map();
const pendingExportStateEvents = new Map();
let activeJobId = null;
let jobSequence = 0;
let offscreenCreatingPromise = null;

const MAX_CHUNK_RETRIES = 5;
const REQUEST_TIMEOUT_MS = 30000;
const PARTIAL_FLUSH_INTERVAL_MS = 2000;
const PARTIAL_FLUSH_MIN_BYTES = 256 * 1024;
const OFFSCREEN_DOCUMENT_PATH = "offscreen.html";
const HASH_SLICE_BYTES = 1024 * 1024;
const MAX_AUTO_SHA256_BYTES = 256 * 1024 * 1024;
const EMPTY_SHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

// ==================== SAFA CONFIGURATION ====================
const SCHEDULING_MODE_FIXED = "fixed";
const SCHEDULING_MODE_SAFA = "safa";
const SAFA_DEFAULT_ALPHA = 0.3;
const SAFA_MIN_SAMPLE_MS = 120;
const SAFA_MIN_SAMPLE_BYTES = 16 * 1024;
const SAFA_REBALANCE_COOLDOWN_MS = 350;
const SAFA_MIN_DELTA_RATIO = 0.12;
const SAFA_MIN_ASSIGNED_PER_WORKER = 1;
const SAFA_MAX_SHARE_RATIO = 0.70;

let defaultSchedulingMode = SCHEDULING_MODE_FIXED;

function normalizeSchedulingMode(mode) {
    return mode === SCHEDULING_MODE_SAFA ? SCHEDULING_MODE_SAFA : SCHEDULING_MODE_FIXED;
}

function setDefaultSchedulingMode(mode) {
    defaultSchedulingMode = normalizeSchedulingMode(mode);
    return defaultSchedulingMode;
}

function getDefaultSchedulingMode() {
    return defaultSchedulingMode;
}

function createSafaState(alpha = SAFA_DEFAULT_ALPHA) {
    const validAlpha = Number.isFinite(alpha) && alpha > 0 && alpha <= 1 ? alpha : SAFA_DEFAULT_ALPHA;
    return {
        alpha: validAlpha,
        workers: new Map(),
        lastRebalanceTime: 0,
        rebalanceCount: 0,
        schedulingOverheadMs: 0,
        lastShares: {},
        lastAllocationSummary: null
    };
}

function ensureSafaWorkerMetric(job, workerId) {
    if (!job.safaState) {
        job.safaState = createSafaState();
    }
    let metric = job.safaState.workers.get(workerId);
    if (!metric) {
        metric = {
            id: workerId,
            status: "idle",
            eligible: true,
            bytesReceived: 0,
            sampleBytes: 0,
            sampleStartTime: 0,
            lastThroughputBps: null,
            emaThroughputBps: null,
            sharePercent: null,
            assignedQueue: [],
            completedCount: 0,
            failedCount: 0,
            consecutiveFailures: 0,
            lastUpdatedAt: 0
        };
        job.safaState.workers.set(workerId, metric);
    }
    return metric;
}

function updateWorkerThroughput(metric, bytesDelta, elapsedMs, alpha = SAFA_DEFAULT_ALPHA, { forceFinalize = false } = {}) {
    if (!metric || !Number.isFinite(bytesDelta) || bytesDelta <= 0 || !Number.isFinite(elapsedMs) || elapsedMs <= 0) {
        return null;
    }
    if (forceFinalize) {
        if (elapsedMs < 20 || bytesDelta < 512) {
            return null;
        }
    } else if (elapsedMs < SAFA_MIN_SAMPLE_MS || bytesDelta < SAFA_MIN_SAMPLE_BYTES) {
        return null;
    }

    const smoothing = Number.isFinite(alpha) && alpha > 0 && alpha <= 1 ? alpha : SAFA_DEFAULT_ALPHA;
    const currentBps = (bytesDelta * 1000) / elapsedMs;
    const nextEma = metric.emaThroughputBps === null
        ? currentBps
        : (smoothing * currentBps + (1 - smoothing) * metric.emaThroughputBps);

    metric.lastThroughputBps = currentBps;
    metric.emaThroughputBps = nextEma;
    metric.lastUpdatedAt = Date.now();
    return { currentBps, emaBps: nextEma };
}

function computeSafaTargetCounts(workerMetrics, totalChunks, options = {}) {
    const minPerWorker = Number.isSafeInteger(options.minPerWorker) && options.minPerWorker >= 0
        ? options.minPerWorker
        : SAFA_MIN_ASSIGNED_PER_WORKER;
    const maxShareRatio = Number.isFinite(options.maxShareRatio) && options.maxShareRatio > 0 && options.maxShareRatio <= 1
        ? options.maxShareRatio
        : SAFA_MAX_SHARE_RATIO;

    const counts = new Map();
    const shares = new Map();
    if (!Array.isArray(workerMetrics) || totalChunks <= 0) {
        return { counts, shares };
    }

    const eligible = workerMetrics.filter(w => w && w.eligible && w.status !== "failed" && w.status !== "stopped");
    if (eligible.length === 0) {
        return { counts, shares };
    }

    if (eligible.length === 1) {
        counts.set(eligible[0].id, totalChunks);
        shares.set(eligible[0].id, 100);
        return { counts, shares };
    }

    // Compute baseline weight for workers with no throughput history yet using median of measured peers
    const measured = eligible
        .map(w => w.emaThroughputBps)
        .filter(v => Number.isFinite(v) && v > 0)
        .sort((a, b) => a - b);

    const fallbackWeight = measured.length > 0
        ? measured[Math.floor(measured.length / 2)]
        : 1;

    const weights = new Map();
    let totalWeight = 0;
    for (const w of eligible) {
        const weight = Number.isFinite(w.emaThroughputBps) && w.emaThroughputBps > 0
            ? w.emaThroughputBps
            : fallbackWeight;
        weights.set(w.id, weight);
        totalWeight += weight;
    }

    // Tail / small-file case: fewer chunks than eligible workers -> give remaining chunks to fastest workers
    if (totalChunks < eligible.length) {
        const ranked = [...eligible].sort((a, b) => {
            const diff = (weights.get(b.id) || 0) - (weights.get(a.id) || 0);
            if (Math.abs(diff) > 1e-6) return diff;
            return (b.completedCount || 0) - (a.completedCount || 0) || (a.id - b.id);
        });
        for (const w of eligible) {
            counts.set(w.id, 0);
            shares.set(w.id, totalWeight > 0 ? Math.round(((weights.get(w.id) || 0) / totalWeight) * 100) : 0);
        }
        for (let i = 0; i < totalChunks; i++) {
            counts.set(ranked[i].id, 1);
        }
        return { counts, shares };
    }

    // Clamp shares so faster workers get more work without starving slower healthy workers
    const rawShares = new Map();
    for (const w of eligible) {
        rawShares.set(w.id, totalWeight > 0 ? (weights.get(w.id) / totalWeight) : (1 / eligible.length));
    }

    const effectiveMaxShare = Math.max(1 / eligible.length, maxShareRatio);
    const clamped = new Map();
    let lockedShare = 0;
    const unlockedIds = [];
    for (const w of eligible) {
        const s = rawShares.get(w.id);
        if (s > effectiveMaxShare) {
            clamped.set(w.id, effectiveMaxShare);
            lockedShare += effectiveMaxShare;
        } else {
            unlockedIds.push(w.id);
        }
    }

    if (unlockedIds.length > 0 && lockedShare < 1) {
        const unlockedRawSum = unlockedIds.reduce((sum, id) => sum + rawShares.get(id), 0);
        const remainingShare = 1 - lockedShare;
        for (const id of unlockedIds) {
            clamped.set(id, unlockedRawSum > 0 ? (rawShares.get(id) / unlockedRawSum) * remainingShare : (remainingShare / unlockedIds.length));
        }
    } else {
        for (const w of eligible) {
            if (!clamped.has(w.id)) clamped.set(w.id, 1 / eligible.length);
        }
    }

    let allocated = 0;
    const remainders = [];
    const effectiveMin = totalChunks >= eligible.length * minPerWorker ? minPerWorker : 0;
    const maxAllowed = Math.max(effectiveMin, Math.ceil(effectiveMaxShare * totalChunks));

    for (const w of eligible) {
        const share = clamped.get(w.id);
        shares.set(w.id, Math.round(share * 100));
        const exact = share * totalChunks;
        const base = Math.min(maxAllowed, Math.max(effectiveMin, Math.floor(exact)));
        counts.set(w.id, base);
        allocated += base;
        remainders.push({ id: w.id, rem: exact - Math.floor(exact), weight: weights.get(w.id) || 0 });
    }

    // Reconcile rounding differences deterministically
    if (allocated < totalChunks) {
        remainders.sort((a, b) => (b.rem - a.rem) || (b.weight - a.weight) || (a.id - b.id));
        let idx = 0;
        while (allocated < totalChunks && idx < remainders.length * 4) {
            const target = remainders[idx % remainders.length];
            const cur = counts.get(target.id);
            if (cur < maxAllowed || idx >= remainders.length) {
                counts.set(target.id, cur + 1);
                allocated += 1;
            }
            idx += 1;
        }
    } else if (allocated > totalChunks) {
        remainders.sort((a, b) => (a.rem - b.rem) || (a.weight - b.weight) || (b.id - a.id));
        let idx = 0;
        while (allocated > totalChunks && idx < remainders.length * 4) {
            const target = remainders[idx % remainders.length];
            const cur = counts.get(target.id);
            if (cur > effectiveMin) {
                counts.set(target.id, cur - 1);
                allocated -= 1;
            }
            idx += 1;
        }
    }

    return { counts, shares };
}

function collectRemainingChunks(job) {
    const byStart = new Map();
    if (Array.isArray(job.chunkQueue)) {
        for (const c of job.chunkQueue) {
            if (c && Number.isSafeInteger(c.start) && Number.isSafeInteger(c.end) && c.start <= c.end) {
                byStart.set(c.start, { start: c.start, end: c.end, retryCount: c.retryCount || 0 });
            }
        }
    }
    if (job.safaState?.workers instanceof Map) {
        for (const metric of job.safaState.workers.values()) {
            if (Array.isArray(metric.assignedQueue)) {
                for (const c of metric.assignedQueue) {
                    if (c && Number.isSafeInteger(c.start) && Number.isSafeInteger(c.end) && c.start <= c.end && !byStart.has(c.start)) {
                        byStart.set(c.start, { start: c.start, end: c.end, retryCount: c.retryCount || 0 });
                    }
                }
            }
        }
    }
    return Array.from(byStart.values()).sort((a, b) => a.start - b.start);
}

function releaseWorkerAssignedChunks(job, workerId) {
    const metric = job.safaState?.workers?.get(workerId);
    if (!metric || !Array.isArray(metric.assignedQueue) || metric.assignedQueue.length === 0) return 0;

    const existingStarts = new Set((job.chunkQueue || []).map(c => c.start));
    let moved = 0;
    while (metric.assignedQueue.length > 0) {
        const c = metric.assignedQueue.shift();
        if (c && !existingStarts.has(c.start)) {
            job.chunkQueue.push({ start: c.start, end: c.end, retryCount: c.retryCount || 0 });
            existingStarts.add(c.start);
            moved += 1;
        }
    }
    if (moved > 0) {
        job.chunkQueue.sort((a, b) => a.start - b.start);
    }
    return moved;
}

function rebalanceSafaAssignments(job, generation, { force = false, reason = "periodic" } = {}) {
    if (!job || job.schedulingMode !== SCHEDULING_MODE_SAFA) return false;
    if (job.status !== "downloading" || job.workerPoolGeneration !== generation) return false;
    if (!job.safaState) job.safaState = createSafaState();

    const now = typeof performance !== "undefined" ? performance.now() : Date.now();
    if (!force && job.safaState.rebalanceCount > 0 && (now - job.safaState.lastRebalanceTime) < SAFA_REBALANCE_COOLDOWN_MS) {
        return false;
    }

    const activeWorkers = Array.from(job.safaState.workers.values());
    const eligibleWorkers = activeWorkers.filter(w => w.eligible && w.status !== "failed" && w.status !== "stopped");

    // Total unassigned pool = job.chunkQueue + unstarted assignedQueue items (never active running chunks!)
    const pool = collectRemainingChunks(job);
    if (pool.length === 0 || eligibleWorkers.length === 0) {
        return false;
    }

    const tStart = typeof performance !== "undefined" ? performance.now() : Date.now();
    const { counts, shares } = computeSafaTargetCounts(activeWorkers, pool.length);

    // Hysteresis: avoid churn if shares didn't shift meaningfully and no worker is starved/overloaded
    if (!force && Object.keys(job.safaState.lastShares).length > 0 && job.chunkQueue.length === 0) {
        let maxShift = 0;
        for (const [id, pct] of shares.entries()) {
            const prevPct = job.safaState.lastShares[id] ?? pct;
            maxShift = Math.max(maxShift, Math.abs(pct - prevPct) / 100);
        }
        const anyStarved = eligibleWorkers.some(w => (counts.get(w.id) || 0) > 0 && w.assignedQueue.length === 0);
        if (maxShift < SAFA_MIN_DELTA_RATIO && !anyStarved) {
            return false;
        }
    }

    // Clear unstarted queues and reassign deterministically without touching any active in-flight chunk
    job.chunkQueue = [];
    for (const metric of activeWorkers) {
        metric.assignedQueue = [];
        metric.sharePercent = shares.has(metric.id) ? shares.get(metric.id) : null;
    }

    let cursor = 0;
    const orderedWorkers = [...eligibleWorkers].sort((a, b) => (counts.get(b.id) || 0) - (counts.get(a.id) || 0) || (a.id - b.id));
    for (const metric of orderedWorkers) {
        const take = counts.get(metric.id) || 0;
        for (let i = 0; i < take && cursor < pool.length; i++) {
            metric.assignedQueue.push(pool[cursor++]);
        }
    }
    while (cursor < pool.length) {
        job.chunkQueue.push(pool[cursor++]);
    }

    const tEnd = typeof performance !== "undefined" ? performance.now() : Date.now();
    job.safaState.lastRebalanceTime = now;
    job.safaState.rebalanceCount += 1;
    job.safaState.schedulingOverheadMs += Math.max(0, tEnd - tStart);

    const shareRecord = {};
    const parts = [];
    for (const [id, pct] of shares.entries()) {
        shareRecord[id] = pct;
        parts.push(`W${id}:${pct}%`);
    }
    job.safaState.lastShares = shareRecord;
    job.safaState.lastAllocationSummary = `${parts.join(" · ")} (${reason})`;

    return true;
}

function acquireNextChunkForWorker(job, workerId, generation) {
    if (!job || job.workerPoolGeneration !== generation || job.status !== "downloading") {
        return null;
    }
    if (job.schedulingMode !== SCHEDULING_MODE_SAFA) {
        return job.chunkQueue.shift() || null;
    }

    const metric = ensureSafaWorkerMetric(job, workerId);
    if (metric.assignedQueue.length > 0) {
        return metric.assignedQueue.shift();
    }

    rebalanceSafaAssignments(job, generation, { force: true, reason: "worker_idle" });
    if (metric.assignedQueue.length > 0) {
        return metric.assignedQueue.shift();
    }
    return job.chunkQueue.shift() || null;
}

let popupWindowId = null;
let isCreatingPopup = false;

function normalizeSha256(value) {
    if (typeof value !== "string") return null;
    const trimmed = value.trim().toLowerCase();
    return trimmed.length > 0 ? trimmed : null;
}

function isValidSha256Hex(value) {
    return typeof value === "string" && /^[0-9a-f]{64}$/.test(value);
}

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
    expectedSha256 = null,
    chunkSize,
    activeThreads,
    schedulingMode = null,
    safaAlpha = SAFA_DEFAULT_ALPHA,
    chunks = []
}) {
    const resolvedMode = normalizeSchedulingMode(schedulingMode || defaultSchedulingMode);
    const job = {
        id: id || generateJobId(nativeDownloadId),
        nativeDownloadId,
        url,
        filename,
        mimeType,
        totalBytes,
        validators: validators || { strongETag: null, etag: null, lastModified: null, ifRange: null },
        expectedSha256: normalizeSha256(expectedSha256),
        computedSha256: null,
        integrityStatus: null,
        schedulingMode: resolvedMode,
        safaState: createSafaState(safaAlpha),
        status: "downloading",
        isDownloading: true,
        isPaused: false,
        downloadCompleted: false,
        dataCleared: false,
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
        exportPromise: null,
        exportDownloadId: null,
        exportObjectUrl: null,
        exportViaOffscreen: false,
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

    let settledSynchronously = false;
    const promise = new Promise((resolve, reject) => {
        let request;
        try {
            request = indexedDB.open(IDB_NAME, IDB_VERSION);
        } catch (err) {
            settledSynchronously = true;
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

    if (!settledSynchronously) {
        dbOpenPromise = promise;
    }
    return promise;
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
        schedulingMode: normalizeSchedulingMode(job.schedulingMode),
        safaAlpha: job.safaState?.alpha ?? SAFA_DEFAULT_ALPHA,
        status: job.status,
        isPaused: Boolean(job.isPaused),
        downloadCompleted: Boolean(job.downloadCompleted),
        dataCleared: Boolean(job.dataCleared),
        errorMessage: job.errorMessage || null,
        exportDownloadId: job.exportDownloadId ?? null,
        exportObjectUrl: job.exportObjectUrl || null,
        exportViaOffscreen: Boolean(job.exportViaOffscreen),
        expectedSha256: job.expectedSha256 || null,
        computedSha256: job.computedSha256 || null,
        integrityStatus: job.integrityStatus || null,
        completedBytes: job.completedBytes || 0,
        remainingChunks: collectRemainingChunks(job),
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

                // Never resurrect stopped or completed downloads
                if (record.status === "stopped" || record.status === "stopping") {
                    await deleteJobFromDB(record.id).catch(() => {});
                    continue;
                }
                if (record.status === "completed") {
                    continue;
                }

                // Validate required job metadata (allow totalBytes === 0 for zero-byte files)
                if (
                    !record.url ||
                    !Number.isSafeInteger(record.totalBytes) ||
                    record.totalBytes < 0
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

                if (record.status === "error") {
                    const hasRecoverableChunks = record.totalBytes === 0
                        ? rawChunks.length === 0
                        : validChunks.length > 0;
                    if (!hasRecoverableChunks) {
                        console.log(`[IDB] Skipping non-recoverable error job ${record.id} (no valid persisted chunks)`);
                        continue;
                    }
                }

                if (record.status !== "error" && corruptChunkIds.length > 0) {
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

                const prevActiveJobId = activeJobId;
                const job = createDownloadJob({
                    id: record.id,
                    nativeDownloadId: record.nativeDownloadId ?? null,
                    url: record.url,
                    filename: record.filename || "downloaded_file",
                    mimeType: record.mimeType || "application/octet-stream",
                    totalBytes: record.totalBytes,
                    validators: record.validators || null,
                    expectedSha256: record.expectedSha256 || null,
                    chunkSize,
                    activeThreads,
                    schedulingMode: record.schedulingMode || SCHEDULING_MODE_FIXED,
                    safaAlpha: record.safaAlpha,
                    chunks: missingChunks
                });

                job.createdAt = record.createdAt || Date.now();
                job.updatedAt = record.updatedAt || Date.now();
                job.computedSha256 = record.computedSha256 || null;
                job.integrityStatus = record.integrityStatus || null;
                job.exportDownloadId = record.exportDownloadId ?? null;
                job.exportObjectUrl = record.exportObjectUrl || null;
                job.exportViaOffscreen = Boolean(record.exportViaOffscreen);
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

                if (record.status === "error") {
                    job.status = "error";
                    job.isPaused = false;
                    job.isDownloading = false;
                    job.downloadCompleted = false;
                    job.dataCleared = Boolean(record.dataCleared);
                    job.errorMessage = record.errorMessage || "Previous download or export failed";
                    job.exportDownloadId = null;
                    job.exportObjectUrl = null;
                    if (prevActiveJobId && downloadJobs.has(prevActiveJobId)) {
                        activeJobId = prevActiveJobId;
                    }
                    restoredAny = true;
                    console.log(`[IDB] Restored recoverable error job ${job.id} (${completedBytes}/${job.totalBytes} bytes cached)`);
                    continue;
                }

                // Recover in-progress or interrupted export without triggering duplicate exports
                if (record.status === "exporting") {
                    job.status = "exporting";
                    job.isPaused = false;
                    job.isDownloading = false;
                    restoredAny = true;

                    if (record.exportDownloadId !== null && record.exportDownloadId !== undefined) {
                        exportDownloadMap.set(record.exportDownloadId, job.id);
                        let exportItem = null;
                        if (typeof chrome !== "undefined" && chrome.downloads?.search) {
                            try {
                                const items = await chrome.downloads.search({ id: record.exportDownloadId });
                                exportItem = Array.isArray(items) && items.length > 0 ? items[0] : null;
                            } catch (_) {
                                exportItem = null;
                            }
                        }

                        if (exportItem?.state === "complete") {
                            exportDownloadMap.delete(record.exportDownloadId);
                            await revokeExportObjectUrl(job.exportObjectUrl, job.exportViaOffscreen).catch(() => {});
                            await finalizeJobExportSuccess(job);
                        } else if (exportItem?.state === "in_progress") {
                            console.log(`[IDB] Resuming tracking of in-progress export ${record.exportDownloadId} for ${job.id}`);
                        } else {
                            exportDownloadMap.delete(record.exportDownloadId);
                            await revokeExportObjectUrl(job.exportObjectUrl, job.exportViaOffscreen).catch(() => {});
                            job.exportDownloadId = null;
                            job.exportObjectUrl = null;
                            const reason = exportItem?.state === "interrupted"
                                ? `Export interrupted before restart: ${exportItem.error || "unknown"}`
                                : "Export could not be confirmed after service-worker restart; downloaded chunks preserved";
                            await failJob(job, reason);
                        }
                    } else {
                        await revokeExportObjectUrl(job.exportObjectUrl, job.exportViaOffscreen).catch(() => {});
                        job.exportObjectUrl = null;
                        await failJob(
                            job,
                            "Export interrupted during service-worker termination; downloaded chunks preserved for recovery"
                        );
                    }
                    continue;
                }

                // Active job interrupted by SW termination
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
        if (chunkStore.indexNames.contains("by_downloadId")) {
            const index = chunkStore.index("by_downloadId");
            await new Promise((resolve, reject) => {
                const cursorReq = index.openKeyCursor();
                cursorReq.onsuccess = (event) => {
                    const cursor = event.target.result;
                    if (!cursor) {
                        resolve();
                        return;
                    }
                    const dlId = cursor.key;
                    if (!validJobIds.has(dlId) && !downloadJobs.has(dlId)) {
                        chunkStore.delete(cursor.primaryKey);
                    }
                    cursor.continue();
                };
                cursorReq.onerror = () => reject(cursorReq.error || new Error("Failed scanning chunk keys"));
            });
        } else {
            const allChunks = await idbRequestToPromise(chunkStore.getAll());
            for (const c of allChunks) {
                if (!c || (!validJobIds.has(c.downloadId) && !downloadJobs.has(c.downloadId))) {
                    chunkStore.delete(c.chunkId);
                }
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
    return DynamicChunkOptimizer.getOptimalChunkSize(totalBytes, 0);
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

function broadcastProgress(job, force = false) {
    if (!job || job.status !== "downloading" || job.isPaused) return;

    const now = Date.now();
    if (!force && now - job.lastProgressBroadcastTime < 500) return;
    job.lastProgressBroadcastTime = now;

    recomputeJobDownloadedBytes(job);
    const elapsed = (now - job.startTime) / 1000;
    const speedBps = elapsed >= 0.5 && job.sessionDownloadedBytes > 0 ? job.sessionDownloadedBytes / elapsed : 0;

    const measuredMbps = job.bandwidthDetector.recordMeasurement(job.sessionDownloadedBytes, now);
    if (measuredMbps !== null) {
        console.log(`[Bandwidth][${job.id}] Measured: ${measuredMbps.toFixed(2)} Mbps, Avg: ${job.bandwidthDetector.getAverageBandwidth().toFixed(2)} Mbps`);
    }

    let speedText = `${(speedBps / 1024).toFixed(2)} KB/s`;
    if (speedBps > 1024 * 1024) {
        speedText = `${(speedBps / (1024 * 1024)).toFixed(2)} MB/s`;
    }

    const remainingBytes = Math.max(0, job.totalBytes - job.globalDownloadedBytes);
    const etaSeconds = speedBps > 0 ? Math.ceil(remainingBytes / speedBps) : null;
    const globalPercent = job.totalBytes > 0 ? Math.round((job.globalDownloadedBytes / job.totalBytes) * 100) : 0;
    const threadsData = Object.keys(job.threadProgress).map(id => ({
        id: id,
        percent: job.threadProgress[id].percent,
        downloadedMB: job.threadProgress[id].downloadedMB,
        totalMB: job.threadProgress[id].totalMB
    }));
    const avgBandwidth = job.bandwidthDetector.getAverageBandwidth();

    if (typeof chrome !== "undefined" && chrome.runtime?.sendMessage) {
        const safaSnapshot = serializeSafaSnapshot(job);
        chrome.runtime.sendMessage({
            action: "updateProgress",
            downloadId: job.id,
            filename: job.filename,
            status: job.status,
            globalPercent: globalPercent,
            speed: speedText,
            speedBps: Math.round(speedBps),
            etaSeconds,
            downloadedBytes: job.globalDownloadedBytes,
            totalBytes: job.totalBytes,
            globalDownloadedMB: job.globalDownloadedBytes / (1024 * 1024),
            globalTotalMB: job.totalBytes / (1024 * 1024),
            threadsData: threadsData,
            bandwidth: avgBandwidth > 0 ? avgBandwidth.toFixed(2) : "--",
            activeThreads: job.activeThreads,
            activeWorkersCount: job.activeWorkers.size,
            chunkCount: safaSnapshot.chunks.pending,
            safa: safaSnapshot
        }).catch(() => {});
    }
}

function serializeSafaSnapshot(job, precomputedPendingCount = null) {
    if (!job) return null;
    const mode = normalizeSchedulingMode(job.schedulingMode);
    const safaState = job.safaState || createSafaState();
    const isSafaActive = mode === SCHEDULING_MODE_SAFA && job.status === "downloading" && !job.isPaused;

    const pendingCount = Number.isSafeInteger(precomputedPendingCount)
        ? precomputedPendingCount
        : collectRemainingChunks(job).length;
    let assignedCount = 0;
    const workers = [];

    if (job.activeWorkers instanceof Map) {
        for (const [wid, w] of job.activeWorkers.entries()) {
            if (w && w.chunk) assignedCount += 1;
            const m = safaState.workers.get(wid);
            if (!m) {
                workers.push({
                    id: wid,
                    status: w?.chunk ? "active" : "idle",
                    eligible: true,
                    throughputBps: null,
                    emaThroughputBps: null,
                    sharePercent: null,
                    assignedCount: w?.chunk ? 1 : 0,
                    completedCount: 0,
                    failedCount: 0
                });
            }
        }
    }

    for (const m of safaState.workers.values()) {
        const activeEntry = job.activeWorkers instanceof Map ? job.activeWorkers.get(m.id) : null;
        const activeForWorker = activeEntry && activeEntry.chunk ? 1 : 0;
        const queuedForWorker = Array.isArray(m.assignedQueue) ? m.assignedQueue.length : 0;
        assignedCount += queuedForWorker;
        workers.push({
            id: m.id,
            status: m.status,
            eligible: Boolean(m.eligible),
            throughputBps: Number.isFinite(m.lastThroughputBps) ? Math.round(m.lastThroughputBps) : null,
            emaThroughputBps: Number.isFinite(m.emaThroughputBps) ? Math.round(m.emaThroughputBps) : null,
            sharePercent: Number.isFinite(m.sharePercent) ? m.sharePercent : null,
            assignedCount: activeForWorker + queuedForWorker,
            completedCount: m.completedCount || 0,
            failedCount: m.failedCount || 0
        });
    }

    workers.sort((a, b) => a.id - b.id);
    const completedChunksCount = Array.isArray(job.results) ? job.results.length : 0;

    return {
        mode,
        active: isSafaActive,
        alpha: safaState.alpha,
        rebalanceCount: safaState.rebalanceCount || 0,
        schedulingOverheadMs: Number((safaState.schedulingOverheadMs || 0).toFixed(2)),
        lastAllocationSummary: mode === SCHEDULING_MODE_SAFA ? (safaState.lastAllocationSummary || null) : null,
        chunks: {
            assigned: assignedCount,
            completed: completedChunksCount,
            pending: pendingCount
        },
        workers
    };
}

function serializeJobSnapshot(job) {
    if (!job) return null;
    recomputeJobDownloadedBytes(job);

    const downloadedBytes = job.globalDownloadedBytes || 0;
    const totalBytes = Number.isSafeInteger(job.totalBytes) ? job.totalBytes : 0;
    const isActiveDownloading = job.status === "downloading" && !job.isPaused;
    const elapsed = isActiveDownloading && job.startTime ? (Date.now() - job.startTime) / 1000 : 0;
    const speedBps = (isActiveDownloading && elapsed >= 0.5 && job.sessionDownloadedBytes > 0)
        ? Math.round(job.sessionDownloadedBytes / elapsed)
        : 0;
    const remainingBytes = Math.max(0, totalBytes - downloadedBytes);
    const etaSeconds = (isActiveDownloading && speedBps > 0)
        ? Math.ceil(remainingBytes / speedBps)
        : null;

    let percent = 0;
    if (job.downloadCompleted || job.status === "completed") {
        percent = 100;
    } else if (totalBytes === 0 && job.status === "exporting") {
        percent = 100;
    } else if (totalBytes > 0) {
        percent = Math.min(100, Math.round((downloadedBytes / totalBytes) * 100));
    }

    const activeWorkersCount = job.activeWorkers instanceof Map ? job.activeWorkers.size : 0;
    const remainingList = collectRemainingChunks(job);
    const hasIncompleteChunks = remainingList.length > 0;

    return {
        downloadId: job.id,
        filename: job.filename || "downloaded_file",
        mimeType: job.mimeType || "application/octet-stream",
        status: job.status,
        schedulingMode: normalizeSchedulingMode(job.schedulingMode),
        isDownloading: Boolean(job.isDownloading),
        isPaused: Boolean(job.isPaused),
        downloadCompleted: Boolean(job.downloadCompleted),
        error: job.errorMessage || null,
        downloadedBytes,
        totalBytes,
        percent,
        speedBps,
        etaSeconds,
        activeWorkersCount,
        activeThreads: job.activeThreads || 1,
        remainingChunksCount: remainingList.length,
        integrityStatus: job.integrityStatus || null,
        safa: serializeSafaSnapshot(job, remainingList.length),
        canPause: job.status === "downloading" && !job.isPaused && !job.pausePromise,
        canResume: job.status === "paused" && !job.resumePromise,
        canStop: ["downloading", "paused", "pausing", "exporting", "error"].includes(job.status) && !job.stopPromise,
        canRetryExport: job.status === "error" && !job.dataCleared && !hasIncompleteChunks && !retryLocks.has(job.id) && !exportLocks.has(job.id),
        createdAt: job.createdAt || 0,
        updatedAt: job.updatedAt || 0
    };
}

function broadcastJobState(job) {
    if (!job || typeof chrome === "undefined" || !chrome.runtime?.sendMessage) return;
    chrome.runtime.sendMessage({
        action: "jobStateChanged",
        downloadId: job.id,
        job: serializeJobSnapshot(job)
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

function hasActiveInFlightChunks(job) {
    if (!(job?.activeWorkers instanceof Map)) return false;
    for (const worker of job.activeWorkers.values()) {
        if (worker && worker.chunk) return true;
    }
    return false;
}

function areAllChunksFinished(job, generation) {
    if (!job || job.workerPoolGeneration !== generation || job.status !== "downloading") {
        return false;
    }
    return collectRemainingChunks(job).length === 0 && !hasActiveInFlightChunks(job);
}

function wakeSleepingWorkersIfDone(job, generation) {
    if (!areAllChunksFinished(job, generation)) return false;
    let wokeAny = false;
    for (const worker of job.activeWorkers.values()) {
        if (worker?.sleepController && !worker.sleepController.signal.aborted) {
            try {
                worker.sleepController.abort(new DOMException("All chunks completed", "AbortError"));
                wokeAny = true;
            } catch (_) {}
        }
    }
    return wokeAny;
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
        job.dataCleared = true;
        job.chunkQueue = [];
        if (job.exportObjectUrl) {
            await revokeExportObjectUrl(job.exportObjectUrl, job.exportViaOffscreen).catch(() => {});
            job.exportObjectUrl = null;
        }
        if (job.exportDownloadId !== null && job.exportDownloadId !== undefined) {
            exportDownloadMap.delete(job.exportDownloadId);
            job.exportDownloadId = null;
        }

        job.results = [];
        job.completedBytes = 0;
        await clearJobChunksFromDB(job.id).catch(() => {});
    }

    await saveJobToDB(job).catch(err => {
        console.warn(`[IDB] Could not persist error state for ${job.id}:`, err);
    });

    broadcastJobState(job);
    if (typeof chrome !== "undefined" && chrome.runtime?.sendMessage) {
        chrome.runtime.sendMessage({
            action: "downloadError",
            downloadId: job.id,
            error: reason
        }).catch(() => {});
    }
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
        sleepController: null,
        chunk: null,
        downloaded: 0
    };
    job.activeWorkers.set(id, workerEntry);

    const safaMetric = ensureSafaWorkerMetric(job, id);
    safaMetric.status = "active";
    safaMetric.eligible = true;
    safaMetric.consecutiveFailures = 0;
    safaMetric.sampleBytes = 0;
    safaMetric.sampleStartTime = 0;

    try {
        while (true) {
            if (
                job.workerPoolGeneration !== generation ||
                job.status !== "downloading" ||
                workerEntry.controller.signal.aborted
            ) {
                break;
            }

            const chunk = acquireNextChunkForWorker(job, id, generation);
            if (!chunk) break;

            workerEntry.chunk = chunk;
            workerEntry.downloaded = 0;
            const chunkAttemptStart = typeof performance !== "undefined" ? performance.now() : Date.now();
            safaMetric.sampleBytes = 0;
            safaMetric.sampleStartTime = chunkAttemptStart;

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

                    if (job.schedulingMode === SCHEDULING_MODE_SAFA) {
                        safaMetric.bytesReceived += value.length;
                        safaMetric.sampleBytes += value.length;
                        const nowSample = typeof performance !== "undefined" ? performance.now() : Date.now();
                        const windowElapsed = nowSample - safaMetric.sampleStartTime;
                        const updated = updateWorkerThroughput(
                            safaMetric,
                            safaMetric.sampleBytes,
                            windowElapsed,
                            job.safaState?.alpha ?? SAFA_DEFAULT_ALPHA
                        );
                        if (updated) {
                            safaMetric.sampleBytes = 0;
                            safaMetric.sampleStartTime = nowSample;
                            rebalanceSafaAssignments(job, generation, { reason: "throughput_update" });
                        }
                    }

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

                safaMetric.completedCount += 1;
                safaMetric.consecutiveFailures = 0;
                safaMetric.eligible = true;
                if (job.schedulingMode === SCHEDULING_MODE_SAFA) {
                    const nowFinish = typeof performance !== "undefined" ? performance.now() : Date.now();
                    if (safaMetric.sampleBytes > 0) {
                        updateWorkerThroughput(
                            safaMetric,
                            safaMetric.sampleBytes,
                            nowFinish - safaMetric.sampleStartTime,
                            job.safaState?.alpha ?? SAFA_DEFAULT_ALPHA,
                            { forceFinalize: true }
                        );
                        safaMetric.sampleBytes = 0;
                        safaMetric.sampleStartTime = nowFinish;
                    }
                    rebalanceSafaAssignments(job, generation, { reason: "chunk_completed" });
                }
                wakeSleepingWorkersIfDone(job, generation);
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

                safaMetric.failedCount += 1;
                safaMetric.consecutiveFailures += 1;
                if (job.schedulingMode === SCHEDULING_MODE_SAFA) {
                    safaMetric.eligible = false;
                    releaseWorkerAssignedChunks(job, id);
                }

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

                if (job.schedulingMode === SCHEDULING_MODE_SAFA) {
                    rebalanceSafaAssignments(job, generation, { force: true, reason: "worker_failed" });
                }

                try {
                    await saveCheckpoint(job, true);
                } catch (storageErr) {
                    const info = classifyStorageError(storageErr, "Checkpoint persistence failed");
                    await failJob(job, info.message, generation);
                    return;
                }

                if (
                    job.workerPoolGeneration !== generation ||
                    job.status !== "downloading" ||
                    workerEntry.controller.signal.aborted
                ) {
                    return;
                }
                if (areAllChunksFinished(job, generation)) {
                    break;
                }

                const delay = Math.min(1000 * Math.pow(2, nextRetryCount - 1), 15000);
                const sleepController = new AbortController();
                workerEntry.sleepController = sleepController;
                const onWorkerAbort = () => {
                    try {
                        sleepController.abort(workerEntry.controller.signal.reason);
                    } catch (_) {}
                };
                if (workerEntry.controller.signal.aborted) {
                    onWorkerAbort();
                } else {
                    workerEntry.controller.signal.addEventListener("abort", onWorkerAbort, { once: true });
                }
                try {
                    await abortableSleep(delay, sleepController.signal);
                } catch (_) {
                    if (
                        job.workerPoolGeneration !== generation ||
                        job.status !== "downloading" ||
                        workerEntry.controller.signal.aborted
                    ) {
                        // Woken immediately by pause, stop, or fatal failure during retry backoff
                        return;
                    }
                    // Otherwise woken early because peers finished all chunks; loop to re-check queue
                } finally {
                    workerEntry.controller.signal.removeEventListener("abort", onWorkerAbort);
                    if (workerEntry.sleepController === sleepController) {
                        workerEntry.sleepController = null;
                    }
                }

                if (job.schedulingMode === SCHEDULING_MODE_SAFA) {
                    const otherHealthy = Array.from(job.safaState?.workers?.values() || []).some(
                        w => w.id !== id && w.eligible && w.status === "active"
                    );
                    if (safaMetric.consecutiveFailures < 3 || !otherHealthy) {
                        safaMetric.eligible = true;
                    }
                }
            } finally {
                if (timeoutId !== null) clearTimeout(timeoutId);
                workerEntry.controller.signal.removeEventListener("abort", forwardAbort);
                chunks = [];
                workerEntry.downloaded = 0;
                workerEntry.chunk = null;
            }
        }
    } finally {
        releaseWorkerAssignedChunks(job, id);
        if (job.activeWorkers.get(id) === workerEntry) {
            job.activeWorkers.delete(id);
        }
        safaMetric.status = job.status === "stopped" ? "stopped" : (safaMetric.failedCount > 0 && safaMetric.completedCount === 0 ? "failed" : "idle");
        safaMetric.eligible = false;
        recomputeJobDownloadedBytes(job);
        wakeSleepingWorkersIfDone(job, generation);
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
    if (!job.safaState) {
        job.safaState = createSafaState();
    }

    const totalRemaining = collectRemainingChunks(job).length;
    const workerCount = Math.max(1, Math.min(job.activeThreads, Math.max(1, totalRemaining)));
    const workers = [];
    for (let i = 0; i < workerCount; i++) {
        ensureSafaWorkerMetric(job, i);
        workers.push(downloadWorker(job, i, generation));
    }

    const poolPromise = Promise.all(workers).then(async () => {
        if (job.poolPromise === poolPromise) {
            job.poolPromise = null;
        }
        const pendingChunks = collectRemainingChunks(job);
        if (
            job.workerPoolGeneration === generation &&
            job.status === "downloading" &&
            pendingChunks.length === 0 &&
            job.activeWorkers.size === 0
        ) {
            await mergeChunks(job);
        } else if (
            job.workerPoolGeneration === generation &&
            job.status === "downloading" &&
            pendingChunks.length > 0 &&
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
    const expectedSha256 = options.expectedSha256 || null;
    const schedulingMode = normalizeSchedulingMode(options.schedulingMode || defaultSchedulingMode);

    const activeThreads = Number.isSafeInteger(options.activeThreads) && options.activeThreads > 0
        ? options.activeThreads
        : calculateDynamicThreads(totalBytes);
    const chunkSize = Number.isSafeInteger(options.chunkSize) && options.chunkSize > 0
        ? options.chunkSize
        : DynamicChunkOptimizer.getOptimalChunkSize(totalBytes, 0);
    const chunks = createChunks(totalBytes, chunkSize);

    const job = createDownloadJob({
        nativeDownloadId,
        url,
        filename,
        mimeType,
        totalBytes,
        validators,
        expectedSha256,
        chunkSize,
        activeThreads,
        schedulingMode,
        safaAlpha: options.safaAlpha,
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

    // P2P Swarm is isolated/disabled in MV3 service worker mode (see swarmEnabled = false).
    broadcastJobState(job);
    if (typeof chrome !== "undefined" && chrome.runtime?.sendMessage) {
        chrome.runtime.sendMessage({
            action: "updateProgress",
            downloadId: job.id,
            filename: job.filename,
            status: job.status,
            globalPercent: 0,
            speed: "0 KB/s",
            speedBps: 0,
            etaSeconds: null,
            downloadedBytes: 0,
            totalBytes: job.totalBytes,
            globalDownloadedMB: 0,
            globalTotalMB: (job.totalBytes / (1024 * 1024)).toFixed(2),
            threadsData: [],
            bandwidth: null,
            activeThreads: job.activeThreads,
            activeWorkersCount: 0
        }).catch(() => {});
    }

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
        if (job.broadcastTimeoutId) {
            clearTimeout(job.broadcastTimeoutId);
            job.broadcastTimeoutId = null;
        }
        broadcastJobState(job);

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
                broadcastJobState(job);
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

        if (collectRemainingChunks(job).length === 0) {
            await mergeChunks(job);
            return job;
        }

        broadcastJobState(job);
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
        broadcastJobState(job);

        abortJobWorkers(job, "Stopped by user");
        if (job.poolPromise) {
            await job.poolPromise.catch(() => {});
        }

        if (job.exportObjectUrl) {
            await revokeExportObjectUrl(job.exportObjectUrl, job.exportViaOffscreen).catch(() => {});
            job.exportObjectUrl = null;
        }
        if (job.exportDownloadId !== null && job.exportDownloadId !== undefined) {
            exportDownloadMap.delete(job.exportDownloadId);
            job.exportDownloadId = null;
        }

        job.results = [];
        job.completedBytes = 0;
        job.threadProgress = {};
        job.globalDownloadedBytes = 0;
        job.sessionDownloadedBytes = 0;
        job.lastProgressBroadcastTime = 0;
        job.bandwidthDetector?.reset();
        if (job.safaState?.workers instanceof Map) {
            for (const m of job.safaState.workers.values()) {
                m.assignedQueue = [];
            }
        }
        job.status = "stopped";

        await clearCheckpoint(job.id);
        broadcastJobState(job);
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

    if (job.exportDownloadId !== null && job.exportDownloadId !== undefined) {
        exportDownloadMap.delete(job.exportDownloadId);
    }
    if (job.exportObjectUrl) {
        await revokeExportObjectUrl(job.exportObjectUrl, job.exportViaOffscreen).catch(() => {});
        job.exportObjectUrl = null;
    }

    job.status = "completed";
    job.isDownloading = false;
    job.downloadCompleted = true;
    job.exportDownloadId = null;

    await deleteJobFromDB(job.id).catch(err => {
        console.error(`[IDB] Cleanup after export failed for ${job.id}:`, err);
    });
    resumeAttempts = 0;

    if (job.broadcastTimeoutId) {
        clearTimeout(job.broadcastTimeoutId);
        job.broadcastTimeoutId = null;
    }

    broadcastJobState(job);
    if (typeof chrome !== "undefined" && chrome.runtime?.sendMessage) {
        chrome.runtime.sendMessage({
            action: "downloadComplete",
            downloadId: job.id,
            totalMB: (job.totalBytes / (1024 * 1024)).toFixed(2),
            downloadedMB: (job.globalDownloadedBytes / (1024 * 1024)).toFixed(2),
            sha256: job.computedSha256 || null,
            integrityStatus: job.integrityStatus || "structural_only"
        }).catch(() => {});
    }

    setTimeout(() => {
        job.results = [];
        job.chunkQueue = [];
        job.threadProgress = {};
        job.sessionDownloadedBytes = 0;
    }, 2000);
}

// ==================== STREAMING SHA-256 & INTEGRITY VALIDATION ====================
const SHA256_K = new Uint32Array([
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2
]);

class StreamingSha256 {
    constructor() {
        this.state = new Uint32Array([
            0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
            0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19
        ]);
        this.buffer = new Uint8Array(64);
        this.bufferLen = 0;
        this.totalBytes = 0n;
        this.w = new Uint32Array(64);
        this.finalized = false;
    }

    _compress(block, offset) {
        const w = this.w;
        for (let i = 0; i < 16; i++) {
            const j = offset + i * 4;
            w[i] = ((block[j] << 24) | (block[j + 1] << 16) | (block[j + 2] << 8) | block[j + 3]) >>> 0;
        }
        for (let i = 16; i < 64; i++) {
            const s0 = ((w[i - 15] >>> 7) | (w[i - 15] << 25)) ^ ((w[i - 15] >>> 18) | (w[i - 15] << 14)) ^ (w[i - 15] >>> 3);
            const s1 = ((w[i - 2] >>> 17) | (w[i - 2] << 15)) ^ ((w[i - 2] >>> 19) | (w[i - 2] << 13)) ^ (w[i - 2] >>> 10);
            w[i] = (w[i - 16] + s0 + w[i - 7] + s1) >>> 0;
        }

        let [a, b, c, d, e, f, g, h] = this.state;
        for (let i = 0; i < 64; i++) {
            const S1 = ((e >>> 6) | (e << 26)) ^ ((e >>> 11) | (e << 21)) ^ ((e >>> 25) | (e << 7));
            const ch = (e & f) ^ (~e & g);
            const temp1 = (h + S1 + ch + SHA256_K[i] + w[i]) >>> 0;
            const S0 = ((a >>> 2) | (a << 30)) ^ ((a >>> 13) | (a << 19)) ^ ((a >>> 22) | (a << 10));
            const maj = (a & b) ^ (a & c) ^ (b & c);
            const temp2 = (S0 + maj) >>> 0;

            h = g;
            g = f;
            f = e;
            e = (d + temp1) >>> 0;
            d = c;
            c = b;
            b = a;
            a = (temp1 + temp2) >>> 0;
        }

        this.state[0] = (this.state[0] + a) >>> 0;
        this.state[1] = (this.state[1] + b) >>> 0;
        this.state[2] = (this.state[2] + c) >>> 0;
        this.state[3] = (this.state[3] + d) >>> 0;
        this.state[4] = (this.state[4] + e) >>> 0;
        this.state[5] = (this.state[5] + f) >>> 0;
        this.state[6] = (this.state[6] + g) >>> 0;
        this.state[7] = (this.state[7] + h) >>> 0;
    }

    update(input) {
        if (this.finalized) {
            throw new Error("StreamingSha256 already finalized");
        }
        const data = input instanceof Uint8Array ? input : new Uint8Array(input);
        if (data.length === 0) return this;

        this.totalBytes += BigInt(data.length);
        let offset = 0;

        if (this.bufferLen > 0) {
            const needed = 64 - this.bufferLen;
            if (data.length < needed) {
                this.buffer.set(data, this.bufferLen);
                this.bufferLen += data.length;
                return this;
            }
            this.buffer.set(data.subarray(0, needed), this.bufferLen);
            this._compress(this.buffer, 0);
            this.bufferLen = 0;
            offset = needed;
        }

        while (offset + 64 <= data.length) {
            this._compress(data, offset);
            offset += 64;
        }

        if (offset < data.length) {
            const rem = data.subarray(offset);
            this.buffer.set(rem, 0);
            this.bufferLen = rem.length;
        }
        return this;
    }

    digestHex() {
        if (!this.finalized) {
            this.finalized = true;
            const totalBits = this.totalBytes * 8n;
            this.buffer[this.bufferLen++] = 0x80;

            if (this.bufferLen > 56) {
                this.buffer.fill(0, this.bufferLen, 64);
                this._compress(this.buffer, 0);
                this.bufferLen = 0;
            }

            this.buffer.fill(0, this.bufferLen, 56);
            const view = new DataView(this.buffer.buffer, this.buffer.byteOffset, 64);
            const highBits = Number((totalBits >> 32n) & 0xffffffffn);
            const lowBits = Number(totalBits & 0xffffffffn);
            view.setUint32(56, highBits, false);
            view.setUint32(60, lowBits, false);
            this._compress(this.buffer, 0);
        }

        let hex = "";
        for (let i = 0; i < 8; i++) {
            hex += this.state[i].toString(16).padStart(8, "0");
        }
        return hex;
    }
}

async function computeChunksSha256(validChunks, totalBytes) {
    if (totalBytes === 0) {
        return EMPTY_SHA256;
    }
    const hasher = new StreamingSha256();
    for (const chunk of validChunks) {
        const blob = chunk.payload;
        let offset = 0;
        while (offset < blob.size) {
            const sliceEnd = Math.min(offset + HASH_SLICE_BYTES, blob.size);
            const buf = await blob.slice(offset, sliceEnd).arrayBuffer();
            hasher.update(new Uint8Array(buf));
            offset = sliceEnd;
        }
    }
    return hasher.digestHex();
}

async function validateChunksForReconstruction(job, rawRecords) {
    if (!job || !job.id) {
        return { ok: false, reason: "Invalid download job for reconstruction", validChunks: [], missingRanges: [] };
    }
    if (!Number.isSafeInteger(job.totalBytes) || job.totalBytes < 0) {
        return { ok: false, reason: `Invalid total file size (${job.totalBytes})`, validChunks: [], missingRanges: [] };
    }

    const records = Array.isArray(rawRecords) ? rawRecords : [];

    if (job.totalBytes === 0) {
        if (records.length > 0) {
            return {
                ok: false,
                reason: `Integrity error: found ${records.length} unexpected chunk(s) for zero-byte file`,
                validChunks: [],
                missingRanges: []
            };
        }
        return { ok: true, validChunks: [], totalReconstructedBytes: 0, missingRanges: [] };
    }

    if (records.length === 0) {
        const missingRanges = computeMissingChunkRanges(job.totalBytes, job.chunkSize, [], job.chunkQueue);
        return {
            ok: false,
            reason: "Cannot reconstruct file: no chunks found in IndexedDB",
            validChunks: [],
            missingRanges
        };
    }

    const parsed = [];
    for (const rec of records) {
        if (!rec || rec.downloadId !== job.id) {
            return {
                ok: false,
                reason: `Integrity error: chunk ${rec?.chunkId || "unknown"} belongs to job "${rec?.downloadId}" instead of "${job.id}"`,
                validChunks: [],
                missingRanges: []
            };
        }
        if (rec.status && rec.status !== "completed" && rec.status !== "partial") {
            return {
                ok: false,
                reason: `Integrity error: chunk ${rec.chunkId || rec.start} has invalid status "${rec.status}"`,
                validChunks: [],
                missingRanges: []
            };
        }

        const { start, end } = rec;
        if (
            !Number.isSafeInteger(start) ||
            !Number.isSafeInteger(end) ||
            start < 0 ||
            end < start ||
            end >= job.totalBytes
        ) {
            return {
                ok: false,
                reason: `Integrity error: chunk ${rec.chunkId || "unknown"} has out-of-bounds byte range [${start}, ${end}] for ${job.totalBytes}-byte file`,
                validChunks: [],
                missingRanges: []
            };
        }

        const blob = await normalizeChunkPayload(rec.payload);
        if (!blob) {
            return {
                ok: false,
                reason: `Integrity error: chunk ${start}-${end} has missing or invalid Blob payload`,
                validChunks: [],
                missingRanges: []
            };
        }

        const expectedLen = end - start + 1;
        if (blob.size !== expectedLen) {
            return {
                ok: false,
                reason: `Integrity error: chunk ${start}-${end} payload length ${blob.size} does not match expected ${expectedLen}`,
                validChunks: [],
                missingRanges: []
            };
        }
        if (rec.receivedBytes !== undefined && rec.receivedBytes !== expectedLen) {
            return {
                ok: false,
                reason: `Integrity error: chunk ${start}-${end} recorded size ${rec.receivedBytes} does not match expected ${expectedLen}`,
                validChunks: [],
                missingRanges: []
            };
        }

        parsed.push({
            chunkId: rec.chunkId || makeChunkId(job.id, start),
            downloadId: job.id,
            start,
            end,
            receivedBytes: expectedLen,
            payload: blob,
            status: rec.status || "completed",
            retryCount: rec.retryCount || 0,
            updatedAt: rec.updatedAt || 0
        });
    }

    parsed.sort((a, b) => (a.start - b.start) || (a.end - b.end));

    let expectedOffset = 0;
    let prev = null;
    for (const chunk of parsed) {
        if (chunk.start < expectedOffset) {
            if (prev && chunk.start === prev.start && chunk.end === prev.end) {
                return {
                    ok: false,
                    reason: `Integrity error: duplicate chunk detected for range ${chunk.start}-${chunk.end}`,
                    validChunks: parsed,
                    missingRanges: []
                };
            }
            return {
                ok: false,
                reason: `Integrity error: overlapping chunk detected at ${chunk.start}-${chunk.end} (previous ended at ${expectedOffset - 1})`,
                validChunks: parsed,
                missingRanges: []
            };
        }

        if (chunk.start > expectedOffset) {
            const missingRanges = computeMissingChunkRanges(job.totalBytes, job.chunkSize, parsed, job.chunkQueue);
            return {
                ok: false,
                reason: `Integrity error: missing byte range ${expectedOffset}-${chunk.start - 1}`,
                validChunks: parsed,
                missingRanges
            };
        }

        expectedOffset = chunk.end + 1;
        prev = chunk;
    }

    if (expectedOffset !== job.totalBytes) {
        const missingRanges = computeMissingChunkRanges(job.totalBytes, job.chunkSize, parsed, job.chunkQueue);
        return {
            ok: false,
            reason: `Total reconstructed size mismatch: expected ${job.totalBytes} bytes, got ${expectedOffset} bytes`,
            validChunks: parsed,
            missingRanges
        };
    }

    return {
        ok: true,
        validChunks: parsed,
        totalReconstructedBytes: expectedOffset,
        missingRanges: []
    };
}

async function verifyReconstructionIntegrity(job, rawRecords) {
    const structural = await validateChunksForReconstruction(job, rawRecords);
    if (!structural.ok) {
        return {
            ...structural,
            computedSha256: null,
            integrityStatus: "structural_failed"
        };
    }

    const expectedSha256 = normalizeSha256(job.expectedSha256);
    if (expectedSha256 && !isValidSha256Hex(expectedSha256)) {
        return {
            ok: false,
            reason: `Invalid expected SHA-256 format: "${expectedSha256}"`,
            validChunks: structural.validChunks,
            missingRanges: [],
            computedSha256: null,
            integrityStatus: "checksum_invalid"
        };
    }

    let computedSha256 = null;
    if (expectedSha256 || job.totalBytes <= MAX_AUTO_SHA256_BYTES) {
        computedSha256 = await computeChunksSha256(structural.validChunks, job.totalBytes);
    }

    if (expectedSha256) {
        if (computedSha256 !== expectedSha256) {
            return {
                ok: false,
                reason: `SHA-256 checksum mismatch: expected ${expectedSha256}, got ${computedSha256}`,
                validChunks: structural.validChunks,
                missingRanges: [],
                computedSha256,
                integrityStatus: "checksum_mismatch"
            };
        }
        return {
            ok: true,
            validChunks: structural.validChunks,
            totalReconstructedBytes: structural.totalReconstructedBytes,
            missingRanges: [],
            computedSha256,
            integrityStatus: "verified_checksum"
        };
    }

    return {
        ok: true,
        validChunks: structural.validChunks,
        totalReconstructedBytes: structural.totalReconstructedBytes,
        missingRanges: [],
        computedSha256,
        integrityStatus: "structural_only"
    };
}

// ==================== OFFSCREEN MV3 BLOB EXPORT HELPERS ====================
async function hasOffscreenDocument() {
    if (typeof chrome === "undefined" || !chrome.runtime) return false;
    const offscreenUrl = chrome.runtime.getURL ? chrome.runtime.getURL(OFFSCREEN_DOCUMENT_PATH) : OFFSCREEN_DOCUMENT_PATH;
    if (typeof chrome.runtime.getContexts === "function") {
        const contexts = await chrome.runtime.getContexts({
            contextTypes: ["OFFSCREEN_DOCUMENT"],
            documentUrls: [offscreenUrl]
        });
        return Array.isArray(contexts) && contexts.length > 0;
    }
    if (typeof self !== "undefined" && self.clients?.matchAll) {
        const allClients = await self.clients.matchAll({ includeUncontrolled: true });
        return allClients.some(c => c.url === offscreenUrl || c.url?.endsWith(`/${OFFSCREEN_DOCUMENT_PATH}`));
    }
    return false;
}

async function ensureOffscreenDocument() {
    if (typeof chrome === "undefined" || !chrome.offscreen?.createDocument) {
        throw new Error("chrome.offscreen API is unavailable");
    }
    if (offscreenCreatingPromise) {
        return offscreenCreatingPromise;
    }
    if (await hasOffscreenDocument()) {
        return;
    }

    offscreenCreatingPromise = (async () => {
        try {
            if (await hasOffscreenDocument()) return;
            await chrome.offscreen.createDocument({
                url: OFFSCREEN_DOCUMENT_PATH,
                reasons: ["BLOBS"],
                justification: "Reconstruct IndexedDB chunk Blobs into an Object URL for MV3 file export"
            });
        } catch (err) {
            const msg = err?.message || String(err);
            // Ignore race if an offscreen document already exists
            if (!/single offscreen document/i.test(msg)) {
                throw err;
            }
        } finally {
            offscreenCreatingPromise = null;
        }
    })();

    return offscreenCreatingPromise;
}

function sendOffscreenMessage(payload) {
    return new Promise((resolve, reject) => {
        try {
            chrome.runtime.sendMessage(payload, (response) => {
                const lastErr = chrome.runtime.lastError;
                if (lastErr) {
                    reject(new Error(lastErr.message || "Offscreen message failed"));
                    return;
                }
                resolve(response);
            });
        } catch (err) {
            reject(err);
        }
    });
}

async function createExportObjectUrlForJob(job, validChunks) {
    const mimeType = (typeof job.mimeType === "string" && job.mimeType.trim())
        ? job.mimeType.trim()
        : "application/octet-stream";

    if (typeof chrome !== "undefined" && chrome.offscreen?.createDocument && chrome.runtime?.sendMessage) {
        await ensureOffscreenDocument();
        const res = await sendOffscreenMessage({
            target: "offscreen",
            action: "createExportObjectUrl",
            downloadId: job.id,
            mimeType,
            totalBytes: job.totalBytes,
            chunkIds: validChunks.map(c => c.chunkId)
        });
        if (!res || !res.ok || typeof res.objectUrl !== "string" || !res.objectUrl) {
            throw new Error(res?.error || "Offscreen document failed to create export Object URL");
        }
        if (res.size !== undefined && res.size !== job.totalBytes) {
            await revokeExportObjectUrl(res.objectUrl, true).catch(() => {});
            throw new Error(`Offscreen Blob size mismatch (${res.size} vs ${job.totalBytes})`);
        }
        return { objectUrl: res.objectUrl, viaOffscreen: true };
    }

    if (typeof URL !== "undefined" && typeof URL.createObjectURL === "function") {
        const blobs = validChunks.map(c => c.payload);
        const finalBlob = new Blob(blobs, { type: mimeType });
        if (finalBlob.size !== job.totalBytes) {
            throw new Error(`Reconstructed Blob size mismatch (${finalBlob.size} vs ${job.totalBytes})`);
        }
        const objectUrl = URL.createObjectURL(finalBlob);
        if (typeof objectUrl !== "string" || !objectUrl) {
            throw new Error("URL.createObjectURL returned an empty URL");
        }
        return { objectUrl, viaOffscreen: false };
    }

    throw new Error("No MV3-compatible Blob/ObjectURL export mechanism available");
}

async function revokeExportObjectUrl(objectUrl, viaOffscreen = null) {
    if (typeof objectUrl !== "string" || !objectUrl) return;
    if (viaOffscreen !== false && typeof chrome !== "undefined" && chrome.runtime?.sendMessage) {
        try {
            if (await hasOffscreenDocument()) {
                await sendOffscreenMessage({
                    target: "offscreen",
                    action: "revokeExportObjectUrl",
                    objectUrl
                });
            }
        } catch (_) {}
    }
    if (viaOffscreen !== true && typeof URL !== "undefined" && typeof URL.revokeObjectURL === "function") {
        try {
            URL.revokeObjectURL(objectUrl);
        } catch (_) {}
    }
}

function prunePendingExportEvents() {
    const cutoff = Date.now() - 60000;
    for (const [id, ev] of pendingExportStateEvents.entries()) {
        if (!ev || ev.timestamp < cutoff) {
            pendingExportStateEvents.delete(id);
        }
    }
    while (pendingExportStateEvents.size > 100) {
        const oldestKey = pendingExportStateEvents.keys().next().value;
        pendingExportStateEvents.delete(oldestKey);
    }
}

async function processExportDownloadTerminalState(exportDownloadId, state, errorReason = null) {
    const jobId = exportDownloadMap.get(exportDownloadId);
    if (!jobId) return false;

    exportDownloadMap.delete(exportDownloadId);
    const job = downloadJobs.get(jobId);

    if (state === "complete") {
        if (job) {
            await finalizeJobExportSuccess(job);
        } else {
            await deleteJobFromDB(jobId).catch(() => {});
        }
        return true;
    }

    if (state === "interrupted") {
        if (job) {
            if (job.exportObjectUrl) {
                await revokeExportObjectUrl(job.exportObjectUrl, job.exportViaOffscreen).catch(() => {});
                job.exportObjectUrl = null;
            }
            job.exportDownloadId = null;
            await failJob(job, `Export interrupted: ${errorReason || "user cancelled"}`);
        }
        return true;
    }

    return false;
}

async function handleDownloadChanged(delta) {
    if (!delta || delta.id === undefined || delta.id === null) return;
    const state = delta.state?.current;
    if (state !== "complete" && state !== "interrupted") return;

    if (recoveryPromise) {
        await recoveryPromise.catch(() => {});
    }

    if (!exportDownloadMap.has(delta.id)) {
        let matchedJob = Array.from(downloadJobs.values()).find(j => j.exportDownloadId === delta.id) || null;
        if (!matchedJob) {
            try {
                const persistedJobs = await getAllJobsFromDB();
                const rec = persistedJobs.find(j => j.exportDownloadId === delta.id && j.status === "exporting");
                if (rec) {
                    await restoreCheckpoint().catch(() => {});
                    matchedJob = downloadJobs.get(rec.id) || null;
                }
            } catch (_) {}
        }

        if (!exportDownloadMap.has(delta.id) && matchedJob) {
            exportDownloadMap.set(delta.id, matchedJob.id);
        }

        if (!exportDownloadMap.has(delta.id)) {
            prunePendingExportEvents();
            pendingExportStateEvents.set(delta.id, {
                state,
                error: delta.error?.current || null,
                timestamp: Date.now()
            });
            return;
        }
    }

    await processExportDownloadTerminalState(delta.id, state, delta.error?.current || null);
}

async function mergeChunks(job) {
    if (!job || !job.id) return;
    if (exportLocks.has(job.id)) {
        return exportLocks.get(job.id);
    }
    if (
        job.status === "stopped" ||
        job.status === "stopping" ||
        job.status === "completed" ||
        job.downloadCompleted ||
        job.status === "exporting" ||
        job.status !== "downloading"
    ) {
        return;
    }

    const exportTask = (async () => {
        job.status = "exporting";
        job.isDownloading = false;
        job.isPaused = false;
        broadcastJobState(job);

        try {
            await saveJobToDB(job);
        } catch (storageErr) {
            const info = classifyStorageError(storageErr, "Failed to persist exporting state");
            await failJob(job, info.message);
            return;
        }

        let rawRecords;
        try {
            rawRecords = await getJobChunksFromDB(job.id);
        } catch (storageErr) {
            const info = classifyStorageError(storageErr, "Failed to read persisted chunks for merge");
            await failJob(job, info.message);
            return;
        }

        let integrity;
        try {
            integrity = await verifyReconstructionIntegrity(job, rawRecords);
        } catch (hashErr) {
            await failJob(job, `Integrity verification failed: ${hashErr.message}`);
            return;
        }

        if (!integrity.ok) {
            if (Array.isArray(integrity.validChunks) && integrity.validChunks.length > 0 && Array.isArray(integrity.missingRanges) && integrity.missingRanges.length > 0) {
                job.results = integrity.validChunks.map(c => ({
                    start: c.start,
                    end: c.end,
                    chunkId: c.chunkId,
                    size: c.receivedBytes
                }));
                job.completedBytes = integrity.validChunks.reduce((s, c) => s + c.receivedBytes, 0);
                job.chunkQueue = integrity.missingRanges;
                recomputeJobDownloadedBytes(job);
            }
            // Retain IndexedDB data when integrity validation fails
            await failJob(job, integrity.reason);
            return;
        }

        job.computedSha256 = integrity.computedSha256;
        job.integrityStatus = integrity.integrityStatus;

        if (integrity.integrityStatus === "verified_checksum") {
            console.log(`[Integrity][${job.id}] SHA-256 verified against expected checksum (${integrity.computedSha256})`);
        } else {
            console.log(
                `[Integrity][${job.id}] Structural validation passed (${integrity.totalReconstructedBytes} bytes; ` +
                `${integrity.computedSha256 ? `SHA-256: ${integrity.computedSha256}; ` : ""}no trusted original checksum available)`
            );
        }

        let exportUrlInfo;
        try {
            exportUrlInfo = await createExportObjectUrlForJob(job, integrity.validChunks);
        } catch (exportPrepErr) {
            await failJob(job, `Blob/ObjectURL creation failed: ${exportPrepErr.message}`);
            return;
        }

        job.exportObjectUrl = exportUrlInfo.objectUrl;
        job.exportViaOffscreen = exportUrlInfo.viaOffscreen;
        await saveJobToDB(job).catch(() => {});

        const exportFilename = job.filename ? sanitizeFilename(job.filename) : "downloaded_file";

        await new Promise((resolve) => {
            if (typeof chrome === "undefined" || !chrome.downloads?.download) {
                revokeExportObjectUrl(job.exportObjectUrl, job.exportViaOffscreen).catch(() => {});
                job.exportObjectUrl = null;
                failJob(job, "chrome.downloads.download API is unavailable").then(resolve);
                return;
            }

            try {
                chrome.downloads.download({
                    url: exportUrlInfo.objectUrl,
                    filename: exportFilename,
                    saveAs: true
                }, async (exportDownloadId) => {
                    const lastErr = chrome.runtime?.lastError;
                    if (lastErr || exportDownloadId === undefined || exportDownloadId === null) {
                        const errMsg = lastErr?.message || "File export cancelled or failed";
                        await revokeExportObjectUrl(job.exportObjectUrl, job.exportViaOffscreen).catch(() => {});
                        job.exportObjectUrl = null;
                        job.exportDownloadId = null;
                        await failJob(job, errMsg);
                        resolve();
                        return;
                    }

                    job.exportDownloadId = exportDownloadId;
                    exportDownloadMap.set(exportDownloadId, job.id);
                    await saveJobToDB(job).catch(() => {});

                    // Handle rare race where onChanged already fired before download() callback returned
                    if (pendingExportStateEvents.has(exportDownloadId)) {
                        const earlyEvent = pendingExportStateEvents.get(exportDownloadId);
                        pendingExportStateEvents.delete(exportDownloadId);
                        await processExportDownloadTerminalState(exportDownloadId, earlyEvent.state, earlyEvent.error);
                    }
                    resolve();
                });
            } catch (dlErr) {
                revokeExportObjectUrl(job.exportObjectUrl, job.exportViaOffscreen).catch(() => {});
                job.exportObjectUrl = null;
                job.exportDownloadId = null;
                failJob(job, `chrome.downloads.download failed: ${dlErr.message}`).then(resolve);
            }
        });
    })();

    exportLocks.set(job.id, exportTask);
    job.exportPromise = exportTask;
    try {
        await exportTask;
    } finally {
        if (exportLocks.get(job.id) === exportTask) {
            exportLocks.delete(job.id);
        }
        if (job.exportPromise === exportTask) {
            job.exportPromise = null;
        }
    }
}

async function retryExport(jobId) {
    if (typeof jobId !== "string" || !jobId.trim()) {
        return null;
    }
    const normalizedId = jobId.trim();
    if (retryLocks.has(normalizedId)) {
        return retryLocks.get(normalizedId);
    }

    const job = downloadJobs.get(normalizedId);
    if (!job) return null;
    if (job.status === "completed" || job.downloadCompleted || job.status === "exporting") {
        return job;
    }
    if (job.status !== "error" || job.dataCleared) {
        return job;
    }

    if (Array.isArray(job.chunkQueue) && job.chunkQueue.length > 0) {
        return job;
    }

    const retryTask = (async () => {
        job.status = "downloading";
        job.errorMessage = null;
        job.isDownloading = false;
        job.isPaused = false;
        await mergeChunks(job);
        return job;
    })();

    retryLocks.set(normalizedId, retryTask);
    try {
        return await retryTask;
    } finally {
        if (retryLocks.get(normalizedId) === retryTask) {
            retryLocks.delete(normalizedId);
        }
    }
}

async function handleRetryExportMessage(message) {
    const rawId = message?.downloadId !== undefined ? message.downloadId : message?.jobId;
    if (typeof rawId !== "string" || !rawId.trim()) {
        return { ok: false, error: "Invalid or missing download job ID" };
    }
    const jobId = rawId.trim();

    await waitForStartupRecovery();

    const job = downloadJobs.get(jobId);
    if (!job) {
        return { ok: false, downloadId: jobId, error: `Download job "${jobId}" not found` };
    }

    if (retryLocks.has(jobId) || exportLocks.has(jobId) || job.status === "exporting") {
        return {
            ok: false,
            downloadId: jobId,
            status: job.status,
            error: "Export retry is already in progress for this download"
        };
    }

    if (job.downloadCompleted || job.status === "completed") {
        return {
            ok: false,
            downloadId: jobId,
            status: job.status,
            error: "Download is already completed"
        };
    }

    if (job.status !== "error") {
        return {
            ok: false,
            downloadId: jobId,
            status: job.status,
            error: `Download job "${jobId}" is not in a retryable error state (status: ${job.status})`
        };
    }

    if (job.dataCleared) {
        return {
            ok: false,
            downloadId: jobId,
            status: job.status,
            error: `Cannot retry export for "${jobId}": downloaded chunk data was cleared after a fatal validation failure`
        };
    }

    if (Array.isArray(job.chunkQueue) && job.chunkQueue.length > 0) {
        return {
            ok: false,
            downloadId: jobId,
            status: job.status,
            error: `Cannot retry export for "${jobId}": ${job.chunkQueue.length} chunk(s) incomplete`
        };
    }

    try {
        await retryExport(jobId);
        if (job.status === "exporting" || job.status === "completed") {
            return { ok: true, downloadId: job.id, status: job.status };
        }
        return {
            ok: false,
            downloadId: job.id,
            status: job.status,
            error: job.errorMessage || "Export retry failed"
        };
    } catch (err) {
        return {
            ok: false,
            downloadId: jobId,
            status: job.status,
            error: err?.message || "Export retry failed"
        };
    }
}

if (typeof chrome !== "undefined" && chrome.downloads?.onChanged?.addListener) {
    chrome.downloads.onChanged.addListener(handleDownloadChanged);
}

function openCenteredPopup() {
    if (typeof chrome === "undefined" || !chrome.windows?.getLastFocused) return;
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
if (typeof chrome !== "undefined" && chrome.downloads?.onCreated?.addListener) {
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
}

async function handleControlMessage(action, message) {
    const rawId = message?.downloadId !== undefined ? message.downloadId : message?.jobId;
    if (typeof rawId !== "string" || !rawId.trim()) {
        return { ok: false, error: "Invalid or missing download ID" };
    }
    const jobId = rawId.trim();

    await waitForStartupRecovery();

    const job = downloadJobs.get(jobId);
    if (!job) {
        return { ok: false, downloadId: jobId, error: `Download job "${jobId}" not found` };
    }

    if (action === "pause") {
        if (job.pausePromise || job.status === "pausing") {
            return { ok: false, downloadId: jobId, status: job.status, error: "Pause is already in progress" };
        }
        if (job.status !== "downloading") {
            return { ok: false, downloadId: jobId, status: job.status, error: `Cannot pause download in "${job.status}" state` };
        }
        await pauseJob(jobId);
        return {
            ok: job.status === "paused",
            downloadId: jobId,
            status: job.status,
            job: serializeJobSnapshot(job),
            error: job.status === "error" ? job.errorMessage : undefined
        };
    }

    if (action === "resume") {
        if (job.resumePromise) {
            return { ok: false, downloadId: jobId, status: job.status, error: "Resume is already in progress" };
        }
        if (job.status !== "paused") {
            return { ok: false, downloadId: jobId, status: job.status, error: `Cannot resume download in "${job.status}" state` };
        }
        await resumeJob(jobId);
        if (job.status === "error") {
            return { ok: false, downloadId: jobId, status: job.status, error: job.errorMessage || "Resume failed", job: serializeJobSnapshot(job) };
        }
        return { ok: true, downloadId: jobId, status: job.status, job: serializeJobSnapshot(job) };
    }

    if (action === "stop") {
        if (job.stopPromise || job.status === "stopping") {
            return { ok: false, downloadId: jobId, status: job.status, error: "Stop is already in progress" };
        }
        if (job.status === "stopped") {
            return { ok: false, downloadId: jobId, status: job.status, error: "Download is already stopped" };
        }
        await stopJob(jobId);
        return { ok: true, downloadId: jobId, status: job.status, job: serializeJobSnapshot(job) };
    }

    return { ok: false, downloadId: jobId, error: `Unsupported action: ${action}` };
}

async function handleGetAllDownloadsMessage() {
    await waitForStartupRecovery();
    const downloads = Array.from(downloadJobs.values())
        .map(serializeJobSnapshot)
        .filter(Boolean)
        .sort((a, b) => (b.updatedAt || 0) - (a.updatedAt || 0));
    return {
        ok: true,
        downloads,
        schedulingMode: defaultSchedulingMode,
        swarm: getSwarmAvailability()
    };
}

if (typeof chrome !== "undefined" && chrome.runtime?.onMessage?.addListener) {
chrome.runtime.onMessage.addListener((message, sender, sendResponse) => {
    if (!message || typeof message !== "object" || message.target === "offscreen") {
        return false;
    }

    if (message.action === "getAllDownloads") {
        handleGetAllDownloadsMessage()
            .then((res) => sendResponse(res))
            .catch((err) => sendResponse({ ok: false, downloads: [], schedulingMode: defaultSchedulingMode, swarm: getSwarmAvailability(), error: err?.message || "Failed to load downloads" }));
        return true;
    }

    if (message.action === "setSchedulingMode") {
        const requested = message.mode;
        if (requested !== SCHEDULING_MODE_FIXED && requested !== SCHEDULING_MODE_SAFA) {
            sendResponse({ ok: false, error: `Invalid scheduling mode: ${requested}` });
            return false;
        }
        const mode = setDefaultSchedulingMode(requested);
        sendResponse({ ok: true, schedulingMode: mode });
        return false;
    }

    if (message.action === "retryExport") {
        handleRetryExportMessage(message)
            .then((res) => {
                if (res && res.downloadId && downloadJobs.has(res.downloadId)) {
                    res.job = serializeJobSnapshot(downloadJobs.get(res.downloadId));
                }
                sendResponse(res);
            })
            .catch((err) => sendResponse({ ok: false, error: err?.message || "Retry request failed" }));
        return true;
    }

    if (message.action === "pause" || message.action === "resume" || message.action === "stop") {
        handleControlMessage(message.action, message)
            .then((res) => sendResponse(res))
            .catch((err) => sendResponse({ ok: false, error: err?.message || `Failed to ${message.action} download` }));
        return true;
    }

    if (message.action === "getStatus") {
        waitForStartupRecovery().then(() => {
            const job = getTargetJob(message);
            sendResponse({
                downloadId: job ? job.id : null,
                filename: job ? job.filename : null,
                status: job ? job.status : "idle",
                isDownloading: job ? job.isDownloading : false,
                isPaused: job ? job.isPaused : false,
                downloadCompleted: job ? job.downloadCompleted : false,
                threads: job ? job.activeThreads : 4,
                error: job ? job.errorMessage : null,
                job: job ? serializeJobSnapshot(job) : null
            });

            if (job && job.isDownloading && !job.isPaused && chrome.runtime?.sendMessage) {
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
        }).catch(() => {
            sendResponse({ downloadId: null, status: "idle", isDownloading: false, isPaused: false, downloadCompleted: false });
        });
        return true;
    }

    // ==================== SWARM: Get swarm availability ====================
    if (message.action === "getSwarmStats") {
        sendResponse(getSwarmAvailability());
        return true;
    }

    sendResponse({ ok: false, error: `Unknown action: ${message.action}` });
    return false;
});
}

async function waitForStartupRecovery() {
    if (recoveryPromise) {
        await recoveryPromise.catch(() => {});
    }
}

export {
    downloadJobs,
    exportDownloadMap,
    exportLocks,
    retryLocks,
    pendingExportStateEvents,
    StreamingSha256,
    computeChunksSha256,
    validateChunksForReconstruction,
    verifyReconstructionIntegrity,
    createExportObjectUrlForJob,
    revokeExportObjectUrl,
    ensureOffscreenDocument,
    hasOffscreenDocument,
    mergeChunks,
    retryExport,
    handleRetryExportMessage,
    handleControlMessage,
    handleGetAllDownloadsMessage,
    serializeJobSnapshot,
    serializeSafaSnapshot,
    getSwarmAvailability,
    SCHEDULING_MODE_FIXED,
    SCHEDULING_MODE_SAFA,
    SAFA_DEFAULT_ALPHA,
    setDefaultSchedulingMode,
    getDefaultSchedulingMode,
    createSafaState,
    ensureSafaWorkerMetric,
    updateWorkerThroughput,
    computeSafaTargetCounts,
    collectRemainingChunks,
    releaseWorkerAssignedChunks,
    rebalanceSafaAssignments,
    acquireNextChunkForWorker,
    finalizeJobExportSuccess,
    handleDownloadChanged,
    processExportDownloadTerminalState,
    createDownloadJob,
    initDownload,
    pauseJob,
    resumeJob,
    stopJob,
    failJob,
    probeDownloadSupport,
    validateFragmentResponse,
    extractFilename,
    sanitizeFilename,
    createChunks,
    computeMissingChunkRanges,
    validateAndNormalizeJobChunks,
    saveJobToDB,
    saveChunkAndJobToDB,
    getJobChunksFromDB,
    getAllJobsFromDB,
    deleteJobFromDB,
    deleteChunkRecordsByIds,
    clearJobChunksFromDB,
    restoreCheckpoint,
    attemptRestoreCheckpoint,
    waitForStartupRecovery,
    openFragmentDB,
    resetDatabaseConnection,
    makeChunkId
};