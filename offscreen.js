const IDB_NAME = "FragmentFlowDB";
const IDB_VERSION = 1;
const STORE_CHUNKS = "downloadChunks";

const activeExportUrls = new Map();
let dbInstance = null;
let dbOpenPromise = null;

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
        return Promise.reject(new Error("IndexedDB is unavailable in offscreen document"));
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

            if (!db.objectStoreNames.contains("downloadJobs")) {
                const jobStore = db.createObjectStore("downloadJobs", { keyPath: "id" });
                jobStore.createIndex("by_status", "status", { unique: false });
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
            db.onversionchange = () => resetDatabaseConnection();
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
            reject(event.target.error || new Error("Failed to open IndexedDB in offscreen document"));
        };
        request.onblocked = () => {
            dbOpenPromise = null;
            reject(new Error("IndexedDB open blocked in offscreen document"));
        };
    });

    if (!settledSynchronously) {
        dbOpenPromise = promise;
    }
    return promise;
}

function normalizeBlobPayload(payload) {
    if (payload instanceof Blob) return payload;
    if (payload instanceof ArrayBuffer || ArrayBuffer.isView(payload)) {
        return new Blob([payload]);
    }
    return null;
}

async function loadOrderedChunkBlobs(downloadId, chunkIds, totalBytes) {
    if (totalBytes === 0) {
        if (chunkIds.length > 0) {
            throw new Error("Unexpected chunks provided for zero-byte file");
        }
        return [];
    }

    if (!Array.isArray(chunkIds) || chunkIds.length === 0) {
        throw new Error("No chunk IDs provided for non-empty file reconstruction");
    }

    const db = await openFragmentDB();
    return await new Promise((resolve, reject) => {
        const tx = db.transaction([STORE_CHUNKS], "readonly");
        const chunkStore = tx.objectStore(STORE_CHUNKS);
        const records = new Array(chunkIds.length);
        let pending = chunkIds.length;
        let settled = false;

        function fail(err) {
            if (settled) return;
            settled = true;
            try { tx.abort(); } catch (_) {}
            reject(err);
        }

        tx.onabort = () => {
            if (!settled) {
                settled = true;
                reject(tx.error || new Error("IndexedDB read transaction aborted"));
            }
        };
        tx.onerror = () => {
            if (!settled) {
                settled = true;
                reject(tx.error || new Error("IndexedDB read transaction failed"));
            }
        };

        chunkIds.forEach((chunkId, idx) => {
            const req = chunkStore.get(chunkId);
            req.onsuccess = () => {
                if (settled) return;
                records[idx] = req.result || null;
                pending -= 1;
                if (pending === 0) {
                    try {
                        const blobs = [];
                        let expectedOffset = 0;

                        for (let i = 0; i < records.length; i++) {
                            const rec = records[i];
                            if (!rec) {
                                throw new Error(`Missing chunk record ${chunkIds[i]} during offscreen assembly`);
                            }
                            if (rec.downloadId !== downloadId) {
                                throw new Error(`Chunk ${chunkIds[i]} belongs to wrong job (${rec.downloadId})`);
                            }
                            if (
                                !Number.isSafeInteger(rec.start) ||
                                !Number.isSafeInteger(rec.end) ||
                                rec.start !== expectedOffset ||
                                rec.end < rec.start ||
                                rec.end >= totalBytes
                            ) {
                                throw new Error(`Chunk ${chunkIds[i]} has invalid or out-of-order byte range ${rec.start}-${rec.end}`);
                            }

                            const blob = normalizeBlobPayload(rec.payload);
                            const expectedLen = rec.end - rec.start + 1;
                            if (!blob || blob.size !== expectedLen) {
                                throw new Error(`Chunk ${chunkIds[i]} payload length mismatch (${blob ? blob.size : "null"} vs ${expectedLen})`);
                            }

                            blobs.push(blob);
                            expectedOffset = rec.end + 1;
                        }

                        if (expectedOffset !== totalBytes) {
                            throw new Error(`Reconstructed size mismatch (${expectedOffset} vs ${totalBytes})`);
                        }

                        settled = true;
                        resolve(blobs);
                    } catch (validationErr) {
                        fail(validationErr);
                    }
                }
            };
            req.onerror = () => fail(req.error || new Error(`Failed reading chunk ${chunkId}`));
        });
    });
}

async function handleCreateExportObjectUrl(message) {
    const { downloadId, mimeType, totalBytes, chunkIds } = message;
    if (!downloadId || typeof downloadId !== "string") {
        throw new Error("Invalid downloadId for offscreen export");
    }
    if (!Number.isSafeInteger(totalBytes) || totalBytes < 0) {
        throw new Error(`Invalid totalBytes (${totalBytes}) for offscreen export`);
    }
    if (!Array.isArray(chunkIds)) {
        throw new Error("chunkIds must be an array");
    }

    const blobs = await loadOrderedChunkBlobs(downloadId, chunkIds, totalBytes);
    const finalBlob = new Blob(blobs, { type: mimeType || "application/octet-stream" });

    if (finalBlob.size !== totalBytes) {
        throw new Error(`Final Blob size mismatch (${finalBlob.size} vs ${totalBytes})`);
    }

    const objectUrl = URL.createObjectURL(finalBlob);
    if (typeof objectUrl !== "string" || !objectUrl) {
        throw new Error("URL.createObjectURL returned an invalid URL");
    }

    activeExportUrls.set(objectUrl, {
        downloadId,
        createdAt: Date.now()
    });

    return { ok: true, objectUrl, size: finalBlob.size };
}

function revokeTrackedObjectUrl(objectUrl) {
    if (typeof objectUrl !== "string" || !objectUrl) return;
    try {
        URL.revokeObjectURL(objectUrl);
    } finally {
        activeExportUrls.delete(objectUrl);
    }
}

function revokeAllForDownload(downloadId) {
    for (const [url, meta] of activeExportUrls.entries()) {
        if (meta.downloadId === downloadId) {
            revokeTrackedObjectUrl(url);
        }
    }
}

if (typeof chrome !== "undefined" && chrome.runtime?.onMessage?.addListener) {
    chrome.runtime.onMessage.addListener((message, sender, sendResponse) => {
        if (!message || message.target !== "offscreen") {
            return false;
        }

        if (message.action === "ping") {
            sendResponse({ ok: true });
            return false;
        }

        if (message.action === "createExportObjectUrl") {
            handleCreateExportObjectUrl(message)
                .then((res) => sendResponse(res))
                .catch((err) => sendResponse({ ok: false, error: err?.message || String(err) }));
            return true;
        }

        if (message.action === "revokeExportObjectUrl") {
            revokeTrackedObjectUrl(message.objectUrl);
            sendResponse({ ok: true });
            return false;
        }

        if (message.action === "revokeAllForJob") {
            revokeAllForDownload(message.downloadId);
            sendResponse({ ok: true });
            return false;
        }

        sendResponse({ ok: false, error: `Unknown offscreen action: ${message.action}` });
        return false;
    });
}
