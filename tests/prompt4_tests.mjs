// Real Chromium test suite for Fragment Flow Prompt 4 + Prompt 1-3 regressions.
// Uses real IndexedDB, Blob, URL.createObjectURL, WebCrypto, and fetch,
// while mocking Chrome Extension APIs (chrome.downloads, chrome.offscreen, chrome.runtime, chrome.windows).

const results = [];
let swInstanceCounter = 0;
let lastLoadedMod = null;

window.addEventListener("error", (ev) => {
    fetch("/__test_results", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
            total: results.length + 1,
            passed: results.filter(r => r.passed).length,
            failed: results.filter(r => !r.passed).length + 1,
            results: [...results, { name: "Uncaught window error", passed: false, error: ev.message || String(ev.error) }]
        })
    }).catch(() => {});
});

window.addEventListener("unhandledrejection", (ev) => {
    fetch("/__test_results", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
            total: results.length + 1,
            passed: results.filter(r => r.passed).length,
            failed: results.filter(r => !r.passed).length + 1,
            results: [...results, { name: "Unhandled promise rejection", passed: false, error: ev.reason?.stack || String(ev.reason) }]
        })
    }).catch(() => {});
});

function assert(condition, message) {
    if (!condition) {
        throw new Error(message || "Assertion failed");
    }
}

function assertEqual(actual, expected, message) {
    if (actual !== expected) {
        throw new Error(`${message || "Mismatch"}: expected ${JSON.stringify(expected)}, got ${JSON.stringify(actual)}`);
    }
}

function assertBytesEqual(a, b, message) {
    assertEqual(a.length, b.length, `${message || "Byte length"} mismatch`);
    for (let i = 0; i < a.length; i++) {
        if (a[i] !== b[i]) {
            throw new Error(`${message || "Byte"} mismatch at offset ${i}: expected ${b[i]}, got ${a[i]}`);
        }
    }
}

async function clearIndexedDB() {
    if (lastLoadedMod && typeof lastLoadedMod.resetDatabaseConnection === "function") {
        lastLoadedMod.resetDatabaseConnection();
    }
    await new Promise((resolve, reject) => {
        const req = indexedDB.deleteDatabase("FragmentFlowDB");
        req.onsuccess = () => resolve();
        req.onerror = () => reject(req.error || new Error("Failed to delete FragmentFlowDB"));
        req.onblocked = () => resolve();
    });
}

function makePatternBytes(length, seed = 17) {
    const arr = new Uint8Array(length);
    for (let i = 0; i < length; i++) {
        arr[i] = (i * 31 + seed) & 0xff;
    }
    return arr;
}

async function subtleSha256Hex(uint8) {
    const digest = await crypto.subtle.digest("SHA-256", uint8);
    return Array.from(new Uint8Array(digest)).map(b => b.toString(16).padStart(2, "0")).join("");
}

function createMockChromeEnv(options = {}) {
    const downloadsList = new Map();
    const onChangedListeners = [];
    const onCreatedListeners = [];
    const onMessageListeners = [];
    const offscreenMessageListeners = [];
    const downloadCalls = [];
    const revokedUrls = [];
    let nextDownloadId = options.startDownloadId || 1000;
    let offscreenExists = false;

    const origRevoke = URL.revokeObjectURL.bind(URL);
    const wrappedRevoke = (url) => {
        revokedUrls.push(url);
        return origRevoke(url);
    };

    const chromeMock = {
        runtime: {
            id: "mock-extension-id",
            lastError: null,
            getURL: (path) => new URL(`../${path}`, import.meta.url).href,
            getContexts: async ({ contextTypes }) => {
                if (contextTypes?.includes("OFFSCREEN_DOCUMENT") && offscreenExists) {
                    return [{ contextType: "OFFSCREEN_DOCUMENT", documentUrl: chromeMock.runtime.getURL("offscreen.html") }];
                }
                return [];
            },
            sendMessage: (msg, cb) => {
                if (msg && msg.target === "offscreen") {
                    if (options.failOffscreenSend) {
                        chromeMock.runtime.lastError = { message: options.failOffscreenSend };
                        if (cb) cb(undefined);
                        chromeMock.runtime.lastError = null;
                        return;
                    }
                    // Route to real offscreen.js listener loaded in an isolated helper
                    let responded = false;
                    let handled = false;
                    for (const listener of offscreenMessageListeners) {
                        const asyncKeep = listener(msg, {}, (res) => {
                            responded = true;
                            if (msg.action === "revokeExportObjectUrl" && msg.objectUrl) {
                                revokedUrls.push(msg.objectUrl);
                            }
                            chromeMock.runtime.lastError = null;
                            if (cb) cb(res);
                        });
                        if (asyncKeep || responded) {
                            handled = true;
                            break;
                        }
                    }
                    if (!handled && cb) {
                        chromeMock.runtime.lastError = { message: "Could not establish connection. Receiving end does not exist." };
                        cb(undefined);
                        chromeMock.runtime.lastError = null;
                    }
                    return;
                }
                for (const listener of onMessageListeners) {
                    listener(msg, {}, cb || (() => {}));
                }
                return Promise.resolve();
            },
            onMessage: {
                addListener: (fn) => onMessageListeners.push(fn)
            }
        },
        offscreen: options.disableOffscreen ? undefined : {
            createDocument: async (spec) => {
                if (options.failOffscreenCreate) {
                    throw new Error(options.failOffscreenCreate);
                }
                if (offscreenExists) {
                    throw new Error("Only a single offscreen document may be created.");
                }
                if (!options.skipRealOffscreenFrame) {
                    await mountRealOffscreenFrame(chromeMock, offscreenMessageListeners);
                }
                offscreenExists = true;
            }
        },
        storage: {
            local: {
                remove: async () => {}
            }
        },
        windows: {
            getLastFocused: (cb) => cb({ left: 0, top: 0, width: 1280, height: 800 }),
            create: (_opts, cb) => cb && cb({ id: 1 }),
            get: (_id, cb) => cb && cb({ id: 1 }),
            update: () => {}
        },
        downloads: {
            download: (opts, cb) => {
                downloadCalls.push(opts);
                if (options.throwOnDownload) {
                    throw new Error(options.throwOnDownload);
                }
                if (options.downloadError) {
                    chromeMock.runtime.lastError = { message: options.downloadError };
                    cb(undefined);
                    chromeMock.runtime.lastError = null;
                    return;
                }
                const id = nextDownloadId++;
                downloadsList.set(id, {
                    id,
                    url: opts.url,
                    filename: opts.filename,
                    state: options.initialDownloadState || "in_progress",
                    error: null
                });
                if (options.fireOnChangedBeforeCallback) {
                    for (const l of onChangedListeners) {
                        l({ id, state: { current: options.fireOnChangedBeforeCallback } });
                    }
                }
                cb(id);
            },
            search: async ({ id }) => {
                if (options.initialSearchItems && options.initialSearchItems.has(id)) {
                    return [options.initialSearchItems.get(id)];
                }
                return downloadsList.has(id) ? [downloadsList.get(id)] : [];
            },
            cancel: async (id) => {
                const item = downloadsList.get(id);
                if (item) item.state = "interrupted";
            },
            onChanged: {
                addListener: (fn) => onChangedListeners.push(fn)
            },
            onCreated: {
                addListener: (fn) => onCreatedListeners.push(fn)
            }
        }
    };

    return {
        chromeMock,
        downloadCalls,
        downloadsList,
        revokedUrls,
        wrappedRevoke,
        setOffscreenExists: (v) => { offscreenExists = v; },
        emitDownloadChanged: async (delta) => {
            const item = downloadsList.get(delta.id);
            if (item && delta.state?.current) {
                item.state = delta.state.current;
            }
            if (item && delta.error?.current) {
                item.error = delta.error.current;
            }
            for (const fn of onChangedListeners) {
                await fn(delta);
            }
        },
        emitDownloadCreated: async (item) => {
            downloadsList.set(item.id, item);
            for (const fn of onCreatedListeners) {
                await fn(item);
            }
        },
        triggerRuntimeMessage: (msg) => new Promise((resolve) => {
            for (const fn of onMessageListeners) {
                fn(msg, {}, resolve);
            }
        })
    };
}

let activeOffscreenIframe = null;
async function mountRealOffscreenFrame(chromeMock, offscreenMessageListeners) {
    if (activeOffscreenIframe) {
        activeOffscreenIframe.remove();
        activeOffscreenIframe = null;
    }
    const iframe = document.createElement("iframe");
    iframe.style.display = "none";
    document.body.appendChild(iframe);
    activeOffscreenIframe = iframe;

    // Provide chrome.runtime.onMessage inside iframe before loading offscreen.js
    iframe.contentWindow.chrome = {
        runtime: {
            onMessage: {
                addListener: (fn) => offscreenMessageListeners.push(fn)
            }
        }
    };

    const scriptUrl = new URL("../offscreen.js", import.meta.url).href;
    await new Promise((resolve, reject) => {
        const s = iframe.contentDocument.createElement("script");
        s.src = `${scriptUrl}?v=${++swInstanceCounter}`;
        s.onload = () => resolve();
        s.onerror = () => reject(new Error("Failed to load offscreen.js in iframe"));
        iframe.contentDocument.head.appendChild(s);
    });
}

async function bootFreshServiceWorker(env) {
    swInstanceCounter += 1;
    globalThis.chrome = env.chromeMock;
    const mod = await import(`../background.js?sw=${swInstanceCounter}`);
    lastLoadedMod = mod;
    await mod.waitForStartupRecovery();
    return mod;
}

async function persistJobAndChunks(mod, job, chunkSpecs) {
    await mod.saveJobToDB(job);
    for (const spec of chunkSpecs) {
        const blob = spec.payload instanceof Blob ? spec.payload : new Blob([spec.payload]);
        const rec = {
            chunkId: spec.chunkId ?? mod.makeChunkId(job.id, spec.start),
            downloadId: spec.downloadId ?? job.id,
            start: spec.start,
            end: spec.end,
            receivedBytes: spec.receivedBytes ?? blob.size,
            payload: spec.rawPayload !== undefined ? spec.rawPayload : blob,
            status: spec.status ?? "completed",
            retryCount: 0,
            updatedAt: Date.now()
        };
        const db = await mod.openFragmentDB();
        await new Promise((resolve, reject) => {
            const tx = db.transaction(["downloadChunks"], "readwrite");
            tx.objectStore("downloadChunks").put(rec);
            tx.oncomplete = () => resolve();
            tx.onerror = () => reject(tx.error);
            tx.onabort = () => reject(tx.error);
        });
    }
}

async function runTest(name, fn) {
    await fetch("/__test_log", { method: "POST", body: `START: ${name}` }).catch(() => {});
    if (activeOffscreenIframe) {
        try { activeOffscreenIframe.contentWindow.resetDatabaseConnection?.(); } catch (_) {}
        activeOffscreenIframe.remove();
        activeOffscreenIframe = null;
    }
    await clearIndexedDB();
    try {
        await fn();
        results.push({ name, passed: true });
        await fetch("/__test_log", { method: "POST", body: `PASS: ${name}` }).catch(() => {});
    } catch (err) {
        console.error(`FAIL [${name}]:`, err);
        results.push({ name, passed: false, error: err?.stack || err?.message || String(err) });
        await fetch("/__test_log", { method: "POST", body: `FAIL: ${name} -> ${err?.message}` }).catch(() => {});
    }
}

// ==================== TEST CASES ====================

// 1. Single- and multi-chunk reconstruction
await runTest("1a. Single-chunk reconstruction preserves bytes, filename, MIME, and completes on onChanged", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);

    const payload = makePatternBytes(4096, 3);
    const job = mod.createDownloadJob({
        id: "job_single_1",
        url: "https://example.com/single.bin",
        filename: "report-final.bin",
        mimeType: "application/octet-stream",
        totalBytes: payload.length,
        chunkSize: 1024 * 1024,
        activeThreads: 1
    });

    await persistJobAndChunks(mod, job, [{ start: 0, end: payload.length - 1, payload }]);
    await mod.mergeChunks(job);

    assertEqual(env.downloadCalls.length, 1, "download() call count");
    assertEqual(env.downloadCalls[0].filename, "report-final.bin", "Preserved filename");
    assert(env.downloadCalls[0].url.startsWith("blob:"), "Should export via blob: ObjectURL");
    assertEqual(job.status, "exporting", "Must wait for onChanged before completion");

    const exportedBytes = new Uint8Array(await (await fetch(env.downloadCalls[0].url)).arrayBuffer());
    assertBytesEqual(exportedBytes, payload, "Single-chunk exported payload");

    await env.emitDownloadChanged({ id: job.exportDownloadId, state: { current: "complete" } });
    assertEqual(job.status, "completed", "Job marked completed after onChanged");
    assertEqual(job.downloadCompleted, true, "downloadCompleted true");
});

await runTest("1b. Multi-chunk reconstruction with custom MIME type", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);

    const totalBytes = 10000;
    const full = makePatternBytes(totalBytes, 11);
    const job = mod.createDownloadJob({
        id: "job_multi_1",
        url: "https://example.com/doc.pdf",
        filename: "manual.pdf",
        mimeType: "application/pdf",
        totalBytes,
        chunkSize: 2500,
        activeThreads: 4
    });

    await persistJobAndChunks(mod, job, [
        { start: 0, end: 2499, payload: full.slice(0, 2500) },
        { start: 2500, end: 4999, payload: full.slice(2500, 5000) },
        { start: 5000, end: 7499, payload: full.slice(5000, 7500) },
        { start: 7500, end: 9999, payload: full.slice(7500, 10000) }
    ]);

    await mod.mergeChunks(job);
    assertEqual(env.downloadCalls.length, 1, "download() called once");
    const fetchedBlob = await (await fetch(env.downloadCalls[0].url)).blob();
    assertEqual(fetchedBlob.type, "application/pdf", "Preserved MIME type on Blob");
    const exportedBytes = new Uint8Array(await fetchedBlob.arrayBuffer());
    assertBytesEqual(exportedBytes, full, "Multi-chunk reconstructed bytes");

    await env.emitDownloadChanged({ id: job.exportDownloadId, state: { current: "complete" } });
    assertEqual(job.status, "completed", "Completed after onChanged");
});

// 2. Chunk ordering and byte-for-byte correctness
await runTest("2. Out-of-order stored chunks are reassembled in exact byte order", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);

    const full = makePatternBytes(5000, 29);
    const job = mod.createDownloadJob({
        id: "job_order_1",
        url: "https://example.com/order.bin",
        filename: "ordered.bin",
        mimeType: "application/octet-stream",
        totalBytes: 5000,
        chunkSize: 1000,
        activeThreads: 4
    });

    // Insert deliberately out of order
    await persistJobAndChunks(mod, job, [
        { start: 3000, end: 3999, payload: full.slice(3000, 4000) },
        { start: 1000, end: 1999, payload: full.slice(1000, 2000) },
        { start: 4000, end: 4999, payload: full.slice(4000, 5000) },
        { start: 0, end: 999, payload: full.slice(0, 1000) },
        { start: 2000, end: 2999, payload: full.slice(2000, 3000) }
    ]);

    await mod.mergeChunks(job);
    const exported = new Uint8Array(await (await fetch(env.downloadCalls[0].url)).arrayBuffer());
    assertBytesEqual(exported, full, "Out-of-order chunks reassembled byte-for-byte");
    await env.emitDownloadChanged({ id: job.exportDownloadId, state: { current: "complete" } });
});

// 3. Missing, duplicate, overlapping, and invalid chunks
await runTest("3. Rejects missing, duplicate, overlapping, and wrong-job chunks while retaining IDB data", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);
    const full = makePatternBytes(3000, 5);

    // 3a. Missing middle chunk
    const jMiss = mod.createDownloadJob({
        id: "job_missing",
        url: "https://example.com/m.bin",
        totalBytes: 3000,
        chunkSize: 1000,
        activeThreads: 2
    });
    await persistJobAndChunks(mod, jMiss, [
        { start: 0, end: 999, payload: full.slice(0, 1000) },
        { start: 2000, end: 2999, payload: full.slice(2000, 3000) }
    ]);
    await mod.mergeChunks(jMiss);
    assertEqual(jMiss.status, "error", "Missing chunk sets error");
    assertEqual(env.downloadCalls.length, 0, "No export on missing chunk");
    assertEqual((await mod.getJobChunksFromDB("job_missing")).length, 2, "Valid chunks retained on missing error");

    // 3b. Duplicate chunk
    const jDup = mod.createDownloadJob({
        id: "job_dup",
        url: "https://example.com/d.bin",
        totalBytes: 2000,
        chunkSize: 1000,
        activeThreads: 2
    });
    await persistJobAndChunks(mod, jDup, [
        { chunkId: "job_dup:0", start: 0, end: 999, payload: full.slice(0, 1000) },
        { chunkId: "job_dup:0_dup", start: 0, end: 999, payload: full.slice(0, 1000) },
        { chunkId: "job_dup:1000", start: 1000, end: 1999, payload: full.slice(1000, 2000) }
    ]);
    await mod.mergeChunks(jDup);
    assertEqual(jDup.status, "error", "Duplicate chunk rejected");
    assert(/duplicate/i.test(jDup.errorMessage), "Error mentions duplicate");
    assertEqual(env.downloadCalls.length, 0, "No export on duplicate chunk");

    // 3c. Overlapping chunk
    const jOvl = mod.createDownloadJob({
        id: "job_ovl",
        url: "https://example.com/o.bin",
        totalBytes: 2000,
        chunkSize: 1000,
        activeThreads: 2
    });
    await persistJobAndChunks(mod, jOvl, [
        { chunkId: "job_ovl:0", start: 0, end: 1199, payload: full.slice(0, 1200) },
        { chunkId: "job_ovl:1000", start: 1000, end: 1999, payload: full.slice(1000, 2000) }
    ]);
    await mod.mergeChunks(jOvl);
    assertEqual(jOvl.status, "error", "Overlapping chunk rejected");
    assert(/overlapping/i.test(jOvl.errorMessage), "Error mentions overlapping");

    // 3d. Chunk belonging to wrong job (direct validation check)
    const wrongJobRes = await mod.validateChunksForReconstruction(
        { id: "job_A", totalBytes: 100, chunkSize: 100, chunkQueue: [] },
        [{ chunkId: "job_B:0", downloadId: "job_B", start: 0, end: 99, receivedBytes: 100, payload: new Blob([full.slice(0, 100)]) }]
    );
    assertEqual(wrongJobRes.ok, false, "Wrong downloadId rejected");
    assert(/wrong|belongs to job/i.test(wrongJobRes.reason), "Reason identifies wrong job");
});

// 4. Incorrect payload and total file sizes
await runTest("4. Rejects incorrect payload lengths and total file size mismatches", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);
    const full = makePatternBytes(2000, 41);

    // 4a. Payload blob shorter than end - start + 1
    const jBadLen = mod.createDownloadJob({
        id: "job_badlen",
        url: "https://example.com/bl.bin",
        totalBytes: 1000,
        chunkSize: 1000,
        activeThreads: 1
    });
    await persistJobAndChunks(mod, jBadLen, [
        { start: 0, end: 999, receivedBytes: 1000, payload: full.slice(0, 900) }
    ]);
    await mod.mergeChunks(jBadLen);
    assertEqual(jBadLen.status, "error", "Mismatched blob size rejected");
    assertEqual(env.downloadCalls.length, 0, "No export on payload size mismatch");

    // 4b. Total size mismatch (extra bytes / end >= totalBytes or missing tail)
    const totalRes = await mod.validateChunksForReconstruction(
        { id: "job_tot", totalBytes: 2500, chunkSize: 1000, chunkQueue: [] },
        [
            { chunkId: "job_tot:0", downloadId: "job_tot", start: 0, end: 999, receivedBytes: 1000, payload: new Blob([full.slice(0, 1000)]) },
            { chunkId: "job_tot:1000", downloadId: "job_tot", start: 1000, end: 1999, receivedBytes: 1000, payload: new Blob([full.slice(1000, 2000)]) }
        ]
    );
    assertEqual(totalRes.ok, false, "Short total size rejected");
    assert(/size mismatch/i.test(totalRes.reason), "Reports total reconstructed size mismatch");
});

// 5. SHA-256 validation with a known test hash
await runTest("5. SHA-256 validation passes on known hash, fails on mismatch, and avoids false trust claims", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);

    // Known FIPS vector: "abc"
    const abcBytes = new TextEncoder().encode("abc");
    const abcExpected = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
    const h = new mod.StreamingSha256();
    h.update(abcBytes);
    assertEqual(h.digestHex(), abcExpected, "StreamingSha256 matches FIPS vector for 'abc'");

    // Multi-chunk known hash via WebCrypto
    const data = makePatternBytes(150000, 77);
    const knownHash = await subtleSha256Hex(data);

    const jOk = mod.createDownloadJob({
        id: "job_sha_ok",
        url: "https://example.com/sha.bin",
        filename: "verified.bin",
        totalBytes: data.length,
        expectedSha256: knownHash,
        chunkSize: 50000,
        activeThreads: 3
    });
    await persistJobAndChunks(mod, jOk, [
        { start: 0, end: 49999, payload: data.slice(0, 50000) },
        { start: 50000, end: 99999, payload: data.slice(50000, 100000) },
        { start: 100000, end: 149999, payload: data.slice(100000, 150000) }
    ]);
    await mod.mergeChunks(jOk);
    assertEqual(jOk.status, "exporting", "Matching SHA-256 proceeds to export");
    assertEqual(jOk.computedSha256, knownHash, "Computed SHA-256 matches expected");
    assertEqual(jOk.integrityStatus, "verified_checksum", "Marked verified_checksum only when expected hash matched");
    await env.emitDownloadChanged({ id: jOk.exportDownloadId, state: { current: "complete" } });

    // Mismatched expectedSha256
    const jBad = mod.createDownloadJob({
        id: "job_sha_bad",
        url: "https://example.com/shabad.bin",
        totalBytes: data.length,
        expectedSha256: "0".repeat(64),
        chunkSize: 50000,
        activeThreads: 2
    });
    await persistJobAndChunks(mod, jBad, [
        { start: 0, end: 49999, payload: data.slice(0, 50000) },
        { start: 50000, end: 99999, payload: data.slice(50000, 100000) },
        { start: 100000, end: 149999, payload: data.slice(100000, 150000) }
    ]);
    await mod.mergeChunks(jBad);
    assertEqual(jBad.status, "error", "Mismatched SHA-256 fails export");
    assert(/mismatch/i.test(jBad.errorMessage), "Reports SHA-256 mismatch");
    assertEqual((await mod.getJobChunksFromDB("job_sha_bad")).length, 3, "Chunks preserved on SHA-256 mismatch");

    // No trusted hash provided -> must NOT claim verified_checksum
    const jNoHash = mod.createDownloadJob({
        id: "job_sha_none",
        url: "https://example.com/nohash.bin",
        totalBytes: 3,
        chunkSize: 3,
        activeThreads: 1
    });
    await persistJobAndChunks(mod, jNoHash, [{ start: 0, end: 2, payload: abcBytes }]);
    await mod.mergeChunks(jNoHash);
    assertEqual(jNoHash.computedSha256, abcExpected, "Still computes SHA-256 locally");
    assertEqual(jNoHash.integrityStatus, "structural_only", "Must not claim cryptographic verification without trusted hash");
    await env.emitDownloadChanged({ id: jNoHash.exportDownloadId, state: { current: "complete" } });
});

// 6. Large-file reconstruction without Base64
await runTest("6. Large-file (24 MB, 12 chunks) reconstruction runs without FileReader.readAsDataURL", async () => {
    const origReadAsDataURL = FileReader.prototype.readAsDataURL;
    let base64Called = false;
    FileReader.prototype.readAsDataURL = function () {
        base64Called = true;
        throw new Error("FileReader.readAsDataURL must not be called");
    };

    try {
        const env = createMockChromeEnv();
        const mod = await bootFreshServiceWorker(env);

        const chunkCount = 12;
        const chunkBytes = 2 * 1024 * 1024; // 2 MB each => 24 MB total
        const totalBytes = chunkCount * chunkBytes;
        const job = mod.createDownloadJob({
            id: "job_large_1",
            url: "https://example.com/large.iso",
            filename: "large-test.iso",
            mimeType: "application/octet-stream",
            totalBytes,
            chunkSize: chunkBytes,
            activeThreads: 4
        });

        const hasher = new mod.StreamingSha256();
        const specs = [];
        for (let i = 0; i < chunkCount; i++) {
            const buf = makePatternBytes(chunkBytes, i + 1);
            hasher.update(buf);
            specs.push({
                start: i * chunkBytes,
                end: (i + 1) * chunkBytes - 1,
                payload: buf
            });
        }
        const expectedHash = hasher.digestHex();
        job.expectedSha256 = expectedHash;

        await persistJobAndChunks(mod, job, specs);
        await mod.mergeChunks(job);

        assertEqual(base64Called, false, "Base64 readAsDataURL was never called");
        assertEqual(job.status, "exporting", "Large file entered exporting state");
        assertEqual(job.computedSha256, expectedHash, "24 MB streaming SHA-256 matched");

        const exportedBlob = await (await fetch(env.downloadCalls[0].url)).blob();
        assertEqual(exportedBlob.size, totalBytes, "Exported 24 MB Blob has exact size");

        await env.emitDownloadChanged({ id: job.exportDownloadId, state: { current: "complete" } });
        assertEqual(job.status, "completed", "Large file completed");
    } finally {
        FileReader.prototype.readAsDataURL = origReadAsDataURL;
    }
});

// 7. Zero-byte files
await runTest("7. Zero-byte file reconstruction, SHA-256, export, and unexpected-chunk rejection", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);

    const job = mod.createDownloadJob({
        id: "job_zero_1",
        url: "https://example.com/empty.txt",
        filename: "empty.txt",
        mimeType: "text/plain",
        totalBytes: 0,
        chunkSize: 1024,
        activeThreads: 1
    });
    await mod.saveJobToDB(job);

    await mod.mergeChunks(job);
    assertEqual(job.status, "exporting", "Zero-byte job exporting");
    assertEqual(job.computedSha256, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", "Empty SHA-256");
    assertEqual(env.downloadCalls.length, 1, "Zero-byte download initiated");
    const zeroBlob = await (await fetch(env.downloadCalls[0].url)).blob();
    assertEqual(zeroBlob.size, 0, "Zero-byte Blob size is 0");
    assertEqual(zeroBlob.type, "text/plain", "Zero-byte MIME type preserved");

    await env.emitDownloadChanged({ id: job.exportDownloadId, state: { current: "complete" } });
    assertEqual(job.status, "completed", "Zero-byte download completed");

    // Reject stray chunks for zero-byte job
    const badZero = await mod.validateChunksForReconstruction(
        { id: "job_zero_bad", totalBytes: 0, chunkSize: 1024, chunkQueue: [] },
        [{ chunkId: "job_zero_bad:0", downloadId: "job_zero_bad", start: 0, end: 0, receivedBytes: 1, payload: new Blob([new Uint8Array([1])]) }]
    );
    assertEqual(badZero.ok, false, "Unexpected chunk on zero-byte file rejected");
});

// 8. Successful, failed, and interrupted exports + concurrent exports
await runTest("8. Handles failed downloads, offscreen failures, interrupted exports, and concurrent exports", async () => {
    const payload = makePatternBytes(2048, 9);

    // 8a. chrome.downloads.download error retains IDB
    {
        await clearIndexedDB();
        const env = createMockChromeEnv({ downloadError: "DISK_FULL" });
        const mod = await bootFreshServiceWorker(env);
        const job = mod.createDownloadJob({ id: "job_dl_err", url: "https://example.com/a", totalBytes: 2048, chunkSize: 2048, activeThreads: 1 });
        await persistJobAndChunks(mod, job, [{ start: 0, end: 2047, payload }]);
        await mod.mergeChunks(job);
        assertEqual(job.status, "error", "Failed download sets error");
        assertEqual((await mod.getJobChunksFromDB("job_dl_err")).length, 1, "IDB chunks retained on download failure");
    }

    // 8b. Offscreen failure retains IDB
    {
        await clearIndexedDB();
        const env = createMockChromeEnv({ failOffscreenCreate: "Offscreen crashed" });
        const mod = await bootFreshServiceWorker(env);
        const job = mod.createDownloadJob({ id: "job_off_err", url: "https://example.com/b", totalBytes: 2048, chunkSize: 2048, activeThreads: 1 });
        await persistJobAndChunks(mod, job, [{ start: 0, end: 2047, payload }]);
        await mod.mergeChunks(job);
        assertEqual(job.status, "error", "Offscreen failure sets error");
        assert(/Offscreen crashed/.test(job.errorMessage), "Reports offscreen error");
        assertEqual((await mod.getJobChunksFromDB("job_off_err")).length, 1, "IDB chunks retained on offscreen failure");
    }

    // 8c. Interrupted export via onChanged retains IDB
    {
        await clearIndexedDB();
        const env = createMockChromeEnv();
        const mod = await bootFreshServiceWorker(env);
        const job = mod.createDownloadJob({ id: "job_int", url: "https://example.com/c", totalBytes: 2048, chunkSize: 2048, activeThreads: 1 });
        await persistJobAndChunks(mod, job, [{ start: 0, end: 2047, payload }]);
        await mod.mergeChunks(job);
        assertEqual(job.status, "exporting", "Exporting before interrupt");
        await env.emitDownloadChanged({
            id: job.exportDownloadId,
            state: { current: "interrupted" },
            error: { current: "USER_CANCELED" }
        });
        assertEqual(job.status, "error", "Interrupted export sets error");
        assertEqual(job.downloadCompleted, false, "downloadCompleted remains false");
        assertEqual((await mod.getJobChunksFromDB("job_int")).length, 1, "IDB chunks retained after interrupted export");
    }

    // 8d. Concurrent exports of two distinct jobs
    {
        await clearIndexedDB();
        const env = createMockChromeEnv();
        const mod = await bootFreshServiceWorker(env);
        const p1 = makePatternBytes(3000, 1);
        const p2 = makePatternBytes(4000, 2);
        const j1 = mod.createDownloadJob({ id: "job_c1", url: "https://example.com/c1", filename: "c1.bin", totalBytes: 3000, chunkSize: 1500, activeThreads: 2 });
        const j2 = mod.createDownloadJob({ id: "job_c2", url: "https://example.com/c2", filename: "c2.bin", totalBytes: 4000, chunkSize: 2000, activeThreads: 2 });
        await persistJobAndChunks(mod, j1, [
            { start: 0, end: 1499, payload: p1.slice(0, 1500) },
            { start: 1500, end: 2999, payload: p1.slice(1500, 3000) }
        ]);
        await persistJobAndChunks(mod, j2, [
            { start: 0, end: 1999, payload: p2.slice(0, 2000) },
            { start: 2000, end: 3999, payload: p2.slice(2000, 4000) }
        ]);

        await Promise.all([mod.mergeChunks(j1), mod.mergeChunks(j2)]);
        assertEqual(env.downloadCalls.length, 2, "Both concurrent exports started");
        assert(j1.exportDownloadId !== j2.exportDownloadId, "Distinct exportDownloadIds tracked");

        await env.emitDownloadChanged({ id: j2.exportDownloadId, state: { current: "complete" } });
        assertEqual(j2.status, "completed", "Job 2 completed");
        assertEqual(j1.status, "exporting", "Job 1 still exporting independently");
        assertEqual((await mod.getJobChunksFromDB("job_c1")).length, 2, "Job 1 chunks still intact");
        assertEqual((await mod.getJobChunksFromDB("job_c2")).length, 0, "Job 2 chunks cleaned up");

        await env.emitDownloadChanged({ id: j1.exportDownloadId, state: { current: "complete" } });
        assertEqual(j1.status, "completed", "Job 1 completed");
        assertEqual((await mod.getJobChunksFromDB("job_c1")).length, 0, "Job 1 chunks cleaned up");
    }
});

// 9. Cleanup only after confirmed download completion
await runTest("9. IndexedDB chunks are NOT deleted until onChanged confirms state === 'complete'", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);
    const payload = makePatternBytes(2048, 55);
    const job = mod.createDownloadJob({
        id: "job_cleanup_gate",
        url: "https://example.com/gate.bin",
        totalBytes: 2048,
        chunkSize: 1024,
        activeThreads: 2
    });
    await persistJobAndChunks(mod, job, [
        { start: 0, end: 1023, payload: payload.slice(0, 1024) },
        { start: 1024, end: 2047, payload: payload.slice(1024, 2048) }
    ]);

    await mod.mergeChunks(job);
    assertEqual(job.status, "exporting", "Status is exporting before onChanged");
    assertEqual((await mod.getJobChunksFromDB("job_cleanup_gate")).length, 2, "Chunks MUST still exist while exporting");
    assertEqual((await mod.getAllJobsFromDB()).length, 1, "Job record MUST still exist while exporting");

    // Non-terminal onChanged event must not delete chunks
    await env.emitDownloadChanged({ id: job.exportDownloadId, filename: { current: "gate (1).bin" } });
    assertEqual((await mod.getJobChunksFromDB("job_cleanup_gate")).length, 2, "Chunks remain after non-terminal onChanged");

    // Terminal complete event cleans up
    await env.emitDownloadChanged({ id: job.exportDownloadId, state: { current: "complete" } });
    assertEqual((await mod.getJobChunksFromDB("job_cleanup_gate")).length, 0, "Chunks deleted after confirmed complete");
    assertEqual((await mod.getAllJobsFromDB()).length, 0, "Job deleted after confirmed complete");
});

// 10. Duplicate export prevention
await runTest("10. Prevents duplicate exports from concurrent calls or repeated mergeChunks", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);
    const payload = makePatternBytes(1024, 66);
    const job = mod.createDownloadJob({
        id: "job_dedup",
        url: "https://example.com/dedup.bin",
        totalBytes: 1024,
        chunkSize: 1024,
        activeThreads: 1
    });
    await persistJobAndChunks(mod, job, [{ start: 0, end: 1023, payload }]);

    await Promise.all([mod.mergeChunks(job), mod.mergeChunks(job), mod.mergeChunks(job)]);
    assertEqual(env.downloadCalls.length, 1, "Concurrent mergeChunks only exports once");

    await mod.mergeChunks(job);
    assertEqual(env.downloadCalls.length, 1, "Calling mergeChunks while exporting is a no-op");

    await env.emitDownloadChanged({ id: job.exportDownloadId, state: { current: "complete" } });
    await mod.mergeChunks(job);
    assertEqual(env.downloadCalls.length, 1, "Calling mergeChunks after completed is a no-op");
});

// 11. Recovery after service-worker restart
await runTest("11. Recovers export tracking and prevents duplicate exports after service-worker restart", async () => {
    const payload = makePatternBytes(2048, 88);

    // 11a. SW restarts while exportDownloadId is still in_progress -> resumes tracking, NO duplicate export
    {
        await clearIndexedDB();
        const env1 = createMockChromeEnv({ startDownloadId: 500 });
        const mod1 = await bootFreshServiceWorker(env1);
        const job = mod1.createDownloadJob({
            id: "job_sw_inprog",
            url: "https://example.com/sw1.bin",
            filename: "sw1.bin",
            totalBytes: 2048,
            chunkSize: 2048,
            activeThreads: 1
        });
        await persistJobAndChunks(mod1, job, [{ start: 0, end: 2047, payload }]);
        await mod1.mergeChunks(job);
        assertEqual(job.exportDownloadId, 500, "Initial exportDownloadId 500");

        // Simulate SW restart with fresh module instance & search showing 500 in_progress
        const searchItems = new Map([[500, { id: 500, state: "in_progress" }]]);
        const env2 = createMockChromeEnv({ initialSearchItems: searchItems });
        const mod2 = await bootFreshServiceWorker(env2);

        assertEqual(env2.downloadCalls.length, 0, "SW restart must NOT trigger duplicate chrome.downloads.download");
        const recovered = mod2.downloadJobs.get("job_sw_inprog");
        assertEqual(recovered.status, "exporting", "Recovered job remains exporting");
        assertEqual(mod2.exportDownloadMap.get(500), "job_sw_inprog", "Re-registered exportDownloadMap across restart");

        await env2.emitDownloadChanged({ id: 500, state: { current: "complete" } });
        assertEqual(recovered.status, "completed", "Completed cleanly after restart");
        assertEqual((await mod2.getJobChunksFromDB("job_sw_inprog")).length, 0, "Cleaned up after completion");
    }

    // 11b. SW restarts after export already completed while SW was asleep -> finalizes & cleans up without re-export
    {
        await clearIndexedDB();
        const env1 = createMockChromeEnv({ startDownloadId: 600 });
        const mod1 = await bootFreshServiceWorker(env1);
        const job = mod1.createDownloadJob({
            id: "job_sw_done",
            url: "https://example.com/sw2.bin",
            totalBytes: 2048,
            chunkSize: 2048,
            activeThreads: 1
        });
        await persistJobAndChunks(mod1, job, [{ start: 0, end: 2047, payload }]);
        await mod1.mergeChunks(job);

        const searchItems = new Map([[600, { id: 600, state: "complete" }]]);
        const env2 = createMockChromeEnv({ initialSearchItems: searchItems });
        const mod2 = await bootFreshServiceWorker(env2);

        assertEqual(env2.downloadCalls.length, 0, "No duplicate export when already completed");
        assertEqual(mod2.downloadJobs.get("job_sw_done").status, "completed", "Finalized completed job on restart");
        assertEqual((await mod2.getJobChunksFromDB("job_sw_done")).length, 0, "Chunks cleaned up");
    }

    // 11c. SW restarts when export crashed before exportDownloadId was assigned -> preserves chunks in error state
    {
        await clearIndexedDB();
        const env1 = createMockChromeEnv();
        const mod1 = await bootFreshServiceWorker(env1);
        const job = mod1.createDownloadJob({
            id: "job_sw_crash",
            url: "https://example.com/sw3.bin",
            totalBytes: 2048,
            chunkSize: 2048,
            activeThreads: 1
        });
        job.status = "exporting";
        job.isDownloading = false;
        await persistJobAndChunks(mod1, job, [{ start: 0, end: 2047, payload }]);

        const env2 = createMockChromeEnv();
        const mod2 = await bootFreshServiceWorker(env2);
        assertEqual(env2.downloadCalls.length, 0, "No duplicate export loop after mid-export crash");
        const recovered = mod2.downloadJobs.get("job_sw_crash");
        assertEqual(recovered.status, "error", "Marks crashed export recoverable error");
        assertEqual((await mod2.getJobChunksFromDB("job_sw_crash")).length, 1, "Preserves downloaded chunks in IDB");
    }
});

// 12. Regression of Prompts 1, 2, and 3
await runTest("12. Prompt 1-3 regression: range validation, filename extraction, chunking, pause/resume/stop, and IDB recovery", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);

    // Prompt 1: validateFragmentResponse & extractFilename
    const okRes = {
        status: 206,
        headers: new Headers({
            "Content-Range": "bytes 0-99/200",
            "Content-Length": "100",
            "ETag": '"v1"'
        })
    };
    assertEqual(mod.validateFragmentResponse(okRes, 0, 99, 200, { etag: '"v1"' }).ok, true, "Valid 206 passes");

    const bad200 = { status: 200, headers: new Headers() };
    assertEqual(mod.validateFragmentResponse(bad200, 0, 99, 200, {}).fatalRangeUnsupported, true, "200 OK rejected");

    const fn = mod.extractFilename({
        contentDisposition: "attachment; filename*=UTF-8''my%20file%20(1).zip",
        url: "https://example.com/fallback.bin",
        mimeType: "application/zip"
    });
    assertEqual(fn, "my file (1).zip", "RFC 5987 filename extracted");

    // Prompt 2: createChunks & pause/resume/stop
    const chunks = mod.createChunks(2500, 1000);
    assertEqual(chunks.length, 3, "Chunk count");
    assertEqual(chunks[2].end, 2499, "Last chunk end");

    const job = mod.createDownloadJob({
        id: "job_reg",
        url: "https://example.com/reg.bin",
        totalBytes: 2000,
        chunkSize: 1000,
        activeThreads: 2,
        chunks: [{ start: 1000, end: 1999, retryCount: 0 }]
    });
    await mod.saveChunkAndJobToDB(job, {
        chunkId: mod.makeChunkId(job.id, 0),
        downloadId: job.id,
        start: 0,
        end: 999,
        receivedBytes: 1000,
        payload: new Blob([makePatternBytes(1000, 1)]),
        status: "completed",
        retryCount: 0,
        updatedAt: Date.now()
    });
    await mod.pauseJob(job.id);
    assertEqual(job.status, "paused", "Pause transitions cleanly");

    // Prompt 3: restore paused job across SW restart
    const env2 = createMockChromeEnv();
    const mod2 = await bootFreshServiceWorker(env2);
    const restored = mod2.downloadJobs.get("job_reg");
    assert(restored, "Paused job restored across SW restart");
    assertEqual(restored.status, "paused", "Restored status is paused");
    assertEqual(restored.completedBytes, 1000, "Restored completedBytes");
    assertEqual(restored.chunkQueue.length, 1, "Restored missing chunkQueue");
    assertEqual(restored.chunkQueue[0].start, 1000, "Missing range starts at 1000");

    await mod2.stopJob("job_reg");
    assertEqual(restored.status, "stopped", "Stop transitions to stopped");
    assertEqual((await mod2.getJobChunksFromDB("job_reg")).length, 0, "Stop cleans up IDB");
});

// 13. Additional recovery edge cases: URL.createObjectURL failure, IDB failure, early onChanged race, and retryExport
await runTest("13. Edge cases: Blob URL failure, IDB error, early onChanged race, and retryExport recovery", async () => {
    const payload = makePatternBytes(2048, 99);

    // 13a. URL.createObjectURL failure inside offscreen retains IDB
    {
        await clearIndexedDB();
        const env = createMockChromeEnv();
        const mod = await bootFreshServiceWorker(env);
        const job = mod.createDownloadJob({ id: "job_blob_fail", url: "https://example.com/bf", totalBytes: 2048, chunkSize: 2048, activeThreads: 1 });
        await persistJobAndChunks(mod, job, [{ start: 0, end: 2047, payload }]);

        await mod.ensureOffscreenDocument();
        const origCreateUrl = activeOffscreenIframe.contentWindow.URL.createObjectURL;
        activeOffscreenIframe.contentWindow.URL.createObjectURL = () => {
            throw new Error("Blob URL quota exhausted");
        };
        try {
            await mod.mergeChunks(job);
        } finally {
            activeOffscreenIframe.contentWindow.URL.createObjectURL = origCreateUrl;
        }
        assertEqual(job.status, "error", "Blob URL failure sets error");
        assert(/Blob URL quota exhausted/.test(job.errorMessage), "Reports Blob URL failure");
        assertEqual((await mod.getJobChunksFromDB("job_blob_fail")).length, 1, "Chunks retained on Blob URL failure");

        // Now retryExport recovers cleanly using preserved chunks
        await mod.retryExport(job.id);
        assertEqual(job.status, "exporting", "retryExport resumes export from preserved chunks");
        await env.emitDownloadChanged({ id: job.exportDownloadId, state: { current: "complete" } });
        assertEqual(job.status, "completed", "retryExport completed");
        assertEqual((await mod.getJobChunksFromDB("job_blob_fail")).length, 0, "Chunks cleaned after retryExport completes");
    }

    // 13b. Early onChanged firing synchronously before chrome.downloads.download callback returns
    {
        await clearIndexedDB();
        const env = createMockChromeEnv({ fireOnChangedBeforeCallback: "complete" });
        const mod = await bootFreshServiceWorker(env);
        const job = mod.createDownloadJob({ id: "job_early_evt", url: "https://example.com/early", totalBytes: 2048, chunkSize: 2048, activeThreads: 1 });
        await persistJobAndChunks(mod, job, [{ start: 0, end: 2047, payload }]);
        await mod.mergeChunks(job);
        assertEqual(job.status, "completed", "Early onChanged complete handled cleanly");
        assertEqual((await mod.getJobChunksFromDB("job_early_evt")).length, 0, "Chunks cleaned after early onChanged complete");
    }

    // 13c. IndexedDB failure during mergeChunks retains chunks and transitions to error
    {
        await clearIndexedDB();
        const env = createMockChromeEnv();
        const mod = await bootFreshServiceWorker(env);
        const job = mod.createDownloadJob({ id: "job_idb_err", url: "https://example.com/idberr", totalBytes: 2048, chunkSize: 2048, activeThreads: 1 });
        await persistJobAndChunks(mod, job, [{ start: 0, end: 2047, payload }]);

        const origProtoOpen = IDBFactory.prototype.open;
        mod.resetDatabaseConnection();
        IDBFactory.prototype.open = function () {
            throw new DOMException("Simulated quota exceeded", "QuotaExceededError");
        };
        try {
            await mod.mergeChunks(job);
        } catch (unexpectedErr) {
            throw new Error(`mergeChunks threw instead of failing cleanly: ${unexpectedErr?.name}: ${unexpectedErr?.message}`);
        } finally {
            IDBFactory.prototype.open = origProtoOpen;
        }
        assertEqual(job.status, "error", "IDB failure sets error");
        assert(/Storage quota exceeded/i.test(job.errorMessage), "Classifies QuotaExceededError");
        assertEqual((await mod.getJobChunksFromDB("job_idb_err")).length, 1, "Existing chunks preserved on IDB error");
    }
});

// 14. Prompt 4.1: Restore error jobs across SW restart and safe retryExport runtime message
await runTest("14. Prompt 4.1: Error job restart recovery, no auto-restart, runtime retryExport, validation, and duplicate prevention", async () => {
    const payload = makePatternBytes(4096, 123);

    // Phase 1: Export gets interrupted, leaving job in 'error' with chunks in IDB
    const env1 = createMockChromeEnv();
    const mod1 = await bootFreshServiceWorker(env1);
    const errJob = mod1.createDownloadJob({
        id: "job_err_recover",
        url: "https://example.com/recover.bin",
        filename: "recover.bin",
        mimeType: "application/octet-stream",
        totalBytes: payload.length,
        chunkSize: 2048,
        activeThreads: 2
    });
    await persistJobAndChunks(mod1, errJob, [
        { start: 0, end: 2047, payload: payload.slice(0, 2048) },
        { start: 2048, end: 4095, payload: payload.slice(2048, 4096) }
    ]);
    await mod1.mergeChunks(errJob);
    await env1.emitDownloadChanged({
        id: errJob.exportDownloadId,
        state: { current: "interrupted" },
        error: { current: "USER_CANCELED" }
    });
    assertEqual(errJob.status, "error", "Interrupted export transitions to error");

    // Also persist a completed job, a stopped job, and a chunkless error job to confirm exclusions
    const completedJob = mod1.createDownloadJob({
        id: "job_done_excl",
        url: "https://example.com/done.bin",
        totalBytes: 100,
        chunkSize: 100,
        activeThreads: 1
    });
    completedJob.status = "completed";
    completedJob.downloadCompleted = true;
    await mod1.saveJobToDB(completedJob);

    const stoppedJob = mod1.createDownloadJob({
        id: "job_stop_excl",
        url: "https://example.com/stop.bin",
        totalBytes: 100,
        chunkSize: 100,
        activeThreads: 1
    });
    stoppedJob.status = "stopped";
    // Save directly to bypass isJobWriteAllowed check
    {
        const db = await mod1.openFragmentDB();
        await new Promise((resolve, reject) => {
            const tx = db.transaction(["downloadJobs"], "readwrite");
            tx.objectStore("downloadJobs").put({
                id: "job_stop_excl",
                url: "https://example.com/stop.bin",
                totalBytes: 100,
                status: "stopped"
            });
            tx.objectStore("downloadJobs").put({
                id: "job_nochunks_err",
                url: "https://example.com/nochunks.bin",
                totalBytes: 1000,
                status: "error",
                errorMessage: "No chunks"
            });
            tx.oncomplete = () => resolve();
            tx.onerror = () => reject(tx.error);
        });
    }

    // Phase 2: Simulate SW restart
    const env2 = createMockChromeEnv({ startDownloadId: 900 });
    const mod2 = await bootFreshServiceWorker(env2);

    // Excluded jobs must NOT be restored
    assertEqual(mod2.downloadJobs.has("job_done_excl"), false, "Completed job excluded from restore");
    assertEqual(mod2.downloadJobs.has("job_stop_excl"), false, "Stopped job excluded from restore");
    assertEqual(mod2.downloadJobs.has("job_nochunks_err"), false, "Error job without valid chunks excluded");

    // Recoverable error job MUST be restored in error state and NOT auto-restarted
    const restoredErr = mod2.downloadJobs.get("job_err_recover");
    assert(restoredErr, "Recoverable error job restored into downloadJobs");
    assertEqual(restoredErr.status, "error", "Preserves error status after restart");
    assert(/USER_CANCELED/.test(restoredErr.errorMessage), "Preserves original errorMessage");
    assertEqual(restoredErr.isDownloading, false, "Not marked downloading");
    assertEqual(env2.downloadCalls.length, 0, "Must NOT automatically restart failed download/export");

    // Invalid / missing job ID rejections via runtime message
    const badMissing = await env2.triggerRuntimeMessage({ action: "retryExport" });
    assertEqual(badMissing.ok, false, "Missing jobId rejected");
    assert(/Invalid or missing/i.test(badMissing.error), "Reports missing jobId");

    const badType = await env2.triggerRuntimeMessage({ action: "retryExport", downloadId: 12345 });
    assertEqual(badType.ok, false, "Non-string jobId rejected");

    const notFound = await env2.triggerRuntimeMessage({ action: "retryExport", downloadId: "does_not_exist" });
    assertEqual(notFound.ok, false, "Unknown jobId rejected");
    assert(/not found/i.test(notFound.error), "Reports job not found");

    // Concurrent duplicate retry requests: only ONE succeeds & initiates export
    const [r1, r2] = await Promise.all([
        env2.triggerRuntimeMessage({ action: "retryExport", downloadId: "job_err_recover" }),
        env2.triggerRuntimeMessage({ action: "retryExport", downloadId: "job_err_recover" })
    ]);
    const okResponses = [r1, r2].filter(r => r.ok);
    const rejectedResponses = [r1, r2].filter(r => !r.ok);
    assertEqual(okResponses.length, 1, "Exactly one retry succeeds");
    assertEqual(rejectedResponses.length, 1, "Duplicate concurrent retry rejected");
    assert(/already in progress/i.test(rejectedResponses[0].error), "Duplicate retry reports in-progress");
    assertEqual(env2.downloadCalls.length, 1, "Only one export download initiated");
    assertEqual(restoredErr.status, "exporting", "Job transitioned to exporting after retry");

    // Duplicate retry while already exporting is rejected
    const whileExporting = await env2.triggerRuntimeMessage({ action: "retryExport", downloadId: "job_err_recover" });
    assertEqual(whileExporting.ok, false, "Retry while exporting rejected");
    assertEqual(env2.downloadCalls.length, 1, "Still only one export download");

    // Exported bytes match original and complete cleanly
    const exportedBytes = new Uint8Array(await (await fetch(env2.downloadCalls[0].url)).arrayBuffer());
    assertBytesEqual(exportedBytes, payload, "Retried export payload matches original byte-for-byte");

    await env2.emitDownloadChanged({ id: restoredErr.exportDownloadId, state: { current: "complete" } });
    assertEqual(restoredErr.status, "completed", "Retried export completes after onChanged");
    assertEqual((await mod2.getJobChunksFromDB("job_err_recover")).length, 0, "Chunks cleaned after completion");

    // Retry on completed job is rejected
    const afterComplete = await env2.triggerRuntimeMessage({ action: "retryExport", downloadId: "job_err_recover" });
    assertEqual(afterComplete.ok, false, "Retry on completed job rejected");
});

// ==================== REPORT RESULTS ====================
const passedCount = results.filter(r => r.passed).length;
const failedCount = results.length - passedCount;
document.getElementById("status").textContent = JSON.stringify({ total: results.length, passed: passedCount, failed: failedCount, results }, null, 2);

await fetch("/__test_results", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ total: results.length, passed: passedCount, failed: failedCount, results })
});
