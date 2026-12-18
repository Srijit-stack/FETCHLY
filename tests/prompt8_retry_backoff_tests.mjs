// Focused regression suite for Fetchly Prompt 8:
// - Retry-backoff early wakeup without delaying mergeChunks()
// - Preservation of genuine retry delays and max retry bounds
// - Pause/resume/stop during active retry backoff
// - SAFA integration & safaAlpha persistence across SW restart

const results = [];
let swInstanceCounter = 0;
let lastLoadedMod = null;
let activeOffscreenIframe = null;

function assert(cond, msg) {
    if (!cond) throw new Error(msg || "Assertion failed");
}

function assertEqual(actual, expected, msg) {
    if (actual !== expected) {
        throw new Error(`${msg || "Mismatch"}: expected ${JSON.stringify(expected)}, got ${JSON.stringify(actual)}`);
    }
}

function assertBytesEqual(a, b, msg) {
    assertEqual(a.length, b.length, `${msg || "Length"} mismatch`);
    for (let i = 0; i < a.length; i++) {
        if (a[i] !== b[i]) throw new Error(`${msg || "Byte"} mismatch at ${i}`);
    }
}

function makePatternBytes(length, seed = 42) {
    const arr = new Uint8Array(length);
    for (let i = 0; i < length; i++) arr[i] = (i * 41 + seed) & 0xff;
    return arr;
}

async function clearIndexedDB() {
    if (lastLoadedMod && typeof lastLoadedMod.resetDatabaseConnection === "function") {
        lastLoadedMod.resetDatabaseConnection();
    }
    await new Promise((resolve, reject) => {
        const req = indexedDB.deleteDatabase("FragmentFlowDB");
        req.onsuccess = () => resolve();
        req.onerror = () => reject(req.error || new Error("Failed deleting FragmentFlowDB"));
        req.onblocked = () => resolve();
    });
}

async function mountRealOffscreenFrame(offscreenMessageListeners) {
    if (activeOffscreenIframe) {
        try { activeOffscreenIframe.contentWindow.resetDatabaseConnection?.(); } catch (_) {}
        activeOffscreenIframe.remove();
        activeOffscreenIframe = null;
    }
    const iframe = document.createElement("iframe");
    iframe.style.display = "none";
    document.body.appendChild(iframe);
    activeOffscreenIframe = iframe;

    iframe.contentWindow.chrome = {
        runtime: {
            onMessage: { addListener: (fn) => offscreenMessageListeners.push(fn) }
        }
    };

    const scriptUrl = new URL("../offscreen.js", import.meta.url).href;
    await new Promise((resolve, reject) => {
        const s = iframe.contentDocument.createElement("script");
        s.src = `${scriptUrl}?v=${++swInstanceCounter}`;
        s.onload = () => resolve();
        s.onerror = () => reject(new Error("Failed loading offscreen.js"));
        iframe.contentDocument.head.appendChild(s);
    });
}

function createMockChromeEnv(options = {}) {
    const downloadsList = new Map();
    const onChangedListeners = [];
    const runtimeMessageListeners = [];
    const offscreenMessageListeners = [];
    const downloadCalls = [];
    let nextDownloadId = options.startDownloadId || 8000;
    let offscreenExists = false;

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
                    let responded = false;
                    let handled = false;
                    for (const listener of offscreenMessageListeners) {
                        const asyncKeep = listener(msg, {}, (res) => {
                            responded = true;
                            chromeMock.runtime.lastError = null;
                            if (cb) cb(res);
                        });
                        if (asyncKeep || responded) {
                            handled = true;
                            break;
                        }
                    }
                    if (!handled && cb) {
                        chromeMock.runtime.lastError = { message: "No offscreen receiver" };
                        cb(undefined);
                        chromeMock.runtime.lastError = null;
                    }
                    return;
                }
                for (const listener of runtimeMessageListeners) {
                    const asyncResp = listener(msg, {}, (resp) => {
                        chromeMock.runtime.lastError = null;
                        if (cb) cb(resp);
                    });
                    if (asyncResp === true) break;
                }
                return Promise.resolve();
            },
            onMessage: {
                addListener: (fn) => runtimeMessageListeners.push(fn),
                removeListener: (fn) => {
                    const idx = runtimeMessageListeners.indexOf(fn);
                    if (idx >= 0) runtimeMessageListeners.splice(idx, 1);
                }
            }
        },
        offscreen: {
            createDocument: async () => {
                if (offscreenExists) return;
                await mountRealOffscreenFrame(offscreenMessageListeners);
                offscreenExists = true;
            }
        },
        storage: { local: { remove: async () => {} } },
        windows: {
            getLastFocused: (cb) => cb({ left: 0, top: 0, width: 1280, height: 800 }),
            create: (_opts, cb) => cb && cb({ id: 1 }),
            get: (_id, cb) => cb && cb({ id: 1 }),
            update: () => {}
        },
        downloads: {
            download: (opts, cb) => {
                downloadCalls.push(opts);
                const id = nextDownloadId++;
                downloadsList.set(id, { id, url: opts.url, filename: opts.filename, state: "in_progress" });
                cb(id);
            },
            search: async ({ id }) => (downloadsList.has(id) ? [downloadsList.get(id)] : []),
            cancel: async () => {},
            onChanged: { addListener: (fn) => onChangedListeners.push(fn) },
            onCreated: { addListener: () => {} }
        }
    };

    return {
        chromeMock,
        downloadCalls,
        emitDownloadChanged: async (delta) => {
            const item = downloadsList.get(delta.id);
            if (item && delta.state?.current) item.state = delta.state.current;
            for (const fn of onChangedListeners) await fn(delta);
        },
        triggerRuntimeMessage: (msg) => new Promise((resolve) => {
            for (const fn of runtimeMessageListeners) {
                const res = fn(msg, {}, resolve);
                if (res === true || res === false) break;
            }
        })
    };
}

async function bootFreshServiceWorker(env) {
    swInstanceCounter += 1;
    globalThis.chrome = env.chromeMock;
    const mod = await import(`../background.js?sw=${swInstanceCounter}`);
    lastLoadedMod = mod;
    await mod.waitForStartupRecovery();
    return mod;
}

async function waitUntil(pred, timeoutMs = 15000, msg = "Timed out") {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
        if (await pred()) return;
        await new Promise(r => setTimeout(r, 20));
    }
    throw new Error(msg);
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

async function runEarlyWakeupTest(schedulingMode) {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);

    const chunkSize = 64 * 1024;
    const total = 4 * chunkSize;
    const fileBytes = makePatternBytes(total, schedulingMode === "safa" ? 13 : 29);

    // Pre-seed chunk 1 with retryCount: 3 so one failure puts Worker 1 into an 8000ms backoff sleep
    const job = mod.createDownloadJob({
        id: `retry_wakeup_${schedulingMode}`,
        url: `https://retry.test/${schedulingMode}.bin`,
        filename: `${schedulingMode}_wakeup.bin`,
        totalBytes: total,
        validators: { etag: '"rw1"', ifRange: '"rw1"' },
        chunkSize,
        activeThreads: 2,
        schedulingMode,
        chunks: [
            { start: 0, end: chunkSize - 1, retryCount: 0 },
            { start: chunkSize, end: 2 * chunkSize - 1, retryCount: 3 },
            { start: 2 * chunkSize, end: 3 * chunkSize - 1, retryCount: 0 },
            { start: 3 * chunkSize, end: 4 * chunkSize - 1, retryCount: 0 }
        ]
    });
    job.status = "paused";
    job.isPaused = true;
    job.isDownloading = false;
    await mod.saveJobToDB(job);

    const origFetch = globalThis.fetch;
    let worker1FailedChunk = false;

    globalThis.fetch = async (url, opts) => {
        if (String(url) === job.url) {
            if (opts?.method === "HEAD") {
                return new Response(null, { status: 200, headers: { "Content-Length": String(total), "Accept-Ranges": "bytes", "ETag": '"rw1"' } });
            }
            const m = /^bytes=(\d+)-(\d+)$/.exec(opts?.headers?.Range || "");
            if (m) {
                const s = Number(m[1]);
                const e = Number(m[2]);
                if (s === 0 && e === 0) {
                    return new Response(fileBytes.slice(0, 1), { status: 206, headers: { "Content-Range": `bytes 0-0/${total}`, "Content-Length": "1", "ETag": '"rw1"' } });
                }

                // Let Worker 0 handle chunk 0 quickly, while Worker 1 hits 503 on its first chunk (enters 8000ms sleep)
                const w1 = job.activeWorkers.get(1);
                if (!worker1FailedChunk && w1?.chunk?.start === s) {
                    worker1FailedChunk = true;
                    return new Response(null, { status: 503 });
                }

                await new Promise(r => setTimeout(r, 25));
                const slice = fileBytes.slice(s, e + 1);
                return new Response(slice, {
                    status: 206,
                    headers: { "Content-Range": `bytes ${s}-${e}/${total}`, "Content-Length": String(slice.length), "ETag": '"rw1"' }
                });
            }
        }
        return origFetch(url, opts);
    };

    try {
        const t0 = performance.now();
        await mod.resumeJob(job.id);
        await waitUntil(() => env.downloadCalls.length === 1 || job.status === "error", 4000, `${schedulingMode} should export without waiting 8000ms`);
        const elapsed = performance.now() - t0;

        assert(worker1FailedChunk, "Worker 1 entered retry backoff during test");
        assertEqual(job.status, "exporting", `${schedulingMode} reached exporting cleanly`);
        assertEqual(job.activeWorkers.size, 0, "All workers cleaned up");
        assert(elapsed < 2500, `Expected completion without 8000ms backoff delay, took ${elapsed.toFixed(0)}ms`);

        const exported = new Uint8Array(await (await origFetch(env.downloadCalls[0].url)).arrayBuffer());
        assertBytesEqual(exported, fileBytes, `${schedulingMode} reconstructed bytes match`);

        await env.emitDownloadChanged({ id: job.exportDownloadId, state: { current: "complete" } });
        assertEqual(job.status, "completed", `${schedulingMode} completed cleanly`);
    } finally {
        globalThis.fetch = origFetch;
    }
}

await runTest("1. SAFA worker in 8000ms retry backoff wakes immediately when peer finishes all chunks", async () => {
    await runEarlyWakeupTest("safa");
});

await runTest("2. Fixed worker in 8000ms retry backoff wakes immediately when peer finishes all chunks", async () => {
    await runEarlyWakeupTest("fixed");
});

await runTest("3. Genuine pending chunk still waits retry backoff and is never abandoned", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);

    const chunkSize = 32 * 1024;
    const total = 2 * chunkSize;
    const fileBytes = makePatternBytes(total, 55);

    const origFetch = globalThis.fetch;
    let chunk1Attempts = 0;

    globalThis.fetch = async (url, opts) => {
        if (String(url) === "https://retry.test/genuine.bin") {
            const m = /^bytes=(\d+)-(\d+)$/.exec(opts?.headers?.Range || "");
            if (m) {
                const s = Number(m[1]);
                const e = Number(m[2]);
                if (s === chunkSize) {
                    chunk1Attempts += 1;
                    if (chunk1Attempts === 1) {
                        return new Response(null, { status: 503 });
                    }
                }
                const slice = fileBytes.slice(s, e + 1);
                return new Response(slice, {
                    status: 206,
                    headers: { "Content-Range": `bytes ${s}-${e}/${total}`, "Content-Length": String(slice.length) }
                });
            }
        }
        return origFetch(url, opts);
    };

    try {
        const t0 = performance.now();
        const job = await mod.initDownload("https://retry.test/genuine.bin", total, null, {
            filename: "genuine_retry.bin",
            schedulingMode: "safa",
            activeThreads: 1,
            chunkSize
        });

        await waitUntil(() => env.downloadCalls.length === 1 || job.status === "error", 6000, "Single-worker retry completes");
        const elapsed = performance.now() - t0;

        assertEqual(chunk1Attempts, 2, "Chunk 1 was retried once after 503");
        assert(elapsed >= 900, `Retry backoff delay (1000ms) was respected (elapsed=${elapsed.toFixed(0)}ms)`);
        assertEqual(job.status, "exporting", "Reached exporting after genuine retry");

        const exported = new Uint8Array(await (await origFetch(env.downloadCalls[0].url)).arrayBuffer());
        assertBytesEqual(exported, fileBytes, "Genuine retry output matches byte-for-byte");

        await env.emitDownloadChanged({ id: job.exportDownloadId, state: { current: "complete" } });
        assertEqual(job.status, "completed", "Completed cleanly");
    } finally {
        globalThis.fetch = origFetch;
    }
});

await runTest("4. Pause/resume and stop during active retry backoff abort sleep immediately without losing chunks", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);

    const chunkSize = 32 * 1024;
    const total = 2 * chunkSize;
    const fileBytes = makePatternBytes(total, 77);
    const origFetch = globalThis.fetch;

    let failMode = true;
    let sleepingEntered = false;

    globalThis.fetch = async (url, opts) => {
        if (String(url) === "https://retry.test/pause_stop.bin") {
            if (opts?.method === "HEAD") {
                return new Response(null, { status: 200, headers: { "Content-Length": String(total), "Accept-Ranges": "bytes", "ETag": '"rs1"' } });
            }
            const m = /^bytes=(\d+)-(\d+)$/.exec(opts?.headers?.Range || "");
            if (m) {
                const s = Number(m[1]);
                const e = Number(m[2]);
                if (s === 0 && e === 0) {
                    return new Response(fileBytes.slice(0, 1), { status: 206, headers: { "Content-Range": `bytes 0-0/${total}`, "Content-Length": "1", "ETag": '"rs1"' } });
                }
                if (failMode) {
                    sleepingEntered = true;
                    return new Response(null, { status: 503 });
                }
                const slice = fileBytes.slice(s, e + 1);
                return new Response(slice, {
                    status: 206,
                    headers: { "Content-Range": `bytes ${s}-${e}/${total}`, "Content-Length": String(slice.length), "ETag": '"rs1"' }
                });
            }
        }
        return origFetch(url, opts);
    };

    try {
        const job = mod.createDownloadJob({
            id: "pause_during_backoff",
            url: "https://retry.test/pause_stop.bin",
            filename: "pause_backoff.bin",
            totalBytes: total,
            validators: { etag: '"rs1"', ifRange: '"rs1"' },
            chunkSize,
            activeThreads: 1,
            schedulingMode: "safa",
            chunks: [
                { start: 0, end: chunkSize - 1, retryCount: 3 },
                { start: chunkSize, end: total - 1, retryCount: 0 }
            ]
        });
        job.status = "paused";
        job.isPaused = true;
        job.isDownloading = false;
        await mod.saveJobToDB(job);
        await mod.resumeJob(job.id);

        await waitUntil(() => sleepingEntered && Boolean(job.activeWorkers.get(0)?.sleepController), 3000, "Worker entered 8000ms sleep");

        const tPause = performance.now();
        await mod.pauseJob(job.id);
        const pauseMs = performance.now() - tPause;

        assertEqual(job.status, "paused", "Paused during backoff");
        assertEqual(job.activeWorkers.size, 0, "Worker cleared after pause");
        assert(pauseMs < 1000, `Pause aborted 8000ms sleep immediately (${pauseMs.toFixed(0)}ms)`);
        assertEqual(mod.collectRemainingChunks(job).length, 2, "All pending chunks preserved across pause");

        // Resume with server healthy
        failMode = false;
        await mod.resumeJob(job.id);
        await waitUntil(() => env.downloadCalls.length === 1, 6000, "Resumed download exported");
        const exported = new Uint8Array(await (await origFetch(env.downloadCalls[0].url)).arrayBuffer());
        assertBytesEqual(exported, fileBytes, "Resumed download matches byte-for-byte");
        await env.emitDownloadChanged({ id: job.exportDownloadId, state: { current: "complete" } });

        // Stop during backoff
        failMode = true;
        sleepingEntered = false;
        const jobStop = mod.createDownloadJob({
            id: "stop_during_backoff",
            url: "https://retry.test/pause_stop.bin",
            filename: "stop_backoff.bin",
            totalBytes: total,
            validators: { etag: '"rs1"', ifRange: '"rs1"' },
            chunkSize,
            activeThreads: 1,
            schedulingMode: "safa",
            chunks: [{ start: 0, end: chunkSize - 1, retryCount: 3 }]
        });
        jobStop.status = "paused";
        jobStop.isPaused = true;
        jobStop.isDownloading = false;
        await mod.saveJobToDB(jobStop);
        await mod.resumeJob(jobStop.id);
        await waitUntil(() => sleepingEntered && Boolean(jobStop.activeWorkers.get(0)?.sleepController), 3000, "Stop test worker entered sleep");

        const tStop = performance.now();
        await mod.stopJob(jobStop.id);
        const stopMs = performance.now() - tStop;
        assertEqual(jobStop.status, "stopped", "Stopped during backoff");
        assertEqual(jobStop.activeWorkers.size, 0, "Worker cleared after stop");
        assert(stopMs < 1000, `Stop aborted 8000ms sleep immediately (${stopMs.toFixed(0)}ms)`);
        assertEqual((await mod.getJobChunksFromDB(jobStop.id)).length, 0, "IDB cleaned after stop");
    } finally {
        globalThis.fetch = origFetch;
    }
});

await runTest("5. Exhausting MAX_CHUNK_RETRIES fails cleanly and preserves safaAlpha across SW restart", async () => {
    const env1 = createMockChromeEnv();
    const mod1 = await bootFreshServiceWorker(env1);

    const chunkSize = 32 * 1024;
    const total = chunkSize;
    const origFetch = globalThis.fetch;

    globalThis.fetch = async (url, opts) => {
        if (String(url) === "https://retry.test/failmax.bin") {
            if (opts?.method === "HEAD") {
                return new Response(null, { status: 200, headers: { "Content-Length": String(total), "Accept-Ranges": "bytes", "ETag": '"fm1"' } });
            }
            const m = /^bytes=(\d+)-(\d+)$/.exec(opts?.headers?.Range || "");
            if (m && Number(m[1]) === 0 && Number(m[2]) === 0) {
                return new Response(new Uint8Array([1]), { status: 206, headers: { "Content-Range": `bytes 0-0/${total}`, "Content-Length": "1", "ETag": '"fm1"' } });
            }
            return new Response(null, { status: 503 });
        }
        return origFetch(url, opts);
    };

    try {
        const job = mod1.createDownloadJob({
            id: "max_retries_job",
            url: "https://retry.test/failmax.bin",
            filename: "failmax.bin",
            totalBytes: total,
            validators: { etag: '"fm1"', ifRange: '"fm1"' },
            chunkSize,
            activeThreads: 1,
            schedulingMode: "safa",
            safaAlpha: 0.45,
            chunks: [{ start: 0, end: total - 1, retryCount: 5 }]
        });
        job.status = "paused";
        job.isPaused = true;
        job.isDownloading = false;
        await mod1.saveJobToDB(job);

        await mod1.resumeJob(job.id);
        await waitUntil(() => job.status === "error" && job.activeWorkers.size === 0, 3000, "Job transitions to error and cleans up workers when MAX_CHUNK_RETRIES exceeded");
        assertEqual(job.status, "error", "Job transitions to error when MAX_CHUNK_RETRIES exceeded");
        assertEqual(job.activeWorkers.size, 0, "No dangling workers after max retry failure");
        assert(/failed after 5 retries/i.test(job.errorMessage || ""), "Error message records retry exhaustion");

        // Verify custom safaAlpha persists in paused job across SW restart
        const pausedJob = mod1.createDownloadJob({
            id: "alpha_persist_job",
            url: "https://retry.test/alpha.bin",
            filename: "alpha.bin",
            totalBytes: 2 * chunkSize,
            chunkSize,
            activeThreads: 2,
            schedulingMode: "safa",
            safaAlpha: 0.45,
            chunks: [{ start: 0, end: chunkSize - 1, retryCount: 0 }]
        });
        pausedJob.status = "paused";
        pausedJob.isPaused = true;
        pausedJob.isDownloading = false;
        await mod1.saveJobToDB(pausedJob);

        const env2 = createMockChromeEnv();
        const mod2 = await bootFreshServiceWorker(env2);
        const restored = mod2.downloadJobs.get("alpha_persist_job");
        assert(restored, "Paused job restored");
        assertEqual(restored.safaState.alpha, 0.45, "Custom safaAlpha preserved across SW restart");

        // Verify fatal failure with clearData:true sets dataCleared=true and canRetryExport=false
        const fatalJob = mod2.createDownloadJob({
            id: "fatal_cleared_job",
            url: "https://retry.test/fatal.bin",
            filename: "fatal.bin",
            totalBytes: chunkSize,
            chunkSize,
            activeThreads: 1
        });
        await mod2.failJob(fatalJob, "Total size mismatch", null, { clearData: true });
        const fatalSnap = mod2.serializeJobSnapshot(fatalJob);
        assertEqual(fatalSnap.canRetryExport, false, "canRetryExport is false when dataCleared is true");
        const retryMsg = await env2.triggerRuntimeMessage({ action: "retryExport", downloadId: fatalJob.id });
        assertEqual(retryMsg.ok, false, "retryExport message rejects cleared job");
    } finally {
        globalThis.fetch = origFetch;
    }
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
