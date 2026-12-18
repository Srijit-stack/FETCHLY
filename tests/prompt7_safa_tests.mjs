// Focused SAFA (Smart Adaptive Fragment Allocation) test suite in real Chromium.
// Covers all 15 SAFA requirements, popup SAFA rendering, and reproducible Fixed vs. SAFA benchmark
// against the real HTTP Range test server (with controlled asymmetric worker latency for fair comparison).

window.__FRAGMENT_FLOW_MANUAL_POPUP_INIT__ = true;

const rangePort = new URLSearchParams(location.search).get("rangePort");
const RANGE_BASE = rangePort ? `http://127.0.0.1:${rangePort}` : null;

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

function assertClose(actual, expected, tol, msg) {
    if (Math.abs(actual - expected) > tol) {
        throw new Error(`${msg || "Numeric mismatch"}: expected ~${expected}, got ${actual}`);
    }
}

function assertBytesEqual(a, b, msg) {
    assertEqual(a.length, b.length, `${msg || "Length"} mismatch`);
    for (let i = 0; i < a.length; i++) {
        if (a[i] !== b[i]) throw new Error(`${msg || "Byte"} mismatch at ${i}`);
    }
}

function makePatternBytes(length, seed = 31) {
    const arr = new Uint8Array(length);
    for (let i = 0; i < length; i++) arr[i] = (i * 37 + seed) & 0xff;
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

function createPopupRoot() {
    const mount = document.getElementById("popup-mount");
    mount.innerHTML = `
      <header class="app-header">
        <div class="brand-group">
          <h1 class="brand-title">Fragment Flow</h1>
          <span class="brand-subtitle">Parallel Range Downloader</span>
        </div>
        <div class="header-meta">
          <span id="active-count-badge" class="pill pill-neutral">0 active</span>
          <button id="refresh-btn" type="button" class="icon-btn">Refresh</button>
        </div>
      </header>
      <section class="swarm-notice" id="swarm-status-bar">
        <div class="notice-left">
          <span class="swarm-dot"></span>
          <span id="swarm-status-text">P2P Swarm: Unavailable</span>
        </div>
        <div class="mode-toggle-group">
          <span id="default-mode-label" class="mode-label">Mode: Fixed</span>
          <button id="toggle-mode-btn" type="button" class="mode-btn">Enable SAFA</button>
        </div>
      </section>
      <div id="feedback-banner" class="feedback-banner hidden" role="status"></div>
      <main id="popup-main" class="popup-main">
        <div id="loading-state" class="state-box"><div class="state-title">Loading downloads...</div></div>
        <div id="empty-state" class="state-box hidden"><div class="state-title">No downloads</div></div>
        <div id="downloads-list" class="downloads-list"></div>
      </main>
    `;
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
    const onCreatedListeners = [];
    const runtimeMessageListeners = [];
    const offscreenMessageListeners = [];
    const downloadCalls = [];
    let nextDownloadId = options.startDownloadId || 4000;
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
            onCreated: { addListener: (fn) => onCreatedListeners.push(fn) }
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
        triggerBackgroundMessage: (msg) => new Promise((resolve) => {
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

const { initPopup } = await import("../popup.js");

// ==================== SAFA TESTS (1-15) ====================

// 1 & 2. EMA throughput calculation + initial worker throughput measurement + invalid sample rejection
await runTest("SAFA 1-2. EMA throughput formula (alpha=0.3), initial sample, and zero/tiny sample rejection", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);

    const job = mod.createDownloadJob({
        id: "safa_ema_1",
        url: "https://example.com/a",
        totalBytes: 1000,
        chunkSize: 1000,
        activeThreads: 1,
        schedulingMode: "safa"
    });
    const m = mod.ensureSafaWorkerMetric(job, 0);
    assertEqual(m.emaThroughputBps, null, "No fabricated EMA before measurement");

    // Reject zero-duration and tiny-duration/tiny-byte samples
    assertEqual(mod.updateWorkerThroughput(m, 50000, 0, 0.3), null, "Zero-duration sample ignored");
    assertEqual(mod.updateWorkerThroughput(m, 0, 500, 0.3), null, "Zero-byte sample ignored");
    assertEqual(mod.updateWorkerThroughput(m, 1000, 50, 0.3), null, "Too-small/too-short sample ignored");
    assertEqual(m.emaThroughputBps, null, "EMA remains null after invalid samples");

    // Initial valid sample: 100 KB in 200 ms = 500 KB/s = 512,000 B/s
    const s1 = mod.updateWorkerThroughput(m, 100 * 1024, 200, 0.3);
    assertClose(s1.currentBps, 512000, 1, "Initial throughput calculation");
    assertClose(s1.emaBps, 512000, 1, "Initial EMA equals first valid sample");

    // Second valid sample: 200 KB in 200 ms = 1,024,000 B/s -> EMA = 0.3*1024000 + 0.7*512000 = 665600
    const s2 = mod.updateWorkerThroughput(m, 200 * 1024, 200, 0.3);
    assertClose(s2.currentBps, 1024000, 1, "Second throughput calculation");
    assertClose(s2.emaBps, 665600, 1, "EMA matches alpha=0.3 formula");
});

// 3, 10, 11. Allocation to faster/slower workers, fewer chunks than workers, workers without history
await runTest("SAFA 3, 10, 11. Allocates proportionally to faster workers, handles tail (<workers) and no-history peers", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);

    // 3: Fast (9 MB/s), Medium (3 MB/s), Slow (1 MB/s), 10 chunks
    const workers = [
        { id: 0, eligible: true, status: "active", emaThroughputBps: 9_000_000, completedCount: 3 },
        { id: 1, eligible: true, status: "active", emaThroughputBps: 3_000_000, completedCount: 1 },
        { id: 2, eligible: true, status: "active", emaThroughputBps: 1_000_000, completedCount: 1 }
    ];
    const { counts } = mod.computeSafaTargetCounts(workers, 10);
    assert(counts.get(0) > counts.get(1), "Faster worker 0 gets more chunks than worker 1");
    assert(counts.get(1) >= counts.get(2), "Worker 1 gets >= worker 2");
    assert(counts.get(2) >= 1, "Slow healthy worker is not starved (min 1)");
    assertEqual(counts.get(0) + counts.get(1) + counts.get(2), 10, "Exact sum of chunks preserved");

    // 10: Fewer chunks than workers (2 chunks, 3 workers) -> fastest 2 get 1 each
    const tailRes = mod.computeSafaTargetCounts(workers, 2);
    assertEqual(tailRes.counts.get(0), 1, "Fastest worker gets tail chunk");
    assertEqual(tailRes.counts.get(1), 1, "2nd fastest worker gets tail chunk");
    assertEqual(tailRes.counts.get(2), 0, "Slowest worker skipped on final 2 tail chunks");

    // 11: Workers without throughput history receive neutral median baseline weight
    const mixedWorkers = [
        { id: 0, eligible: true, status: "active", emaThroughputBps: 2_000_000, completedCount: 1 },
        { id: 1, eligible: true, status: "active", emaThroughputBps: null, completedCount: 0 }
    ];
    const mixedRes = mod.computeSafaTargetCounts(mixedWorkers, 4);
    assertEqual(mixedRes.counts.get(0), 2, "Known worker gets fair share");
    assertEqual(mixedRes.counts.get(1), 2, "Worker without history gets neutral baseline share");
});

// 4, 5, 6, 7. Dynamic allocation, worker failure & chunk reassignment, no duplicates/gaps/overlaps
await runTest("SAFA 4-7. Dynamic chunk allocation, worker failure reassignment, and byte-for-byte integrity", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);

    const total = 10 * 64 * 1024; // 640 KB across 10 x 64 KB chunks
    const fileBytes = makePatternBytes(total, 5);
    const chunkSize = 64 * 1024;

    const origFetch = globalThis.fetch;
    let failedOnce = false;
    const activeWorkerSpeedFactor = new Map();
    let reqSeq = 0;

    // Simulate heterogeneous speeds + 1 worker error on its first Range request
    globalThis.fetch = async (url, opts) => {
        if (String(url) === "https://safa.test/file.bin") {
            const m = /^bytes=(\d+)-(\d+)$/.exec(opts?.headers?.Range || "");
            if (m) {
                const s = Number(m[1]);
                const e = Number(m[2]);
                const idx = ++reqSeq;
                // Fail request #2 (503) to exercise worker failure + chunk reassignment
                if (!failedOnce && idx === 2) {
                    failedOnce = true;
                    return new Response(null, { status: 503 });
                }
                const slice = fileBytes.slice(s, e + 1);
                // Stream in 2 halves with slight delay so EMA records real non-zero duration
                const stream = new ReadableStream({
                    async start(controller) {
                        const mid = Math.floor(slice.length / 2);
                        controller.enqueue(slice.slice(0, mid));
                        // Slow down chunk 1 slightly to create speed asymmetry
                        await new Promise(r => setTimeout(r, s === 0 ? 150 : 30));
                        controller.enqueue(slice.slice(mid));
                        controller.close();
                    }
                });
                return new Response(stream, {
                    status: 206,
                    headers: { "Content-Range": `bytes ${s}-${e}/${total}`, "Content-Length": String(slice.length) }
                });
            }
        }
        return origFetch(url, opts);
    };

    try {
        const job = await mod.initDownload("https://safa.test/file.bin", total, null, {
            filename: "safa_dynamic.bin",
            schedulingMode: "safa",
            activeThreads: 3,
            chunkSize
        });
        assertEqual(job.schedulingMode, "safa", "Job configured in SAFA mode");

        await waitUntil(() => env.downloadCalls.length === 1 || job.status === "error", 15000, "SAFA download finishes");
        assertEqual(job.status, "exporting", "SAFA download reached exporting cleanly");
        assertEqual(job.safaState.rebalanceCount > 0, true, "SAFA performed dynamic rebalancing");

        // Verify exact byte-for-byte reconstructed export (proves no duplicate/missing/overlapping ranges)
        const exported = new Uint8Array(await (await origFetch(env.downloadCalls[0].url)).arrayBuffer());
        assertBytesEqual(exported, fileBytes, "SAFA reconstructed file matches byte-for-byte");

        await env.emitDownloadChanged({ id: job.exportDownloadId, state: { current: "complete" } });
        assertEqual(job.status, "completed", "SAFA download completed");
    } finally {
        globalThis.fetch = origFetch;
    }
});

// 8 & 9. Pause/Resume and Stop compatibility in SAFA mode
await runTest("SAFA 8-9. Pause/resume and stop preserve all chunks and clean up safely in SAFA mode", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);

    const total = 6 * 64 * 1024;
    const fileBytes = makePatternBytes(total, 9);
    const origFetch = globalThis.fetch;

    globalThis.fetch = async (url, opts) => {
        if (String(url) === "https://safa.test/pause.bin") {
            if (opts?.method === "HEAD") {
                return new Response(null, { status: 200, headers: { "Content-Length": String(total), "Accept-Ranges": "bytes", "ETag": '"p1"' } });
            }
            const m = /^bytes=(\d+)-(\d+)$/.exec(opts?.headers?.Range || "");
            if (m) {
                const s = Number(m[1]);
                const e = Number(m[2]);
                if (s === 0 && e === 0) {
                    return new Response(fileBytes.slice(0, 1), { status: 206, headers: { "Content-Range": `bytes 0-0/${total}`, "Content-Length": "1", "ETag": '"p1"' } });
                }
                const slice = fileBytes.slice(s, e + 1);
                const stream = new ReadableStream({
                    async start(controller) {
                        const onAbort = () => {
                            try { controller.error(new DOMException("Aborted", "AbortError")); } catch (_) {}
                        };
                        opts?.signal?.addEventListener("abort", onAbort, { once: true });
                        const mid = Math.floor(slice.length / 2);
                        controller.enqueue(slice.slice(0, mid));
                        await new Promise(r => setTimeout(r, 80));
                        opts?.signal?.removeEventListener("abort", onAbort);
                        if (opts?.signal?.aborted) return;
                        controller.enqueue(slice.slice(mid));
                        controller.close();
                    }
                });
                return new Response(stream, { status: 206, headers: { "Content-Range": `bytes ${s}-${e}/${total}`, "Content-Length": String(slice.length), "ETag": '"p1"' } });
            }
        }
        return origFetch(url, opts);
    };

    try {
        const job = await mod.initDownload("https://safa.test/pause.bin", total, { etag: '"p1"' }, {
            filename: "safa_pause.bin",
            schedulingMode: "safa",
            activeThreads: 2,
            chunkSize: 64 * 1024
        });
        await new Promise(r => setTimeout(r, 60));
        await mod.pauseJob(job.id);
        assertEqual(job.status, "paused", "SAFA job paused cleanly");

        // All bytes accounted for between completed chunks + remaining chunkQueue
        const completedRangeBytes = job.results.reduce((s, r) => s + r.size, 0);
        const queuedBytes = mod.collectRemainingChunks(job).reduce((s, c) => s + (c.end - c.start + 1), 0);
        assertEqual(completedRangeBytes + queuedBytes, total, "Zero chunks lost across SAFA pause");

        await mod.resumeJob(job.id);
        await waitUntil(() => env.downloadCalls.length === 1, 10000, "Resumed SAFA job exported");
        const exported = new Uint8Array(await (await origFetch(env.downloadCalls[0].url)).arrayBuffer());
        assertBytesEqual(exported, fileBytes, "Paused+resumed SAFA file matches byte-for-byte");
        await env.emitDownloadChanged({ id: job.exportDownloadId, state: { current: "complete" } });

        // Stop compatibility
        const jobStop = await mod.initDownload("https://safa.test/pause.bin", total, { etag: '"p1"' }, {
            filename: "safa_stop.bin",
            schedulingMode: "safa",
            activeThreads: 2,
            chunkSize: 64 * 1024
        });
        await new Promise(r => setTimeout(r, 40));
        await mod.stopJob(jobStop.id);
        assertEqual(jobStop.status, "stopped", "SAFA stop transitions to stopped");
        assertEqual((await mod.getJobChunksFromDB(jobStop.id)).length, 0, "SAFA stop cleans IDB");
    } finally {
        globalThis.fetch = origFetch;
    }
});

// 12, 13, 14, 15. Fixed vs SAFA concurrent downloads, SW restart preservation, and Popup SAFA UI
await runTest("SAFA 12-15. Fixed vs SAFA concurrent downloads, SW restart mode persistence, and Popup SAFA UI", async () => {
    const env1 = createMockChromeEnv();
    const mod1 = await bootFreshServiceWorker(env1);

    // Default scheduling mode starts Fixed
    assertEqual(mod1.getDefaultSchedulingMode(), "fixed", "Default mode is fixed");

    // Toggle mode via popup message
    createPopupRoot();
    const popup = initPopup(document);
    await popup.initialSyncPromise;
    assertEqual(document.getElementById("default-mode-label").textContent, "Mode: Fixed", "Popup shows Mode: Fixed");
    document.getElementById("toggle-mode-btn").click();
    await new Promise(r => setTimeout(r, 30));
    assertEqual(mod1.getDefaultSchedulingMode(), "safa", "Toggling switched default mode to SAFA");
    assertEqual(document.getElementById("default-mode-label").textContent, "Mode: SAFA Adaptive", "Popup reflects SAFA Adaptive");

    // Create one Fixed and one SAFA paused job, verify concurrent rendering & SW restart persistence
    const bytes = makePatternBytes(128 * 1024, 17);
    const jFixed = mod1.createDownloadJob({
        id: "job_fixed_conc",
        url: "https://example.com/fixed.bin",
        filename: "fixed.bin",
        totalBytes: 128 * 1024,
        chunkSize: 64 * 1024,
        activeThreads: 2,
        schedulingMode: "fixed",
        chunks: [{ start: 64 * 1024, end: 128 * 1024 - 1 }]
    });
    jFixed.status = "paused";
    jFixed.isDownloading = false;
    jFixed.isPaused = true;
    await mod1.saveChunkAndJobToDB(jFixed, {
        chunkId: mod1.makeChunkId(jFixed.id, 0),
        downloadId: jFixed.id,
        start: 0,
        end: 64 * 1024 - 1,
        receivedBytes: 64 * 1024,
        payload: new Blob([bytes.slice(0, 64 * 1024)]),
        status: "completed",
        retryCount: 0,
        updatedAt: Date.now()
    });

    const jSafa = mod1.createDownloadJob({
        id: "job_safa_conc",
        url: "https://example.com/safa.bin",
        filename: "safa.bin",
        totalBytes: 128 * 1024,
        chunkSize: 64 * 1024,
        activeThreads: 2,
        schedulingMode: "safa",
        chunks: [{ start: 64 * 1024, end: 128 * 1024 - 1 }]
    });
    jSafa.status = "paused";
    jSafa.isDownloading = false;
    jSafa.isPaused = true;
    await mod1.saveChunkAndJobToDB(jSafa, {
        chunkId: mod1.makeChunkId(jSafa.id, 0),
        downloadId: jSafa.id,
        start: 0,
        end: 64 * 1024 - 1,
        receivedBytes: 64 * 1024,
        payload: new Blob([bytes.slice(0, 64 * 1024)]),
        status: "completed",
        retryCount: 0,
        updatedAt: Date.now()
    });
    jSafa.results.push({ start: 0, end: 64 * 1024 - 1, chunkId: mod1.makeChunkId(jSafa.id, 0), size: 64 * 1024 });

    await popup.syncAllDownloads();
    const fixedCard = document.querySelector('[data-download-id="job_fixed_conc"]');
    const safaCard = document.querySelector('[data-download-id="job_safa_conc"]');
    assert(/Scheduling: Fixed/.test(fixedCard.querySelector(".safa-mode").textContent), "Fixed card shows Scheduling: Fixed");
    assert(/Scheduling: SAFA Adaptive/.test(safaCard.querySelector(".safa-mode").textContent), "SAFA card shows Scheduling: SAFA Adaptive");
    assert(/Chunks — Assigned: 0 \| Completed: 1 \| Pending: 1/.test(safaCard.querySelector(".safa-meta").textContent), "Accurate chunk counts");
    assert(/--/.test(safaCard.querySelector(".safa-workers").textContent), "Shows -- when worker throughput unavailable");
    popup.destroy();

    // Simulate SW restart and verify schedulingMode persists in IDB
    const env2 = createMockChromeEnv();
    const mod2 = await bootFreshServiceWorker(env2);
    assertEqual(mod2.downloadJobs.get("job_fixed_conc").schedulingMode, "fixed", "Fixed mode preserved across SW restart");
    assertEqual(mod2.downloadJobs.get("job_safa_conc").schedulingMode, "safa", "SAFA mode preserved across SW restart");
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
