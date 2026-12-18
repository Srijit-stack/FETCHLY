// Prompt 6 End-to-End Suite in Real Chromium against Real Local HTTP Range Server.
// Uses real fetch(), real HTTP Range/206/200/503 responses, real IndexedDB, real Blob/ObjectURL,
// real WebCrypto SHA-256, and real Popup DOM.
// Chrome extension APIs (chrome.downloads, chrome.offscreen, chrome.runtime, chrome.windows) are mocked
// because branded Chrome 158 disables --load-extension.

window.__FRAGMENT_FLOW_MANUAL_POPUP_INIT__ = true;

const rangePort = new URLSearchParams(location.search).get("rangePort");
if (!rangePort) {
    throw new Error("Missing rangePort query parameter");
}
const RANGE_BASE = `http://127.0.0.1:${rangePort}`;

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
        if (a[i] !== b[i]) {
            throw new Error(`${msg || "Byte"} mismatch at offset ${i}: expected ${b[i]}, got ${a[i]}`);
        }
    }
}

async function sha256Hex(uint8) {
    const digest = await crypto.subtle.digest("SHA-256", uint8);
    return Array.from(new Uint8Array(digest)).map(b => b.toString(16).padStart(2, "0")).join("");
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
        <span class="swarm-dot"></span>
        <span id="swarm-status-text">P2P Swarm: Unavailable</span>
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
    const cancelledNativeIds = [];
    let nextDownloadId = options.startDownloadId || 3000;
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
            cancel: async (id) => {
                cancelledNativeIds.push(id);
                const item = downloadsList.get(id);
                if (item) item.state = "interrupted";
            },
            onChanged: { addListener: (fn) => onChangedListeners.push(fn) },
            onCreated: { addListener: (fn) => onCreatedListeners.push(fn) }
        }
    };

    return {
        chromeMock,
        downloadCalls,
        cancelledNativeIds,
        downloadsList,
        emitDownloadChanged: async (delta) => {
            const item = downloadsList.get(delta.id);
            if (item && delta.state?.current) item.state = delta.state.current;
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
        triggerBackgroundMessage: (msg) => new Promise((resolve) => {
            for (const fn of runtimeMessageListeners) {
                const res = fn(msg, {}, resolve);
                if (res === true) break;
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

async function getServerMeta() {
    return await (await fetch(`${RANGE_BASE}/__meta`)).json();
}

async function resetServerStats() {
    await fetch(`${RANGE_BASE}/__reset`);
}

async function waitUntil(pred, timeoutMs = 15000, msg = "Timed out") {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
        if (await pred()) return;
        await new Promise(r => setTimeout(r, 25));
    }
    throw new Error(msg);
}

async function verifyExportedBytes(objectUrl, expectedBytes, expectedSha) {
    const exported = new Uint8Array(await (await fetch(objectUrl)).arrayBuffer());
    assertBytesEqual(exported, expectedBytes, "Exported file bytes");
    if (expectedSha) {
        assertEqual(await sha256Hex(exported), expectedSha, "Exported file SHA-256");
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
    await resetServerStats();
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
const serverMeta = await getServerMeta();

// 1. Successful single-file parallel download (real HTTP Range server)
await runTest("E2E 1. Successful single-file parallel HTTP Range download & byte-for-byte verification", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);
    const url = `${RANGE_BASE}/files/small.bin`;
    const meta = serverMeta.files["/files/small.bin"];
    const groundTruth = new Uint8Array(await (await fetch(url)).arrayBuffer());
    await resetServerStats();

    await env.emitDownloadCreated({ id: 1, url, state: "in_progress", totalBytes: meta.size });
    await waitUntil(() => env.downloadCalls.length === 1, 10000, "Export should start");

    const job = Array.from(mod.downloadJobs.values())[0];
    assert(job, "Job created via onCreated interception");
    assertEqual(env.cancelledNativeIds.includes(1), true, "Native download cancelled after probe");
    assertEqual(job.computedSha256, meta.sha256, "Computed SHA-256 matches server file");

    const stats = (await getServerMeta()).requests;
    const rangeReqs = stats.filter(r => r.path === "/files/small.bin" && r.method === "GET" && r.status === 206);
    assert(rangeReqs.length >= 4, `Expected >= 4 parallel 206 requests, got ${rangeReqs.length}`);

    await verifyExportedBytes(env.downloadCalls[0].url, groundTruth, meta.sha256);
    await env.emitDownloadChanged({ id: job.exportDownloadId, state: { current: "complete" } });
    assertEqual(job.status, "completed", "Job completed");
    assertEqual((await mod.getJobChunksFromDB(job.id)).length, 0, "IDB cleaned up after completion");
});

// 2. Multiple concurrent downloads + Popup display
await runTest("E2E 2. Multiple concurrent real HTTP Range downloads and popup rendering", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);
    const urlA = `${RANGE_BASE}/files/concurrent_a.bin`;
    const urlB = `${RANGE_BASE}/files/concurrent_b.bin`;
    const truthA = new Uint8Array(await (await fetch(urlA)).arrayBuffer());
    const truthB = new Uint8Array(await (await fetch(urlB)).arrayBuffer());

    const probeA = await mod.probeDownloadSupport(urlA);
    const probeB = await mod.probeDownloadSupport(urlB);
    const jobA = await mod.initDownload(urlA, probeA.totalBytes, probeA.validators, { filename: "concurrent_a.bin" });
    const jobB = await mod.initDownload(urlB, probeB.totalBytes, probeB.validators, { filename: "concurrent_b.bin" });

    createPopupRoot();
    const popup = initPopup(document);
    await popup.initialSyncPromise;
    assertEqual(document.querySelectorAll(".download-card").length, 2, "Popup shows both concurrent downloads");

    await waitUntil(() => env.downloadCalls.length === 2, 12000, "Both exports initiated");
    const callA = env.downloadCalls.find(c => c.filename === "concurrent_a.bin");
    const callB = env.downloadCalls.find(c => c.filename === "concurrent_b.bin");
    await verifyExportedBytes(callA.url, truthA, serverMeta.files["/files/concurrent_a.bin"].sha256);
    await verifyExportedBytes(callB.url, truthB, serverMeta.files["/files/concurrent_b.bin"].sha256);

    await env.emitDownloadChanged({ id: jobA.exportDownloadId, state: { current: "complete" } });
    await env.emitDownloadChanged({ id: jobB.exportDownloadId, state: { current: "complete" } });
    assertEqual(jobA.status, "completed", "Job A completed");
    assertEqual(jobB.status, "completed", "Job B completed");
    popup.destroy();
});

// 3. Pause and resume against real slow HTTP Range stream
await runTest("E2E 3. Pause and resume mid-download over real HTTP Range stream", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);
    const url = `${RANGE_BASE}/files/slow.bin`;
    const truth = new Uint8Array(await (await fetch(url)).arrayBuffer());

    const probe = await mod.probeDownloadSupport(url);
    const job = await mod.initDownload(url, probe.totalBytes, probe.validators, { filename: "slow_stream.bin" });

    await new Promise(r => setTimeout(r, 80));
    await mod.pauseJob(job.id);
    assertEqual(job.status, "paused", "Job paused mid-transfer");

    await mod.resumeJob(job.id);
    await waitUntil(() => env.downloadCalls.length === 1, 15000, "Resumed download exported");
    await verifyExportedBytes(env.downloadCalls[0].url, truth, serverMeta.files["/files/slow.bin"].sha256);
    await env.emitDownloadChanged({ id: job.exportDownloadId, state: { current: "complete" } });
    assertEqual(job.status, "completed", "Resumed job completed");
});

// 4. Stop and cleanup
await runTest("E2E 4. Stop aborts active HTTP workers and cleans up IndexedDB", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);
    const url = `${RANGE_BASE}/files/slow.bin`;
    const probe = await mod.probeDownloadSupport(url);
    const job = await mod.initDownload(url, probe.totalBytes, probe.validators, { filename: "stop_me.bin" });

    await new Promise(r => setTimeout(r, 60));
    await mod.stopJob(job.id);
    assertEqual(job.status, "stopped", "Job stopped");
    assertEqual((await mod.getJobChunksFromDB(job.id)).length, 0, "IDB chunks cleaned up");
    assertEqual((await mod.getAllJobsFromDB()).length, 0, "IDB job cleaned up");
    assertEqual(env.downloadCalls.length, 0, "No export on stopped job");
});

// 5. Failed chunk retry (HTTP 503 + truncated body -> retries -> succeeds)
await runTest("E2E 5. Retries failed 503 and truncated chunk responses and completes byte-for-byte", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);
    const url = `${RANGE_BASE}/files/flaky.bin`;
    const truth = new Uint8Array(await (await fetch(url)).arrayBuffer());
    await resetServerStats();

    const probe = await mod.probeDownloadSupport(url);
    const job = await mod.initDownload(url, probe.totalBytes, probe.validators, { filename: "flaky_retry.bin" });

    await waitUntil(() => env.downloadCalls.length === 1 || job.status === "error", 15000, "Flaky download finished");
    assertEqual(job.status, "exporting", "Flaky download recovered via retries");
    await verifyExportedBytes(env.downloadCalls[0].url, truth, serverMeta.files["/files/flaky.bin"].sha256);
    await env.emitDownloadChanged({ id: job.exportDownloadId, state: { current: "complete" } });
    assertEqual(job.status, "completed", "Completed after retry recovery");
});

// 6. Interrupted download recovery after service-worker restart
await runTest("E2E 6. Recovers interrupted download after service-worker restart and completes byte-for-byte", async () => {
    const env1 = createMockChromeEnv();
    const mod1 = await bootFreshServiceWorker(env1);
    const url = `${RANGE_BASE}/files/slow.bin`;
    const truth = new Uint8Array(await (await fetch(url)).arrayBuffer());

    const probe = await mod1.probeDownloadSupport(url);
    const job1 = await mod1.initDownload(url, probe.totalBytes, probe.validators, { filename: "recover_sw.bin" });
    await new Promise(r => setTimeout(r, 120));
    // Simulate abrupt SW isolate termination: advance generation so mod1 writes no error state to IDB, then abort in-flight sockets
    job1.workerPoolGeneration += 1;
    for (const w of job1.activeWorkers.values()) w.controller.abort();
    await new Promise(r => setTimeout(r, 40));
    mod1.resetDatabaseConnection();

    // Boot fresh SW instance against persisted IndexedDB
    const env2 = createMockChromeEnv();
    const mod2 = await bootFreshServiceWorker(env2);
    const job2 = mod2.downloadJobs.get(job1.id);
    assert(job2, "Interrupted job restored after SW restart");

    await waitUntil(() => env2.downloadCalls.length === 1, 15000, "Recovered job finished downloading and exporting");
    await verifyExportedBytes(env2.downloadCalls[0].url, truth, serverMeta.files["/files/slow.bin"].sha256);
    await env2.emitDownloadChanged({ id: job2.exportDownloadId, state: { current: "complete" } });
    assertEqual(job2.status, "completed", "Recovered job completed");
});

// 7. Interrupted export and retry
await runTest("E2E 7. Interrupted export preserves IDB and completes on retryExport", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);
    const url = `${RANGE_BASE}/files/small.bin`;
    const truth = new Uint8Array(await (await fetch(url)).arrayBuffer());

    const probe = await mod.probeDownloadSupport(url);
    const job = await mod.initDownload(url, probe.totalBytes, probe.validators, { filename: "retry_export.bin" });
    await waitUntil(() => env.downloadCalls.length === 1, 10000, "Initial export started");

    await env.emitDownloadChanged({ id: job.exportDownloadId, state: { current: "interrupted" }, error: { current: "USER_CANCELED" } });
    assertEqual(job.status, "error", "Interrupted export sets error");
    assert((await mod.getJobChunksFromDB(job.id)).length > 0, "Chunks retained after export interruption");

    const retryRes = await env.triggerBackgroundMessage({ action: "retryExport", downloadId: job.id });
    assertEqual(retryRes.ok, true, "retryExport succeeded");
    await waitUntil(() => env.downloadCalls.length === 2, 5000, "Second export initiated");
    await verifyExportedBytes(env.downloadCalls[1].url, truth, serverMeta.files["/files/small.bin"].sha256);

    await env.emitDownloadChanged({ id: job.exportDownloadId, state: { current: "complete" } });
    assertEqual(job.status, "completed", "Retried export completed");
    assertEqual((await mod.getJobChunksFromDB(job.id)).length, 0, "IDB cleaned after completion");
});

// 8. Incorrect Range response rejection
await runTest("E2E 8. Rejects inconsistent Content-Range / mutated ETag responses without exporting", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);
    const url = `${RANGE_BASE}/files/badrange.bin`;

    const probe = await mod.probeDownloadSupport(url);
    assertEqual(probe.supported, true, "Probe passed before bad chunk response");
    const job = await mod.initDownload(url, probe.totalBytes, probe.validators, { filename: "badrange.bin" });

    await waitUntil(() => job.status === "error", 5000, "Bad range response should fail job");
    assertEqual(env.downloadCalls.length, 0, "Corrupt Range response never exported");
    assert(/ETag|size mismatch/i.test(job.errorMessage), "Error explains Range/ETag mismatch");
});

// 9. Server without Range support falling back safely
await runTest("E2E 9. Server without Range support preserves native Chrome download", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);
    const url = `${RANGE_BASE}/files/norange.bin`;

    await env.emitDownloadCreated({ id: 99, url, state: "in_progress", totalBytes: 65536 });
    await new Promise(r => setTimeout(r, 150));

    assertEqual(env.cancelledNativeIds.length, 0, "Native download NOT cancelled when Range unsupported");
    assertEqual(mod.downloadJobs.size, 0, "No chunked job created for unsupported server");
});

// 10. Large-file (12 MB) reconstruction and SHA-256 verification without Base64
await runTest("E2E 10. 12 MB HTTP Range download, no Base64, streaming SHA-256 verified byte-for-byte", async () => {
    const origReadAsDataURL = FileReader.prototype.readAsDataURL;
    let base64Used = false;
    FileReader.prototype.readAsDataURL = function () {
        base64Used = true;
        throw new Error("Base64 forbidden");
    };

    try {
        const env = createMockChromeEnv();
        const mod = await bootFreshServiceWorker(env);
        const url = `${RANGE_BASE}/files/large.bin`;
        const meta = serverMeta.files["/files/large.bin"];
        const truth = new Uint8Array(await (await fetch(url)).arrayBuffer());

        const probe = await mod.probeDownloadSupport(url);
        const job = await mod.initDownload(url, probe.totalBytes, probe.validators, {
            filename: "large_12mb.bin",
            expectedSha256: meta.sha256
        });

        await waitUntil(() => env.downloadCalls.length === 1, 20000, "12 MB download exported");
        assertEqual(base64Used, false, "FileReader.readAsDataURL never called");
        assertEqual(job.computedSha256, meta.sha256, "12 MB SHA-256 matched");
        assertEqual(job.integrityStatus, "verified_checksum", "Trusted checksum verified");

        await verifyExportedBytes(env.downloadCalls[0].url, truth, meta.sha256);
        await env.emitDownloadChanged({ id: job.exportDownloadId, state: { current: "complete" } });
        assertEqual(job.status, "completed", "12 MB download completed");
    } finally {
        FileReader.prototype.readAsDataURL = origReadAsDataURL;
    }
});

// 11. Zero-byte reconstruction/export
await runTest("E2E 11. Zero-byte file reconstruction/export and empty.txt probe safety", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);
    const url = `${RANGE_BASE}/files/empty.txt`;

    // Interception probe rejects 0-byte Content-Length safely
    const probe = await mod.probeDownloadSupport(url);
    assertEqual(probe.supported, false, "0-byte URL not intercepted as Range download");

    // Direct 0-byte reconstruction/export succeeds
    const job = await mod.initDownload(url, 0, null, { filename: "empty.txt", mimeType: "text/plain" });
    await waitUntil(() => env.downloadCalls.length === 1, 5000, "0-byte export started");
    assertEqual(job.computedSha256, serverMeta.files["/files/empty.txt"].sha256, "Empty SHA-256 matches");
    await verifyExportedBytes(env.downloadCalls[0].url, new Uint8Array(0), serverMeta.files["/files/empty.txt"].sha256);
    await env.emitDownloadChanged({ id: job.exportDownloadId, state: { current: "complete" } });
    assertEqual(job.status, "completed", "0-byte job completed");
});

// 12, 13, 14. Popup reopening sync, duplicate export prevention, and Swarm isolation
await runTest("E2E 12-14. Popup reopening sync, duplicate export prevention, and Swarm isolation", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);
    const url = `${RANGE_BASE}/files/small.bin`;
    const probe = await mod.probeDownloadSupport(url);
    const job = await mod.initDownload(url, probe.totalBytes, probe.validators, { filename: "popup_sync.bin" });

    createPopupRoot();
    const popup1 = initPopup(document);
    await popup1.initialSyncPromise;
    assert(/unavailable/i.test(document.getElementById("swarm-status-text").textContent), "Swarm unavailable shown");
    assertEqual(document.querySelectorAll(".download-card").length, 1, "Popup1 renders card");
    popup1.destroy();

    await waitUntil(() => env.downloadCalls.length === 1, 10000, "Export started");
    // Attempt duplicate exports while exporting
    await Promise.all([
        mod.mergeChunks(job),
        env.triggerBackgroundMessage({ action: "retryExport", downloadId: job.id })
    ]);
    assertEqual(env.downloadCalls.length, 1, "Duplicate export prevented");

    // Reopen popup while exporting
    createPopupRoot();
    const popup2 = initPopup(document);
    await popup2.initialSyncPromise;
    assertEqual(document.querySelector('[data-download-id="' + job.id + '"] .status-badge').textContent, "Exporting...", "Reopened popup synced Exporting state");

    await env.emitDownloadChanged({ id: job.exportDownloadId, state: { current: "complete" } });
    await new Promise(r => setTimeout(r, 20));
    assertEqual(document.querySelector('[data-download-id="' + job.id + '"] .status-badge').textContent, "Completed", "Popup updated to Completed");
    popup2.destroy();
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
