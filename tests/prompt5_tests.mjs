// Real Chromium test suite for Fragment Flow Prompt 5 (Multi-Download Popup UI + Swarm Isolation).
// Uses real DOM rendering, IndexedDB, Blob, URL.createObjectURL, WebCrypto, and fetch,
// while mocking Chrome Extension APIs (chrome.downloads, chrome.offscreen, chrome.runtime, chrome.windows).

window.__FRAGMENT_FLOW_MANUAL_POPUP_INIT__ = true;

const results = [];
let swInstanceCounter = 0;
let lastLoadedMod = null;
let activeOffscreenIframe = null;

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

function makePatternBytes(length, seed = 19) {
    const arr = new Uint8Array(length);
    for (let i = 0; i < length; i++) {
        arr[i] = (i * 29 + seed) & 0xff;
    }
    return arr;
}

function createPopupRoot(doc = document) {
    const mount = doc.getElementById("popup-mount");
    mount.innerHTML = `
      <header class="app-header">
        <div class="brand-group">
          <h1 class="brand-title">Fragment Flow</h1>
          <span class="brand-subtitle">Parallel Range Downloader</span>
        </div>
        <div class="header-meta">
          <span id="active-count-badge" class="pill pill-neutral">0 active</span>
          <button id="refresh-btn" type="button" class="icon-btn" aria-label="Refresh download list">Refresh</button>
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
    return mount;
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
        s.onerror = () => reject(new Error("Failed to load offscreen.js"));
        iframe.contentDocument.head.appendChild(s);
    });
}

function createMockChromeEnv(options = {}) {
    const downloadsList = new Map();
    const onChangedListeners = [];
    const onCreatedListeners = [];
    const runtimeMessageListeners = [];
    const offscreenMessageListeners = [];
    const sentMessages = [];
    const downloadCalls = [];
    let nextDownloadId = options.startDownloadId || 2000;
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
                sentMessages.push(msg);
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

                // Route runtime messages to all non-offscreen listeners (background + popup)
                const deliver = () => {
                    for (const listener of runtimeMessageListeners) {
                        let asyncResp = false;
                        try {
                            asyncResp = listener(msg, {}, (resp) => {
                                chromeMock.runtime.lastError = null;
                                if (cb) cb(resp);
                            });
                        } catch (err) {
                            if (cb) cb({ ok: false, error: err?.message });
                        }
                        if (asyncResp === true) break;
                    }
                };
                if (cb) {
                    if (options.delayMessageMs) {
                        setTimeout(deliver, options.delayMessageMs);
                    } else {
                        deliver();
                    }
                    return;
                }
                deliver();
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
        storage: {
            local: { remove: async () => {} }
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
        sentMessages,
        emitDownloadChanged: async (delta) => {
            const item = downloadsList.get(delta.id);
            if (item && delta.state?.current) item.state = delta.state.current;
            for (const fn of onChangedListeners) {
                await fn(delta);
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

async function persistJobAndChunks(mod, job, chunkSpecs) {
    await mod.saveJobToDB(job);
    const db = await mod.openFragmentDB();
    for (const spec of chunkSpecs) {
        const blob = spec.payload instanceof Blob ? spec.payload : new Blob([spec.payload]);
        const rec = {
            chunkId: spec.chunkId ?? mod.makeChunkId(job.id, spec.start),
            downloadId: job.id,
            start: spec.start,
            end: spec.end,
            receivedBytes: blob.size,
            payload: blob,
            status: "completed",
            retryCount: 0,
            updatedAt: Date.now()
        };
        await new Promise((resolve, reject) => {
            const tx = db.transaction(["downloadChunks"], "readwrite");
            tx.objectStore("downloadChunks").put(rec);
            tx.oncomplete = () => resolve();
            tx.onerror = () => reject(tx.error);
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

const { initPopup } = await import("../popup.js");

// ==================== PROMPT 5 TEST CASES ====================

// 1. Popup loading with no downloads (loading -> empty state + swarm unavailable)
await runTest("1. Popup loading state transitions to empty state with Swarm marked unavailable", async () => {
    const env = createMockChromeEnv({ delayMessageMs: 25 });
    await bootFreshServiceWorker(env);
    createPopupRoot();

    const popup = initPopup(document);
    assertEqual(document.getElementById("loading-state").classList.contains("hidden"), false, "Loading state visible initially");
    assertEqual(document.getElementById("empty-state").classList.contains("hidden"), true, "Empty state hidden while loading");

    await popup.initialSyncPromise;
    assertEqual(document.getElementById("loading-state").classList.contains("hidden"), true, "Loading state hidden after sync");
    assertEqual(document.getElementById("empty-state").classList.contains("hidden"), false, "Empty state shown when no downloads");
    assertEqual(document.getElementById("active-count-badge").textContent, "0 active", "Badge shows 0 active");
    assert(/unavailable/i.test(document.getElementById("swarm-status-text").textContent), "Clearly indicates Swarm is unavailable");
    popup.destroy();
});

// 2 & 3. Displaying multiple downloads + accurate progress, speed, ETA, workers, and status rendering
await runTest("2 & 3. Displays multiple download cards with accurate progress, speed, ETA, workers, and no fake stats", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);

    const jDl = mod.createDownloadJob({
        id: "job_p5_dl",
        url: "https://example.com/a.iso",
        filename: "ubuntu.iso",
        totalBytes: 10 * 1024 * 1024,
        chunkSize: 2 * 1024 * 1024,
        activeThreads: 4,
        chunks: [{ start: 5 * 1024 * 1024, end: 10 * 1024 * 1024 - 1 }]
    });
    jDl.completedBytes = 5 * 1024 * 1024;
    jDl.sessionDownloadedBytes = 2 * 1024 * 1024;
    jDl.startTime = Date.now() - 2000; // 1 MB/s
    jDl.activeWorkers.set(0, { downloaded: 0 });
    jDl.activeWorkers.set(1, { downloaded: 0 });

    const jPaused = mod.createDownloadJob({
        id: "job_p5_paused",
        url: "https://example.com/b.zip",
        filename: "archive.zip",
        totalBytes: 4 * 1024 * 1024,
        chunkSize: 1024 * 1024,
        activeThreads: 2,
        chunks: [{ start: 1024 * 1024, end: 4 * 1024 * 1024 - 1 }]
    });
    jPaused.status = "paused";
    jPaused.isDownloading = false;
    jPaused.isPaused = true;
    jPaused.completedBytes = 1024 * 1024;

    const jInt = mod.createDownloadJob({
        id: "job_p5_int",
        url: "https://example.com/c.pdf",
        filename: "manual.pdf",
        totalBytes: 2048,
        chunkSize: 2048,
        activeThreads: 1
    });
    jInt.status = "error";
    jInt.isDownloading = false;
    jInt.errorMessage = "Export interrupted: USER_CANCELED";

    const jDone = mod.createDownloadJob({
        id: "job_p5_done",
        url: "https://example.com/d.txt",
        filename: "notes.txt",
        totalBytes: 1024,
        chunkSize: 1024,
        activeThreads: 1
    });
    jDone.status = "completed";
    jDone.isDownloading = false;
    jDone.downloadCompleted = true;
    jDone.completedBytes = 1024;

    createPopupRoot();
    const popup = initPopup(document);
    await popup.initialSyncPromise;

    const cards = document.querySelectorAll(".download-card");
    assertEqual(cards.length, 4, "Renders all 4 download cards");
    assertEqual(document.getElementById("active-count-badge").textContent, "2 active", "Counts downloading + paused as active");

    const dlCard = document.querySelector('[data-download-id="job_p5_dl"]');
    assertEqual(dlCard.querySelector(".card-filename").textContent, "ubuntu.iso", "Filename rendered");
    assertEqual(dlCard.querySelector(".status-badge").textContent, "Downloading", "Downloading badge");
    assertEqual(dlCard.querySelector(".progress-fill").style.width, "50%", "50% progress width");
    assert(/5\.00 MB \/ 10\.00 MB/.test(dlCard.textContent), "Exact size rendered");
    assert(/\/s/.test(dlCard.textContent), "Real speed rendered for active download");
    assert(/2 active/.test(dlCard.textContent), "Actual active worker count rendered");

    const pausedCard = document.querySelector('[data-download-id="job_p5_paused"]');
    assertEqual(pausedCard.querySelector(".status-badge").textContent, "Paused", "Paused badge");
    const pausedMetrics = Array.from(pausedCard.querySelectorAll(".metric-value")).map(el => el.textContent);
    assertEqual(pausedMetrics[2], "--", "No fake speed when paused");
    assertEqual(pausedMetrics[3], "--", "No fake ETA when paused");
    assertEqual(pausedMetrics[4], "--", "No active workers when paused");

    const intCard = document.querySelector('[data-download-id="job_p5_int"]');
    assertEqual(intCard.querySelector(".status-badge").textContent, "Interrupted", "Interrupted badge shown");
    assert(/USER_CANCELED/.test(intCard.querySelector(".card-error").textContent), "Error message displayed");

    const doneCard = document.querySelector('[data-download-id="job_p5_done"]');
    assertEqual(doneCard.querySelector(".status-badge").textContent, "Completed", "Completed badge shown");
    assertEqual(doneCard.querySelector(".progress-fill").style.width, "100%", "100% progress on completed");
    popup.destroy();
});

// 4. Pause / Resume / Stop controls via popup buttons (without full popup reload)
await runTest("4. Pause, resume, and stop controls update cards incrementally via background messages", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);

    const job = mod.createDownloadJob({
        id: "job_p5_ctrl",
        url: "https://example.com/ctrl.bin",
        filename: "ctrl.bin",
        totalBytes: 4096,
        chunkSize: 2048,
        activeThreads: 2,
        chunks: [{ start: 0, end: 2047 }, { start: 2048, end: 4095 }]
    });
    await mod.saveJobToDB(job);

    // Mock verifyJobIdentityBeforeResume probe fetch
    const origFetch = globalThis.fetch;
    globalThis.fetch = async (url, opts) => {
        if (String(url).startsWith("https://example.com/ctrl.bin")) {
            if (opts?.method === "HEAD") {
                return new Response(null, { status: 200, headers: { "Content-Length": "4096", "Accept-Ranges": "bytes" } });
            }
            if (opts?.headers?.Range === "bytes=0-0") {
                return new Response(new Uint8Array([1]), {
                    status: 206,
                    headers: { "Content-Range": "bytes 0-0/4096", "Content-Length": "1" }
                });
            }
            // Keep worker paused/in-flight cleanly without erroring
            return new Promise((_res, rej) => {
                opts?.signal?.addEventListener("abort", () => rej(new DOMException("Aborted", "AbortError")));
            });
        }
        return origFetch(url, opts);
    };

    try {
        createPopupRoot();
        const popup = initPopup(document);
        await popup.initialSyncPromise;

        const cardBefore = document.querySelector('[data-download-id="job_p5_ctrl"]');
        // Pause button click
        cardBefore.querySelector('[data-action="pause"]').click();
        await new Promise(r => setTimeout(r, 30));

        assertEqual(job.status, "paused", "Background job paused");
        // Verify same DOM node was updated incrementally (not wiped)
        assertEqual(document.querySelector('[data-download-id="job_p5_ctrl"]'), cardBefore, "Card DOM element reused incrementally");
        assertEqual(cardBefore.querySelector(".status-badge").textContent, "Paused", "UI updated to Paused");

        // Resume button click
        cardBefore.querySelector('[data-action="resume"]').click();
        await new Promise(r => setTimeout(r, 30));
        assertEqual(job.status, "downloading", "Background job resumed");
        assertEqual(cardBefore.querySelector(".status-badge").textContent, "Downloading", "UI updated to Downloading");

        // Stop button click
        cardBefore.querySelector('[data-action="stop"]').click();
        await new Promise(r => setTimeout(r, 30));
        assertEqual(job.status, "stopped", "Background job stopped");
        assertEqual(document.querySelector('[data-download-id="job_p5_ctrl"]'), null, "Stopped card removed from active list");
        popup.destroy();
    } finally {
        globalThis.fetch = origFetch;
    }
});

// 5. Retry failed export via popup button -> uses Prompt 4.1 retryExport message handler
await runTest("5. Popup Retry Export button invokes Prompt 4.1 retryExport handler and completes cleanly", async () => {
    const env = createMockChromeEnv({ startDownloadId: 300 });
    const mod = await bootFreshServiceWorker(env);
    const payload = makePatternBytes(4096, 7);

    const job = mod.createDownloadJob({
        id: "job_p5_retry",
        url: "https://example.com/retry.bin",
        filename: "retry.bin",
        totalBytes: 4096,
        chunkSize: 2048,
        activeThreads: 2
    });
    await persistJobAndChunks(mod, job, [
        { start: 0, end: 2047, payload: payload.slice(0, 2048) },
        { start: 2048, end: 4095, payload: payload.slice(2048, 4096) }
    ]);
    job.status = "error";
    job.isDownloading = false;
    job.errorMessage = "Export interrupted: USER_CANCELED";
    await mod.saveJobToDB(job);

    createPopupRoot();
    const popup = initPopup(document);
    await popup.initialSyncPromise;

    const card = document.querySelector('[data-download-id="job_p5_retry"]');
    const retryBtn = card.querySelector('[data-action="retryExport"]');
    assertEqual(retryBtn.classList.contains("hidden"), false, "Retry Export button visible");

    // Trigger click + immediate duplicate click -> second ignored due to pendingActions lock
    retryBtn.click();
    retryBtn.click();
    await new Promise(r => setTimeout(r, 40));

    const retryMsgs = env.sentMessages.filter(m => m.action === "retryExport");
    assertEqual(retryMsgs.length, 1, "Duplicate click did not send second retryExport message");
    assertEqual(retryMsgs[0].downloadId, "job_p5_retry", "Sent exact downloadId to retryExport");
    assertEqual(env.downloadCalls.length, 1, "Export initiated once");
    assertEqual(card.querySelector(".status-badge").textContent, "Exporting...", "Card shows Exporting...");

    await env.emitDownloadChanged({ id: job.exportDownloadId, state: { current: "complete" } });
    assertEqual(job.status, "completed", "Export completed on onChanged");
    assertEqual(card.querySelector(".status-badge").textContent, "Completed", "Card updated to Completed");
    popup.destroy();
});

// 6. Invalid download IDs and invalid actions rejected safely
await runTest("6. Rejects invalid download IDs, missing jobs, and invalid state actions", async () => {
    const env = createMockChromeEnv();
    const mod = await bootFreshServiceWorker(env);

    const job = mod.createDownloadJob({
        id: "job_p5_valid",
        url: "https://example.com/v.bin",
        totalBytes: 1024,
        chunkSize: 1024,
        activeThreads: 1
    });
    job.status = "paused";
    job.isPaused = true;
    job.isDownloading = false;

    const missingId = await env.triggerBackgroundMessage({ action: "pause", downloadId: "" });
    assertEqual(missingId.ok, false, "Empty downloadId rejected for pause");

    const unknownJob = await env.triggerBackgroundMessage({ action: "stop", downloadId: "nonexistent" });
    assertEqual(unknownJob.ok, false, "Unknown downloadId rejected for stop");

    const invalidStatePause = await env.triggerBackgroundMessage({ action: "pause", downloadId: "job_p5_valid" });
    assertEqual(invalidStatePause.ok, false, "Cannot pause already paused job");

    const unknownAction = await env.triggerBackgroundMessage({ action: "bogusAction", downloadId: "job_p5_valid" });
    assertEqual(unknownAction.ok, false, "Unknown action rejected");

    // Popup invalid click handling
    createPopupRoot();
    const popup = initPopup(document);
    await popup.initialSyncPromise;
    await popup.handleControlClick("", "pause");
    assert(/Invalid download ID/i.test(document.getElementById("feedback-banner").textContent), "Popup surfaces invalid ID feedback");
    popup.destroy();
});

// 7 & 8. Popup reopening sync + Service-Worker restart recovery
await runTest("7 & 8. Popup reopening syncs state and awaits service-worker restart recovery", async () => {
    const payload = makePatternBytes(2048, 33);

    // Session 1: persist paused job and error job
    const env1 = createMockChromeEnv();
    const mod1 = await bootFreshServiceWorker(env1);
    const jPaused = mod1.createDownloadJob({
        id: "job_p5_sw_paused",
        url: "https://example.com/p.bin",
        filename: "paused-after-restart.bin",
        totalBytes: 2048,
        chunkSize: 1024,
        activeThreads: 2,
        chunks: [{ start: 1024, end: 2047 }]
    });
    await persistJobAndChunks(mod1, jPaused, [{ start: 0, end: 1023, payload: payload.slice(0, 1024) }]);
    await mod1.pauseJob(jPaused.id);

    const jErr = mod1.createDownloadJob({
        id: "job_p5_sw_err",
        url: "https://example.com/e.bin",
        filename: "err-after-restart.bin",
        totalBytes: 2048,
        chunkSize: 2048,
        activeThreads: 1
    });
    await persistJobAndChunks(mod1, jErr, [{ start: 0, end: 2047, payload }]);
    jErr.status = "error";
    jErr.isDownloading = false;
    jErr.errorMessage = "Export interrupted: NETWORK_FAILED";
    await mod1.saveJobToDB(jErr);

    // Session 2: Simulate SW restart + Popup open
    const env2 = createMockChromeEnv();
    await bootFreshServiceWorker(env2);
    createPopupRoot();
    const popupA = initPopup(document);
    await popupA.initialSyncPromise;

    assertEqual(document.querySelectorAll(".download-card").length, 2, "Popup shows both recovered jobs after SW restart");
    assertEqual(document.querySelector('[data-download-id="job_p5_sw_paused"] .status-badge').textContent, "Paused", "Paused job recovered");
    assertEqual(document.querySelector('[data-download-id="job_p5_sw_err"] .status-badge').textContent, "Interrupted", "Error job recovered");
    popupA.destroy();

    // Simulate closing and reopening popup without losing state
    createPopupRoot();
    const popupB = initPopup(document);
    await popupB.initialSyncPromise;
    assertEqual(document.querySelectorAll(".download-card").length, 2, "Reopened popup still shows both authoritative jobs");
    popupB.destroy();
});

// 9. Swarm isolation without breaking core HTTP Range parallel downloads
await runTest("9. Swarm is isolated/unavailable while core HTTP Range parallel download and export succeed", async () => {
    const env = createMockChromeEnv({ startDownloadId: 777 });
    const mod = await bootFreshServiceWorker(env);

    // Verify swarm unavailable response
    const swarmResp = await env.triggerBackgroundMessage({ action: "getSwarmStats" });
    assertEqual(swarmResp.swarmEnabled, false, "Swarm disabled");
    assertEqual(swarmResp.available, false, "Swarm unavailable");
    assertEqual(swarmResp.status, "unavailable", "Swarm status is unavailable");

    // Run real HTTP Range download pipeline (HEAD + Range 206 workers -> IDB -> offscreen -> export)
    const total = 8192;
    const fileData = makePatternBytes(total, 51);
    const origFetch = globalThis.fetch;
    globalThis.fetch = async (url, opts) => {
        if (String(url) === "https://range.test/file.bin") {
            if (opts?.method === "HEAD") {
                return new Response(null, {
                    status: 200,
                    headers: { "Content-Length": String(total), "Accept-Ranges": "bytes", "ETag": '"r1"' }
                });
            }
            const m = /^bytes=(\d+)-(\d+)$/.exec(opts?.headers?.Range || "");
            if (m) {
                const s = Number(m[1]);
                const e = Number(m[2]);
                const slice = fileData.slice(s, e + 1);
                return new Response(slice, {
                    status: 206,
                    headers: {
                        "Content-Range": `bytes ${s}-${e}/${total}`,
                        "Content-Length": String(slice.length),
                        "ETag": '"r1"'
                    }
                });
            }
        }
        return origFetch(url, opts);
    };

    try {
        const probe = await mod.probeDownloadSupport("https://range.test/file.bin");
        assertEqual(probe.supported, true, "Range probe succeeds with Swarm isolated");
        const job = await mod.initDownload("https://range.test/file.bin", probe.totalBytes, probe.validators, {
            filename: "core_range.bin",
            mimeType: "application/octet-stream"
        });

        const deadline = Date.now() + 5000;
        while (Date.now() < deadline && env.downloadCalls.length === 0 && job.status !== "error") {
            await new Promise(r => setTimeout(r, 20));
        }
        assertEqual(job.status, "exporting", "Core HTTP Range download reached exporting cleanly");
        assertEqual(env.downloadCalls.length, 1, "Export initiated");

        const exported = new Uint8Array(await (await origFetch(env.downloadCalls[0].url)).arrayBuffer());
        assertEqual(exported.length, total, "Exported size matches");
        for (let i = 0; i < total; i++) {
            if (exported[i] !== fileData[i]) throw new Error(`Byte mismatch at ${i}`);
        }

        await env.emitDownloadChanged({ id: job.exportDownloadId, state: { current: "complete" } });
        assertEqual(job.status, "completed", "Download completed cleanly without swarm");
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
