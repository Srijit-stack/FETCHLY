// Reproducible Fixed vs. SAFA Benchmark reusing tests/range_test_server.py.
// Runs identical file (/files/small.bin), chunkSize (256 KB, 13 chunks), and 4 workers
// under both Homogeneous (unthrottled) and Heterogeneous (controlled asymmetric worker speeds) conditions.

const rangePort = new URLSearchParams(location.search).get("rangePort");
if (!rangePort) throw new Error("Missing rangePort");
const RANGE_BASE = `http://127.0.0.1:${rangePort}`;

let swCounter = 0;
let lastMod = null;
let activeOffscreenIframe = null;

async function clearIDB() {
    if (lastMod?.resetDatabaseConnection) lastMod.resetDatabaseConnection();
    await new Promise((resolve) => {
        const req = indexedDB.deleteDatabase("FragmentFlowDB");
        req.onsuccess = () => resolve();
        req.onerror = () => resolve();
        req.onblocked = () => resolve();
    });
}

async function mountOffscreen(listeners) {
    if (activeOffscreenIframe) {
        try { activeOffscreenIframe.contentWindow.resetDatabaseConnection?.(); } catch (_) {}
        activeOffscreenIframe.remove();
        activeOffscreenIframe = null;
    }
    const iframe = document.createElement("iframe");
    iframe.style.display = "none";
    document.body.appendChild(iframe);
    activeOffscreenIframe = iframe;
    iframe.contentWindow.chrome = { runtime: { onMessage: { addListener: (fn) => listeners.push(fn) } } };
    const scriptUrl = new URL("../offscreen.js", import.meta.url).href;
    await new Promise((resolve, reject) => {
        const s = iframe.contentDocument.createElement("script");
        s.src = `${scriptUrl}?v=${++swCounter}`;
        s.onload = resolve;
        s.onerror = reject;
        iframe.contentDocument.head.appendChild(s);
    });
}

function makeEnv() {
    const downloadsList = new Map();
    const onChanged = [];
    const runtimeListeners = [];
    const offscreenListeners = [];
    const downloadCalls = [];
    let nextId = 5000;
    let offscreenExists = false;
    const chromeMock = {
        runtime: {
            id: "bench-ext",
            lastError: null,
            getURL: (p) => new URL(`../${p}`, import.meta.url).href,
            getContexts: async ({ contextTypes }) => (
                contextTypes?.includes("OFFSCREEN_DOCUMENT") && offscreenExists
                    ? [{ contextType: "OFFSCREEN_DOCUMENT", documentUrl: chromeMock.runtime.getURL("offscreen.html") }]
                    : []
            ),
            sendMessage: (msg, cb) => {
                if (msg?.target === "offscreen") {
                    for (const l of offscreenListeners) {
                        if (l(msg, {}, (r) => cb && cb(r))) break;
                    }
                    return;
                }
                return Promise.resolve();
            },
            onMessage: { addListener: (fn) => runtimeListeners.push(fn) }
        },
        offscreen: {
            createDocument: async () => {
                if (offscreenExists) return;
                await mountOffscreen(offscreenListeners);
                offscreenExists = true;
            }
        },
        storage: { local: { remove: async () => {} } },
        windows: { getLastFocused: (cb) => cb({ left: 0, top: 0, width: 1000, height: 800 }), create: () => {}, get: () => {}, update: () => {} },
        downloads: {
            download: (opts, cb) => {
                downloadCalls.push(opts);
                const id = nextId++;
                downloadsList.set(id, { id, state: "in_progress" });
                cb(id);
            },
            search: async ({ id }) => (downloadsList.has(id) ? [downloadsList.get(id)] : []),
            cancel: async () => {},
            onChanged: { addListener: (fn) => onChanged.push(fn) },
            onCreated: { addListener: () => {} }
        }
    };
    return {
        chromeMock,
        downloadCalls,
        complete: async (id) => {
            for (const fn of onChanged) await fn({ id, state: { current: "complete" } });
        }
    };
}

async function runBenchmarkCase({ label, mode, asymmetric }) {
    await clearIDB();
    await fetch(`${RANGE_BASE}/__reset`);

    const env = makeEnv();
    globalThis.chrome = env.chromeMock;
    swCounter += 1;
    const mod = await import(`../background.js?bench=${swCounter}`);
    lastMod = mod;
    await mod.waitForStartupRecovery();

    const url = `${RANGE_BASE}/files/small.bin`;
    const probe = await mod.probeDownloadSupport(url);
    const origFetch = globalThis.fetch;

    // Controlled deterministic per-worker pacing while still hitting real HTTP Range server
    const workerDelaysMs = asymmetric ? { 0: 0, 1: 0, 2: 80, 3: 240 } : { 0: 0, 1: 0, 2: 0, 3: 0 };
    const workerBytes = new Map([[0, 0], [1, 0], [2, 0], [3, 0]]);
    const workerActiveMs = new Map([[0, 0], [1, 0], [2, 0], [3, 0]]);
    const workerChunks = new Map([[0, 0], [1, 0], [2, 0], [3, 0]]);
    const workerFails = new Map([[0, 0], [1, 0], [2, 0], [3, 0]]);
    let simulatedFailureInjected = false;

    globalThis.fetch = async (reqUrl, opts) => {
        if (String(reqUrl) === url && opts?.headers?.Range) {
            const m = /^bytes=(\d+)-(\d+)$/.exec(opts.headers.Range);
            const startByte = m ? Number(m[1]) : -1;

            // Identify worker owning this byte range
            let ownerId = 0;
            for (const j of mod.downloadJobs.values()) {
                for (const [wid, w] of j.activeWorkers.entries()) {
                    if (w.chunk && w.chunk.start === startByte) {
                        ownerId = wid;
                        break;
                    }
                }
            }

            const t0 = performance.now();
            // Inject 1 deterministic failure on slow worker 3 in asymmetric scenario
            if (asymmetric && ownerId === 3 && !simulatedFailureInjected) {
                simulatedFailureInjected = true;
                workerFails.set(ownerId, (workerFails.get(ownerId) || 0) + 1);
                return new Response(null, { status: 503 });
            }

            const realRes = await origFetch(reqUrl, opts);
            const buf = new Uint8Array(await realRes.arrayBuffer());
            const delay = workerDelaysMs[ownerId] || 0;

            const pacedStream = new ReadableStream({
                async start(controller) {
                    const half = Math.floor(buf.length / 2);
                    controller.enqueue(buf.slice(0, half));
                    if (delay > 0) await new Promise(r => setTimeout(r, delay));
                    controller.enqueue(buf.slice(half));
                    controller.close();
                }
            });

            workerBytes.set(ownerId, (workerBytes.get(ownerId) || 0) + buf.length);
            workerChunks.set(ownerId, (workerChunks.get(ownerId) || 0) + 1);
            const headers = new Headers(realRes.headers);
            const wrapped = new Response(pacedStream, { status: realRes.status, headers });
            // Measure wall time of this worker request roughly via chunk delay
            const origGetReader = wrapped.body.getReader.bind(wrapped.body);
            wrapped.body.getReader = () => {
                const r = origGetReader();
                return {
                    read: async () => {
                        const res = await r.read();
                        if (res.done) {
                            workerActiveMs.set(ownerId, (workerActiveMs.get(ownerId) || 0) + (performance.now() - t0));
                        }
                        return res;
                    },
                    cancel: (...a) => r.cancel(...a)
                };
            };
            return wrapped;
        }
        return origFetch(reqUrl, opts);
    };

    const tStart = performance.now();
    try {
        const job = await mod.initDownload(url, probe.totalBytes, probe.validators, {
            filename: `bench_${mode}.bin`,
            schedulingMode: mode,
            activeThreads: 4,
            chunkSize: 256 * 1024 // 13 chunks on 3.125 MB file
        });

        const deadline = Date.now() + 30000;
        while (Date.now() < deadline && env.downloadCalls.length === 0 && job.status !== "error") {
            await new Promise(r => setTimeout(r, 20));
        }
        const totalMs = performance.now() - tStart;
        if (job.status === "error") throw new Error(`Benchmark job failed: ${job.errorMessage}`);

        const snap = mod.serializeJobSnapshot(job);
        await env.complete(job.exportDownloadId);

        const perWorker = [];
        let sumTput = 0;
        let sumActiveMs = 0;
        for (let i = 0; i < 4; i++) {
            const bytes = workerBytes.get(i) || 0;
            const actMs = workerActiveMs.get(i) || 0;
            const bps = actMs > 0 ? Math.round((bytes * 1000) / actMs) : 0;
            sumTput += bps;
            sumActiveMs += actMs;
            perWorker.push({
                worker: i,
                chunksCompleted: workerChunks.get(i) || 0,
                bytes,
                activeMs: Number(actMs.toFixed(1)),
                throughputBps: bps,
                utilizationPct: totalMs > 0 ? Number(((actMs / totalMs) * 100).toFixed(1)) : 0,
                failedChunks: workerFails.get(i) || 0
            });
        }

        return {
            label,
            mode,
            asymmetric,
            totalBytes: probe.totalBytes,
            totalChunks: Math.ceil(probe.totalBytes / (256 * 1024)),
            completionTimeMs: Number(totalMs.toFixed(1)),
            avgWorkerThroughputBps: Math.round(sumTput / 4),
            avgUtilizationPct: Number((((sumActiveMs / 4) / totalMs) * 100).toFixed(1)),
            rebalanceCount: snap.safa?.rebalanceCount || 0,
            schedulingOverheadMs: snap.safa?.schedulingOverheadMs || 0,
            perWorker
        };
    } finally {
        globalThis.fetch = origFetch;
    }
}

const benchResults = [];
benchResults.push(await runBenchmarkCase({ label: "Homogeneous Fixed", mode: "fixed", asymmetric: false }));
benchResults.push(await runBenchmarkCase({ label: "Homogeneous SAFA", mode: "safa", asymmetric: false }));
benchResults.push(await runBenchmarkCase({ label: "Asymmetric Fixed", mode: "fixed", asymmetric: true }));
benchResults.push(await runBenchmarkCase({ label: "Asymmetric SAFA", mode: "safa", asymmetric: true }));

document.getElementById("status").textContent = JSON.stringify(benchResults, null, 2);
await fetch("/__test_results", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
        total: benchResults.length,
        passed: benchResults.length,
        failed: 0,
        results: benchResults.map(b => ({ name: `${b.label}: ${JSON.stringify(b)}`, passed: true }))
    })
});
