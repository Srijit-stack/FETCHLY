export function formatBytes(bytes) {
    if (!Number.isFinite(bytes) || bytes < 0) return "--";
    if (bytes < 1024) return `${bytes} B`;
    if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
    if (bytes < 1024 * 1024 * 1024) return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
    return `${(bytes / (1024 * 1024 * 1024)).toFixed(2)} GB`;
}

export function formatSpeed(speedBps, isDownloading) {
    if (!isDownloading || !Number.isFinite(speedBps) || speedBps <= 0) {
        return "--";
    }
    return `${formatBytes(speedBps)}/s`;
}

export function formatEta(etaSeconds, isDownloading) {
    if (!isDownloading || !Number.isFinite(etaSeconds) || etaSeconds < 0) {
        return "--";
    }
    const total = Math.ceil(etaSeconds);
    if (total < 60) return `${total}s`;
    const mins = Math.floor(total / 60);
    const secs = total % 60;
    if (mins < 60) return `${mins}m ${secs}s`;
    const hours = Math.floor(mins / 60);
    const remMins = mins % 60;
    return `${hours}h ${remMins}m`;
}

export function resolveDisplayStatus(job) {
    if (!job || !job.status) return { key: "error", label: "Error" };
    if (job.downloadCompleted || job.status === "completed") {
        return { key: "completed", label: "Completed" };
    }
    if (job.status === "error") {
        const msg = String(job.error || "");
        if (/interrupted|cancelled|canceled/i.test(msg)) {
            return { key: "interrupted", label: "Interrupted" };
        }
        return { key: "error", label: "Error" };
    }
    const labels = {
        downloading: "Downloading",
        pausing: "Pausing...",
        paused: "Paused",
        exporting: "Exporting...",
        stopped: "Stopped",
        stopping: "Stopping..."
    };
    const key = labels[job.status] ? job.status : "error";
    return { key, label: labels[job.status] || String(job.status) };
}

function sendRuntimeMessage(payload) {
    return new Promise((resolve) => {
        if (typeof chrome === "undefined" || !chrome.runtime?.sendMessage) {
            resolve({ ok: false, error: "Chrome runtime messaging is unavailable" });
            return;
        }
        try {
            chrome.runtime.sendMessage(payload, (response) => {
                const lastErr = chrome.runtime?.lastError;
                if (lastErr) {
                    resolve({ ok: false, error: lastErr.message || "Background message failed" });
                    return;
                }
                resolve(response || { ok: false, error: "Empty response from background worker" });
            });
        } catch (err) {
            resolve({ ok: false, error: err?.message || "Failed to send message" });
        }
    });
}

export function initPopup(doc = document) {
    const downloadsListEl = doc.getElementById("downloads-list");
    const loadingStateEl = doc.getElementById("loading-state");
    const emptyStateEl = doc.getElementById("empty-state");
    const feedbackBannerEl = doc.getElementById("feedback-banner");
    const activeCountBadgeEl = doc.getElementById("active-count-badge");
    const swarmStatusTextEl = doc.getElementById("swarm-status-text");
    const defaultModeLabelEl = doc.getElementById("default-mode-label");
    const toggleModeBtnEl = doc.getElementById("toggle-mode-btn");
    const refreshBtnEl = doc.getElementById("refresh-btn");

    const jobsById = new Map();
    const cardRefsById = new Map();
    const pendingActions = new Set();
    let currentDefaultMode = "fixed";
    let isLoading = true;
    let feedbackTimer = null;

    function updateDefaultModeUI(mode) {
        currentDefaultMode = mode === "safa" ? "safa" : "fixed";
        if (defaultModeLabelEl) {
            defaultModeLabelEl.textContent = currentDefaultMode === "safa" ? "Mode: SAFA Adaptive" : "Mode: Fixed";
        }
        if (toggleModeBtnEl) {
            toggleModeBtnEl.textContent = currentDefaultMode === "safa" ? "Use Fixed" : "Enable SAFA";
        }
    }

    function showFeedback(message, type = "success") {
        if (!feedbackBannerEl) return;
        if (feedbackTimer) {
            clearTimeout(feedbackTimer);
            feedbackTimer = null;
        }
        feedbackBannerEl.textContent = message;
        feedbackBannerEl.className = `feedback-banner ${type}`;
        feedbackTimer = setTimeout(() => {
            feedbackBannerEl.className = "feedback-banner hidden";
            feedbackTimer = null;
        }, 4000);
    }

    function updateSwarmNotice(swarmInfo) {
        if (!swarmStatusTextEl) return;
        if (swarmInfo && swarmInfo.available && swarmInfo.swarmEnabled) {
            const peers = swarmInfo.connectedPeers || 0;
            swarmStatusTextEl.textContent = `P2P Swarm: Active (${peers} peer${peers === 1 ? "" : "s"})`;
            return;
        }
        const reason = swarmInfo?.reason || "P2P Swarm: Unavailable";
        swarmStatusTextEl.textContent = reason.startsWith("P2P Swarm")
            ? reason
            : `P2P Swarm: Unavailable (${reason})`;
    }

    function updateVisibilityStates() {
        const count = jobsById.size;
        if (loadingStateEl) {
            loadingStateEl.classList.toggle("hidden", !isLoading);
        }
        if (emptyStateEl) {
            emptyStateEl.classList.toggle("hidden", isLoading || count > 0);
        }
        if (downloadsListEl) {
            downloadsListEl.classList.toggle("hidden", isLoading || count === 0);
        }
        if (activeCountBadgeEl) {
            const activeCount = Array.from(jobsById.values()).filter(
                (j) => j.status === "downloading" || j.status === "exporting" || j.status === "paused"
            ).length;
            activeCountBadgeEl.textContent = `${activeCount} active`;
        }
    }

    function createCardElement(downloadId) {
        const card = doc.createElement("article");
        card.className = "download-card";
        card.dataset.downloadId = downloadId;

        const top = doc.createElement("div");
        top.className = "card-top";
        const filenameEl = doc.createElement("div");
        filenameEl.className = "card-filename";
        const badgeEl = doc.createElement("span");
        badgeEl.className = "status-badge";
        top.append(filenameEl, badgeEl);

        const track = doc.createElement("div");
        track.className = "progress-track";
        const fill = doc.createElement("div");
        fill.className = "progress-fill";
        track.appendChild(fill);

        const metrics = doc.createElement("div");
        metrics.className = "metrics-grid";

        function makeMetric(labelText) {
            const row = doc.createElement("div");
            row.className = "metric-item";
            const label = doc.createElement("span");
            label.textContent = labelText;
            const value = doc.createElement("span");
            value.className = "metric-value";
            row.append(label, value);
            metrics.appendChild(row);
            return value;
        }

        const sizeValEl = makeMetric("Size");
        const percentValEl = makeMetric("Progress");
        const speedValEl = makeMetric("Speed");
        const etaValEl = makeMetric("ETA");
        const workersValEl = makeMetric("Workers");

        const errorEl = doc.createElement("div");
        errorEl.className = "card-error hidden";

        const actionsEl = doc.createElement("div");
        actionsEl.className = "card-actions";

        function makeButton(label, cls, actionName) {
            const btn = doc.createElement("button");
            btn.type = "button";
            btn.className = `ctrl-btn ${cls}`.trim();
            btn.textContent = label;
            btn.dataset.action = actionName;
            btn.addEventListener("click", () => handleControlClick(downloadId, actionName));
            actionsEl.appendChild(btn);
            return btn;
        }

        const pauseBtn = makeButton("Pause", "", "pause");
        const resumeBtn = makeButton("Resume", "ctrl-btn-primary", "resume");
        const retryBtn = makeButton("Retry Export", "ctrl-btn-primary", "retryExport");
        const stopBtn = makeButton("Stop", "ctrl-btn-danger", "stop");

        const safaSection = doc.createElement("div");
        safaSection.className = "safa-section";
        const safaHeader = doc.createElement("div");
        safaHeader.className = "safa-header";
        const safaModeEl = doc.createElement("span");
        safaModeEl.className = "safa-mode";
        const safaStatusPillEl = doc.createElement("span");
        safaStatusPillEl.className = "safa-status-pill safa-status-inactive";
        safaHeader.append(safaModeEl, safaStatusPillEl);

        const safaChunksEl = doc.createElement("div");
        safaChunksEl.className = "safa-meta";
        const safaAllocEl = doc.createElement("div");
        safaAllocEl.className = "safa-allocation";
        const safaWorkersEl = doc.createElement("div");
        safaWorkersEl.className = "safa-workers";
        safaSection.append(safaHeader, safaChunksEl, safaAllocEl, safaWorkersEl);

        card.append(top, track, metrics, errorEl, actionsEl, safaSection);

        return {
            card,
            filenameEl,
            badgeEl,
            fill,
            sizeValEl,
            percentValEl,
            speedValEl,
            etaValEl,
            workersValEl,
            errorEl,
            pauseBtn,
            resumeBtn,
            retryBtn,
            stopBtn,
            safaModeEl,
            safaStatusPillEl,
            safaChunksEl,
            safaAllocEl,
            safaWorkersEl
        };
    }

    function renderJobCard(job, { skipVisibilityUpdate = false } = {}) {
        if (!job || typeof job.downloadId !== "string" || !job.downloadId || !downloadsListEl) return;

        // Remove stopped jobs once user explicitly stopped them or keep? Keep only non-stopped unless explicitly present
        jobsById.set(job.downloadId, job);

        let refs = cardRefsById.get(job.downloadId);
        if (!refs) {
            refs = createCardElement(job.downloadId);
            cardRefsById.set(job.downloadId, refs);
            downloadsListEl.prepend(refs.card);
        }

        const filename = job.filename || "downloaded_file";
        refs.filenameEl.textContent = filename;
        refs.filenameEl.title = filename;

        const { key: statusKey, label: statusLabel } = resolveDisplayStatus(job);
        refs.badgeEl.textContent = statusLabel;
        refs.badgeEl.className = `status-badge status-${statusKey}`;

        const percent = Number.isFinite(job.percent) ? Math.max(0, Math.min(100, job.percent)) : 0;
        refs.fill.style.width = `${percent}%`;
        refs.fill.className = "progress-fill";
        if (statusKey === "completed") refs.fill.classList.add("is-completed");
        else if (statusKey === "paused" || statusKey === "pausing") refs.fill.classList.add("is-paused");
        else if (statusKey === "error" || statusKey === "interrupted") refs.fill.classList.add("is-error");

        const downloadedStr = formatBytes(job.downloadedBytes);
        const totalStr = formatBytes(job.totalBytes);
        refs.sizeValEl.textContent = `${downloadedStr} / ${totalStr}`;
        refs.percentValEl.textContent = `${percent}%`;

        const isActiveDownloading = job.status === "downloading" && !job.isPaused;
        refs.speedValEl.textContent = formatSpeed(job.speedBps, isActiveDownloading);
        refs.etaValEl.textContent = formatEta(job.etaSeconds, isActiveDownloading);

        if (isActiveDownloading) {
            const count = Number.isFinite(job.activeWorkersCount) && job.activeWorkersCount > 0
                ? job.activeWorkersCount
                : (Number.isFinite(job.activeThreads) ? job.activeThreads : 0);
            refs.workersValEl.textContent = count > 0 ? `${count} active` : "--";
        } else {
            refs.workersValEl.textContent = "--";
        }

        if ((statusKey === "error" || statusKey === "interrupted") && job.error) {
            refs.errorEl.textContent = job.error;
            refs.errorEl.classList.remove("hidden");
        } else {
            refs.errorEl.textContent = "";
            refs.errorEl.classList.add("hidden");
        }

        const isBusy = pendingActions.has(job.downloadId);
        refs.pauseBtn.classList.toggle("hidden", !job.canPause);
        refs.resumeBtn.classList.toggle("hidden", !job.canResume);
        refs.retryBtn.classList.toggle("hidden", !job.canRetryExport);
        refs.stopBtn.classList.toggle("hidden", !job.canStop);

        refs.pauseBtn.setAttribute("aria-label", `Pause ${filename}`);
        refs.resumeBtn.setAttribute("aria-label", `Resume ${filename}`);
        refs.retryBtn.setAttribute("aria-label", `Retry export for ${filename}`);
        refs.stopBtn.setAttribute("aria-label", `Stop ${filename}`);

        refs.pauseBtn.disabled = isBusy;
        refs.resumeBtn.disabled = isBusy;
        refs.retryBtn.disabled = isBusy;
        refs.stopBtn.disabled = isBusy;

        const safa = job.safa || {
            mode: job.schedulingMode === "safa" ? "safa" : "fixed",
            active: false,
            chunks: { assigned: 0, completed: 0, pending: job.remainingChunksCount || 0 },
            workers: [],
            lastAllocationSummary: null
        };
        const isSafaMode = safa.mode === "safa";
        refs.safaModeEl.textContent = isSafaMode ? "Scheduling: SAFA Adaptive" : "Scheduling: Fixed";
        refs.safaStatusPillEl.textContent = safa.active ? "Active" : "Inactive";
        refs.safaStatusPillEl.className = `safa-status-pill ${safa.active ? "safa-status-active" : "safa-status-inactive"}`;

        const cStats = safa.chunks || { assigned: 0, completed: 0, pending: 0 };
        refs.safaChunksEl.textContent = `Chunks — Assigned: ${cStats.assigned ?? 0} | Completed: ${cStats.completed ?? 0} | Pending: ${cStats.pending ?? 0}`;

        if (isSafaMode && safa.lastAllocationSummary) {
            refs.safaAllocEl.textContent = `Allocation: ${safa.lastAllocationSummary} (rebalances: ${safa.rebalanceCount || 0})`;
        } else {
            refs.safaAllocEl.textContent = isSafaMode ? "Allocation: --" : "Allocation: Fixed FIFO";
        }

        const workersList = Array.isArray(safa.workers) ? safa.workers : [];
        if (workersList.length === 0) {
            if (refs.safaWorkersEl.childElementCount !== 1 || refs.safaWorkersEl.firstElementChild?.dataset?.empty !== "1") {
                const emptyRow = doc.createElement("div");
                emptyRow.className = "safa-worker-row";
                emptyRow.dataset.empty = "1";
                emptyRow.textContent = "Workers: --";
                refs.safaWorkersEl.replaceChildren(emptyRow);
            }
        } else {
            if (refs.safaWorkersEl.firstElementChild?.dataset?.empty === "1") {
                refs.safaWorkersEl.replaceChildren();
            }
            while (refs.safaWorkersEl.childElementCount > workersList.length) {
                refs.safaWorkersEl.lastElementChild.remove();
            }
            for (let i = 0; i < workersList.length; i++) {
                const w = workersList[i];
                let row = refs.safaWorkersEl.children[i];
                if (!row) {
                    row = doc.createElement("div");
                    row.className = "safa-worker-row";
                    const left = doc.createElement("span");
                    const right = doc.createElement("span");
                    row.append(left, right);
                    refs.safaWorkersEl.appendChild(row);
                }
                const left = row.children[0];
                const right = row.children[1];
                const leftText = `W${w.id} (${w.status || "idle"})`;
                if (left.textContent !== leftText) {
                    left.textContent = leftText;
                }
                const currStr = Number.isFinite(w.throughputBps) && w.throughputBps > 0 ? `${formatBytes(w.throughputBps)}/s` : "--";
                const emaStr = Number.isFinite(w.emaThroughputBps) && w.emaThroughputBps > 0 ? `${formatBytes(w.emaThroughputBps)}/s` : "--";
                const rightText = `${currStr} | EMA: ${emaStr}`;
                if (right.textContent !== rightText) {
                    right.textContent = rightText;
                }
            }
        }

        if (!skipVisibilityUpdate) {
            updateVisibilityStates();
        }
    }

    function removeMissingCards(validIds) {
        for (const id of Array.from(jobsById.keys())) {
            if (!validIds.has(id)) {
                jobsById.delete(id);
                const refs = cardRefsById.get(id);
                if (refs) {
                    refs.card.remove();
                    cardRefsById.delete(id);
                }
            }
        }
    }

    async function handleControlClick(downloadId, action) {
        if (typeof downloadId !== "string" || !downloadId.trim()) {
            showFeedback("Invalid download ID", "error");
            return;
        }
        if (!["pause", "resume", "stop", "retryExport"].includes(action)) {
            showFeedback(`Invalid action: ${action}`, "error");
            return;
        }
        if (pendingActions.has(downloadId)) {
            return;
        }

        pendingActions.add(downloadId);
        const existing = jobsById.get(downloadId);
        if (existing) renderJobCard(existing);

        try {
            const response = await sendRuntimeMessage({ action, downloadId });
            if (!response || !response.ok) {
                showFeedback(response?.error || `Failed to ${action} download`, "error");
            } else {
                const actionLabels = {
                    pause: "Download paused",
                    resume: "Download resumed",
                    stop: "Download stopped",
                    retryExport: "Export retry started"
                };
                showFeedback(actionLabels[action] || "Action succeeded", "success");
            }
            if (response?.job) {
                if (response.job.status === "stopped") {
                    removeMissingCards(new Set(Array.from(jobsById.keys()).filter((id) => id !== downloadId)));
                    updateVisibilityStates();
                } else {
                    renderJobCard(response.job);
                }
            } else if (action === "stop" && response?.ok) {
                removeMissingCards(new Set(Array.from(jobsById.keys()).filter((id) => id !== downloadId)));
                updateVisibilityStates();
            }
        } finally {
            pendingActions.delete(downloadId);
            const latest = jobsById.get(downloadId);
            if (latest) renderJobCard(latest);
        }
    }

    async function syncAllDownloads() {
        const res = await sendRuntimeMessage({ action: "getAllDownloads" });
        isLoading = false;
        if (!res || !res.ok) {
            updateSwarmNotice(res?.swarm || null);
            updateVisibilityStates();
            showFeedback(res?.error || "Unable to sync downloads from background", "error");
            return res;
        }

        updateSwarmNotice(res.swarm);
        if (res.schedulingMode) {
            updateDefaultModeUI(res.schedulingMode);
        }
        const visibleJobs = (Array.isArray(res.downloads) ? res.downloads : []).filter(
            (j) => j && j.status !== "stopped"
        );
        const validIds = new Set(visibleJobs.map((j) => j.downloadId));
        removeMissingCards(validIds);

        // Render oldest-to-newest with prepend so newest stays on top
        for (let i = visibleJobs.length - 1; i >= 0; i--) {
            renderJobCard(visibleJobs[i], { skipVisibilityUpdate: true });
        }
        updateVisibilityStates();
        return res;
    }

    function handleBackgroundMessage(message) {
        if (!message || typeof message !== "object") return;

        if (message.action === "jobStateChanged" && message.job) {
            isLoading = false;
            if (message.job.status === "stopped") {
                jobsById.delete(message.job.downloadId);
                const refs = cardRefsById.get(message.job.downloadId);
                if (refs) {
                    refs.card.remove();
                    cardRefsById.delete(message.job.downloadId);
                }
                updateVisibilityStates();
            } else {
                renderJobCard(message.job);
            }
            return;
        }

        if (message.action === "updateProgress" && typeof message.downloadId === "string") {
            isLoading = false;
            const prev = jobsById.get(message.downloadId) || {
                downloadId: message.downloadId,
                filename: message.filename || "downloaded_file",
                status: message.status || "downloading",
                isDownloading: true,
                isPaused: false,
                downloadCompleted: false,
                canPause: true,
                canResume: false,
                canStop: true,
                canRetryExport: false
            };
            const updated = {
                ...prev,
                filename: message.filename || prev.filename,
                status: message.status || "downloading",
                isDownloading: true,
                isPaused: false,
                percent: Number.isFinite(message.globalPercent) ? message.globalPercent : prev.percent,
                downloadedBytes: Number.isFinite(message.downloadedBytes)
                    ? message.downloadedBytes
                    : Math.round((parseFloat(message.globalDownloadedMB) || 0) * 1024 * 1024),
                totalBytes: Number.isFinite(message.totalBytes)
                    ? message.totalBytes
                    : Math.round((parseFloat(message.globalTotalMB) || 0) * 1024 * 1024),
                speedBps: Number.isFinite(message.speedBps) ? message.speedBps : prev.speedBps,
                etaSeconds: message.etaSeconds !== undefined ? message.etaSeconds : prev.etaSeconds,
                activeWorkersCount: Number.isFinite(message.activeWorkersCount)
                    ? message.activeWorkersCount
                    : prev.activeWorkersCount,
                activeThreads: Number.isFinite(message.activeThreads)
                    ? message.activeThreads
                    : prev.activeThreads,
                safa: message.safa || prev.safa,
                canPause: true,
                canResume: false,
                canStop: true,
                canRetryExport: false
            };
            renderJobCard(updated);
            return;
        }

        if (message.action === "downloadComplete" && typeof message.downloadId === "string") {
            const prev = jobsById.get(message.downloadId);
            if (prev) {
                renderJobCard({
                    ...prev,
                    status: "completed",
                    isDownloading: false,
                    isPaused: false,
                    downloadCompleted: true,
                    percent: 100,
                    downloadedBytes: prev.totalBytes,
                    speedBps: 0,
                    etaSeconds: null,
                    activeWorkersCount: 0,
                    canPause: false,
                    canResume: false,
                    canStop: false,
                    canRetryExport: false
                });
            }
            return;
        }

        if (message.action === "downloadError" && typeof message.downloadId === "string") {
            const prev = jobsById.get(message.downloadId);
            if (prev) {
                renderJobCard({
                    ...prev,
                    status: "error",
                    isDownloading: false,
                    isPaused: false,
                    error: message.error || prev.error,
                    speedBps: 0,
                    etaSeconds: null,
                    activeWorkersCount: 0,
                    canPause: false,
                    canResume: false,
                    canStop: true,
                    canRetryExport: typeof prev.canRetryExport === "boolean" ? prev.canRetryExport : (prev.remainingChunksCount === 0)
                });
            }
        }
    }

    if (typeof chrome !== "undefined" && chrome.runtime?.onMessage?.addListener) {
        chrome.runtime.onMessage.addListener(handleBackgroundMessage);
    }

    if (refreshBtnEl) {
        refreshBtnEl.addEventListener("click", () => {
            syncAllDownloads();
        });
    }

    if (toggleModeBtnEl) {
        toggleModeBtnEl.addEventListener("click", async () => {
            const nextMode = currentDefaultMode === "safa" ? "fixed" : "safa";
            const resp = await sendRuntimeMessage({ action: "setSchedulingMode", mode: nextMode });
            if (resp && resp.ok) {
                updateDefaultModeUI(resp.schedulingMode);
                showFeedback(`Default scheduling set to ${resp.schedulingMode === "safa" ? "SAFA Adaptive" : "Fixed"}`, "success");
            } else {
                showFeedback(resp?.error || "Failed to update scheduling mode", "error");
            }
        });
    }

    updateVisibilityStates();
    const initialSyncPromise = syncAllDownloads();

    function destroy() {
        if (feedbackTimer) clearTimeout(feedbackTimer);
        if (typeof chrome !== "undefined" && chrome.runtime?.onMessage?.removeListener) {
            chrome.runtime.onMessage.removeListener(handleBackgroundMessage);
        }
    }

    return {
        syncAllDownloads,
        initialSyncPromise,
        handleControlClick,
        handleBackgroundMessage,
        jobsById,
        destroy
    };
}

if (typeof document !== "undefined" && typeof window !== "undefined" && !window.__FRAGMENT_FLOW_MANUAL_POPUP_INIT__) {
    if (document.readyState === "loading") {
        document.addEventListener("DOMContentLoaded", () => initPopup(document));
    } else {
        initPopup(document);
    }
}
