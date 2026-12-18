# Fetchly 🚀
### Smart, Adaptive & Fault-Tolerant Download Manager for Google Chrome

Fetchly is a Chrome extension designed to accelerate file downloads through parallel HTTP Range requests, intelligent worker management, and fault-tolerant recovery. It divides supported files into smaller chunks, downloads them concurrently, and reconstructs them into the original file.

The goal is to make downloads faster, more reliable, and more resilient to interruptions.

---

## ✨ Key Features

- **Parallel Downloads:** Splits supported files into multiple byte ranges and downloads them concurrently.
- **Adaptive Scheduling (SAFA):** Supports both **Fixed** FIFO scheduling and **SAFA** (Smart Adaptive Fragment Allocation) using per-worker EMA throughput to dynamically assign remaining unstarted chunks.
- **HTTP Range Validation:** Checks server support for partial content (`206 Partial Content`, `Content-Range`, `ETag` / `Last-Modified` validators) before intercepting a download.
- **Worker Management:** Manages independent, bounded workers for each download.
- **Pause & Resume:** Pauses downloads, flushes verified partial progress, and resumes unfinished portions safely.
- **Retry Mechanism:** Retries failed chunks with bounded exponential backoff and immediate completion wakeup when peers finish all work.
- **Fault-Tolerant Recovery:** Uses persistent IndexedDB storage to recover download progress after service-worker interruptions or browser restarts.
- **Memory-Efficient Offscreen Reconstruction:** Reassembles ordered chunk Blobs inside an MV3 offscreen document using Object URLs (without Base64 encoding).
- **Integrity Validation:** Validates chunk sizes, byte coverage, ordering, and SHA-256 verification before export.
- **Safe File Export:** Exports reconstructed files via `chrome.downloads.download` and retains IndexedDB chunks until export completion is confirmed.
- **Swarm Isolation:** P2P Swarm code (`swarm.js`) is isolated/disabled in MV3 service worker mode so core HTTP Range downloads remain reliable.

## 🧠 How It Works

1. **Download Detection:** Fetchly detects eligible downloads initiated in Chrome.
2. **Server Validation:** It checks whether the server supports HTTP Range requests.
3. **File Segmentation:** The file is divided into smaller byte ranges.
4. **Parallel Execution:** Multiple workers download separate chunks simultaneously.
5. **Persistent Checkpointing:** Download progress and received chunks are stored in IndexedDB.
6. **Recovery:** Interrupted downloads can recover their saved state and continue unfinished work.
7. **Reconstruction:** Downloaded chunks are validated and combined in the correct order.
8. **File Export:** The reconstructed file is exported through Chrome's download system.

## 🏗️ Architecture

```text
                 Chrome Browser
                       |
                       v
                Download Detection
                       |
                       v
                HTTP Range Validation
                       |
                       v
                 Download Manager
                       |
             +---------+---------+
             |         |         |
             v         v         v
          Worker 1  Worker 2  Worker N
             |         |         |
             +---------+---------+
                       |
                       v
                 IndexedDB Storage
                       |
                       v
              Chunk Validation
                       |
                       v
              File Reconstruction
                       |
                       v
                 Safe Export
```

## 🛠️ Technology Stack

| Technology | Purpose |
|---|---|
| JavaScript (ES Modules) | Core extension logic |
| Chrome Extension Manifest V3 | Service worker and offscreen document architecture |
| Chrome Downloads API | Download interception and safe file export |
| Chrome Offscreen API | Memory-efficient Blob reconstruction into Object URLs |
| Fetch API | HTTP Range requests and stream reading |
| IndexedDB | Persistent chunk Blob and job metadata storage |
| Chrome Windows / Action API | Popup UI management |
| HTML & CSS | Extension popup interface |

## 📁 Project Structure

```text
Fetchly/
│
├── manifest.json
├── background.js
├── popup.html
├── popup.js
├── popup.css
├── offscreen.html
├── offscreen.js
├── swarm.js
├── ADAPTIVE_BANDWIDTH.md
├── SWARM_DOCUMENTATION.md
├── icons/
├── tests/
└── README.md
```

## ⚙️ Installation

### ## Installation & Setup

1. **Clone the repository:**

   ```bash
   git clone https://github.com/Srijit-stack/FETCHLY.git
   ```

2. **Navigate to the project directory:**

   ```bash
   cd FETCHLY
   ```

3. **Load Fetchly into Google Chrome:**
   - Open `chrome://extensions/` in your Chrome browser.
   - Enable **Developer mode** in the top-right corner.
   - Click **Load unpacked**.
   - Select the cloned `FETCHLY` project folder.
   - Fetchly will now appear in your Chrome extensions.

4. **Start using Fetchly:**
   - Pin Fetchly to your Chrome toolbar for easy access.
   - Open the extension popup to access download controls.
   - Choose between **Fixed** and **SAFA (Smart Adaptive Fragment Allocation)** modes.

## 🧪 Project Testing

The development process includes testing for:

- HTTP Range support and invalid server responses.
- Multiple simultaneous downloads.
- Worker pause, resume, stop, and retry operations.
- IndexedDB persistence and recovery.
- Missing, duplicate, overlapping, and incomplete chunks.
- File reconstruction and integrity validation.
- Service-worker restart and recovery scenarios.
- Regression testing across implementation stages.

Mocked tests and browser-based tests are distinguished during validation. Live server testing is required to confirm real-world HTTP Range behavior.

## 🗺️ Development Roadmap

- [x] HTTP Range validation and safe download interception.
- [x] Worker lifecycle and concurrent download management.
- [x] IndexedDB persistence and recovery.
- [x] Memory-efficient offscreen file reconstruction, SHA-256 verification, and safe export.
- [x] Multi-download popup interface and Swarm isolation.
- [x] Automated Chromium regression and live HTTP Range test suite.
- [x] SAFA — Smart Adaptive Fragment Allocation (`fixed` and `safa` scheduling modes).
- [x] Fixed versus SAFA reproducible benchmark harness.

## 💡 Smart Adaptive Fragment Allocation (SAFA)

Fetchly supports two per-job scheduling modes selectable from the popup UI (`Mode: Fixed` vs. `Mode: SAFA Adaptive`):

- **Fixed Mode (Default):** Workers pull remaining unstarted chunks sequentially from a shared FIFO queue.
- **SAFA Mode:** Tracks per-worker Exponential Moving Average (EMA) throughput (`alpha = 0.3`) over streaming byte samples and dynamically redistributes remaining unstarted chunks proportionally to worker speed while respecting minimum/maximum share bounds and never modifying active in-flight chunk boundaries.

When a worker encounters transient network failures and enters exponential backoff, peer workers continue completing remaining chunks and wake sleeping workers immediately once all chunks are done.

## 🎯 Project Objective

Fetchly aims to explore how parallel processing, adaptive resource allocation, persistent storage, and fault-tolerant system design can improve browser-based file downloading.

## 👨‍💻 Author

**Srijit Babu**

- GitHub: https://github.com/Srijit-stack
- LinkedIn: https://linkedin.com/in/srijit-babu

---

*Fetchly — Smarter Downloads. Faster Results. Reliable Recovery.*
