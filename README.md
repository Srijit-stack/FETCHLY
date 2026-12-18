# Fetchly 🚀
### Smart, Adaptive & Fault-Tolerant Download Manager for Google Chrome

Fetchly is a Chrome extension designed to accelerate file downloads through parallel HTTP Range requests, intelligent worker management, and fault-tolerant recovery. It divides supported files into smaller chunks, downloads them concurrently, and reconstructs them into the original file.

The goal is to make downloads faster, more reliable, and more resilient to interruptions.

---

## ✨ Key Features

- **Parallel Downloads:** Splits supported files into multiple byte ranges and downloads them concurrently.
- **HTTP Range Validation:** Checks server support for partial content before intercepting a download.
- **Worker Management:** Manages independent workers for each download.
- **Pause & Resume:** Pauses downloads and resumes unfinished portions.
- **Retry Mechanism:** Retries failed chunks with bounded retry attempts.
- **Fault-Tolerant Recovery:** Uses persistent storage to recover download progress after service-worker interruptions or browser restarts.
- **Persistent Storage:** Stores download metadata and chunk data using IndexedDB.
- **Integrity Validation:** Validates chunk sizes, ordering, and file reconstruction before export.
- **Safe File Export:** Uses Chrome's download capabilities to save reconstructed files.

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
| JavaScript | Core extension logic |
| Chrome Extension Manifest V3 | Browser extension architecture |
| Chrome Downloads API | Download interception and export |
| Fetch API | HTTP Range requests |
| IndexedDB | Persistent chunk and job storage |
| Chrome Storage API | Lightweight job metadata and checkpoints |
| HTML & CSS | Extension interface |

## 📁 Project Structure

```text
Fetchly/
│
├── manifest.json
├── background.js
├── popup.html
├── popup.js
├── popup.css
├── swarm.js
│
├── icons/
│
└── README.md
```

*The structure above represents the main expected extension files; update it to match the final repository.*

## ⚙️ Installation

### Run Locally

1. Clone or download this repository.
2. Open Google Chrome.
3. Navigate to `chrome://extensions/`.
4. Enable **Developer mode**.
5. Click **Load unpacked**.
6. Select the Fetchly project directory.
7. Pin Fetchly to the Chrome toolbar.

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
- [ ] Memory-efficient file reconstruction and safe export.
- [ ] Popup interface improvements and Swarm isolation.
- [ ] Full regression and live HTTP Range testing.
- [ ] SAFA — Smart Adaptive Fragment Allocation.
- [ ] Performance benchmarking: fixed versus adaptive allocation.

## 💡 Future Innovation: SAFA

**Smart Adaptive Fragment Allocation (SAFA)** is a planned enhancement intended to improve download efficiency.

Instead of assigning all download chunks using a fixed allocation strategy, SAFA will monitor worker throughput and dynamically distribute remaining unassigned chunks according to worker performance.

The objective is to improve resource utilization and reduce overall download completion time.

## 🎯 Project Objective

Fetchly aims to explore how parallel processing, adaptive resource allocation, persistent storage, and fault-tolerant system design can improve browser-based file downloading.

## 👨‍💻 Author

**Srijit Babu**

- GitHub: https://github.com/Srijit-stack
- LinkedIn: https://linkedin.com/in/srijit-babu

---

*Fetchly — Smarter Downloads. Faster Results. Reliable Recovery.*
