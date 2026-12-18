# Fragment Flow Chrome Extension

<p align="center">
  <b>A powerful, multi-threaded Chrome Extension download manager designed for speed and reliability.</b>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Manifest-V3-blue.svg" alt="Manifest V3">
  <img src="https://img.shields.io/badge/Downloads-Multi--Threaded-success.svg" alt="Multi-threaded">
</p>

---

## Overview

**Fragment Flow** is an advanced Chrome extension built to intercept default browser downloads and manage them using parallel segments. By evaluating HTTP Range headers and managing a fault-tolerant persistent state checkpointer, this extension ensures your downloads are accelerated, resumable, and safely logged.

---

## Key Features

- **Multi-Threaded Downloading:** Splits files into parallel segments by intelligently evaluating `HTTP Range` headers to maximize bandwidth utilization.
- **Fault-Tolerant State Checkpointer:** Implements a robust Write-Ahead Log (WAL) routine using the `chrome.storage` API, guaranteeing that download states are preserved even during browser crashes or network interruptions.
- **Default Download Interception:** Seamlessly catches and routes native Chrome downloads through the extension's optimized background logic.
- **Resumable Segments:** Accurately tracks the progress of individual fragments, allowing paused or broken downloads to resume exactly where they left off.

---

## Tech Stack & Architecture

- **Extension Standard:** Manifest V3
- **Core Logic:** JavaScript (ES6+), Background Service Workers
- **Storage:** `chrome.storage` API (for WAL and persistent state)
- **Networking:** HTTP Range Requests, Fetch API

### Architecture Highlight
The core logic resides in the **Background Script**, which monitors the browser's download events to intercept files. It then coordinates concurrent fetch streams for separate data chunks (fragments) while constantly flushing state checkpoints to local storage.

---

## Installation & Setup

1. **Clone the repository:**
   ```bash
   git clone https://github.com/Mithunsurya-Kumarasamy/fragment-flow-chrome-extension.git
   ```

2. **Navigate to the directory:**
   ```bash
   cd fragment-flow-chrome-extension
   ```

3. **Load into Chrome:**
   - Navigate to `chrome://extensions/`.
   - Enable **Developer mode** in the top right.
   - Click **Load unpacked** and select the cloned project folder.

---

## Usage

Once installed, Fragment Flow runs seamlessly in the background. 
1. Initiate any large file download as you normally would.
2. The extension will intercept the request, verify if the server supports `Accept-Ranges`, and split the file into concurrent fragments.
3. Download progress and active segments are continuously checkpointed via the Write-Ahead Log.

---

## Collaborators

- **Mithun Surya Kumarasamy** (Background script logic, download interception, parallel segment management)
- **Akarshana** (Project collaboration and multi-threaded systems engineering)

Contributions, bug reports, and pull requests are always welcome!

---
