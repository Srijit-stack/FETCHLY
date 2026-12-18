import functools
import http.server
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading

from range_test_server import start_range_server

ROOT_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))


def resolve_chrome_path():
    env_path = os.environ.get("CHROME_PATH")
    if env_path and os.path.exists(env_path):
        return env_path

    candidates = [
        r"C:\Program Files\Google\Chrome\Application\chrome.exe",
        r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
        os.path.join(os.environ.get("LOCALAPPDATA", ""), r"Google\Chrome\Application\chrome.exe"),
        shutil.which("chrome"),
        shutil.which("google-chrome"),
        r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
    ]
    for path in candidates:
        if path and os.path.exists(path):
            return path
    return r"C:\Program Files\Google\Chrome\Application\chrome.exe"


CHROME_PATH = resolve_chrome_path()

done_event = threading.Event()
test_payload = {}


class TestHandler(http.server.SimpleHTTPRequestHandler):
    def log_message(self, format, *args):
        sys.stderr.write("[HTTP] " + (format % args) + "\n")

    def do_POST(self):
        if self.path == "/__test_log":
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)
            sys.stderr.write("[TEST] " + raw.decode("utf-8", errors="replace") + "\n")
            sys.stderr.flush()
            self.send_response(200)
            self.end_headers()
            return
        if self.path == "/__test_results":
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)
            global test_payload
            test_payload = json.loads(raw.decode("utf-8"))
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(b'{"ok":true}')
            done_event.set()
            return
        self.send_response(404)
        self.end_headers()


def main():
    range_server, _range_state = start_range_server()
    range_port = range_server.server_address[1]

    handler = functools.partial(TestHandler, directory=ROOT_DIR)
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    port = server.server_address[1]
    server_thread = threading.Thread(target=server.serve_forever, daemon=True)
    server_thread.start()

    user_data_dir = tempfile.mkdtemp(prefix="ff_chrome_test_")
    target_path = sys.argv[1] if len(sys.argv) > 1 else "/tests/prompt4_tests.html"
    if not target_path.startswith("/"):
        target_path = "/" + target_path
    sep = "&" if "?" in target_path else "?"
    url = f"http://127.0.0.1:{port}{target_path}{sep}rangePort={range_port}"

    proc = subprocess.Popen(
        [
            CHROME_PATH,
            "--headless=new",
            "--no-sandbox",
            "--disable-gpu",
            f"--user-data-dir={user_data_dir}",
            url,
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )

    try:
        finished = done_event.wait(timeout=60)
        if not finished:
            print("ERROR: Timed out waiting for Chromium test results", file=sys.stderr)
            return 1

        print(f"Total: {test_payload.get('total')}, Passed: {test_payload.get('passed')}, Failed: {test_payload.get('failed')}")
        for r in test_payload.get("results", []):
            status = "PASS" if r.get("passed") else "FAIL"
            print(f"[{status}] {r.get('name')}")
            if not r.get("passed"):
                print(f"       {r.get('error')}")

        return 0 if test_payload.get("failed", 1) == 0 else 1
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except Exception:
            proc.kill()
        server.shutdown()
        range_server.shutdown()
        shutil.rmtree(user_data_dir, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
