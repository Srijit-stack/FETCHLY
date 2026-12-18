import hashlib
import http.server
import json
import threading
import time


def make_deterministic_bytes(length, seed=42):
    # Fast deterministic byte pattern repeating with position-dependent mixing
    return bytes(((i * 37 + (i >> 8) * 13 + seed) & 0xFF) for i in range(length))


TEST_FILES = {
    "/files/small.bin": {
        "data": make_deterministic_bytes(3200 * 1024, seed=11),  # 3.125 MB -> 4 chunks
        "etag": '"ff-small-v1"',
        "last_modified": "Wed, 18 Dec 2026 10:00:00 GMT",
        "content_type": "application/octet-stream",
        "filename": "small_parallel.bin",
    },
    "/files/large.bin": {
        "data": make_deterministic_bytes(12 * 1024 * 1024, seed=23),  # 12 MB -> 12 chunks
        "etag": '"ff-large-v1"',
        "last_modified": "Wed, 18 Dec 2026 10:00:00 GMT",
        "content_type": "application/octet-stream",
        "filename": "large_12mb.bin",
    },
    "/files/concurrent_a.bin": {
        "data": make_deterministic_bytes(2200 * 1024, seed=31),
        "etag": '"ff-conca-v1"',
        "last_modified": "Wed, 18 Dec 2026 10:00:00 GMT",
        "content_type": "application/octet-stream",
        "filename": "concurrent_a.bin",
    },
    "/files/concurrent_b.bin": {
        "data": make_deterministic_bytes(2600 * 1024, seed=47),
        "etag": '"ff-concb-v1"',
        "last_modified": "Wed, 18 Dec 2026 10:00:00 GMT",
        "content_type": "application/octet-stream",
        "filename": "concurrent_b.bin",
    },
    "/files/slow.bin": {
        "data": make_deterministic_bytes(2500 * 1024, seed=59),
        "etag": '"ff-slow-v1"',
        "last_modified": "Wed, 18 Dec 2026 10:00:00 GMT",
        "content_type": "application/octet-stream",
        "filename": "slow_stream.bin",
        "slow_delay": 0.025,
    },
    "/files/flaky.bin": {
        "data": make_deterministic_bytes(2200 * 1024, seed=71),
        "etag": '"ff-flaky-v1"',
        "last_modified": "Wed, 18 Dec 2026 10:00:00 GMT",
        "content_type": "application/octet-stream",
        "filename": "flaky_retry.bin",
        "flaky": True,
    },
    "/files/norange.bin": {
        "data": make_deterministic_bytes(64 * 1024, seed=83),
        "etag": '"ff-norange-v1"',
        "last_modified": "Wed, 18 Dec 2026 10:00:00 GMT",
        "content_type": "application/octet-stream",
        "filename": "norange.bin",
        "no_range": True,
    },
    "/files/badrange.bin": {
        "data": make_deterministic_bytes(1500 * 1024, seed=97),
        "etag": '"ff-badrange-v1"',
        "last_modified": "Wed, 18 Dec 2026 10:00:00 GMT",
        "content_type": "application/octet-stream",
        "filename": "badrange.bin",
        "bad_range": True,
    },
    "/files/empty.txt": {
        "data": b"",
        "etag": '"ff-empty-v1"',
        "last_modified": "Wed, 18 Dec 2026 10:00:00 GMT",
        "content_type": "text/plain",
        "filename": "empty.txt",
    },
}

for _meta in TEST_FILES.values():
    _meta["sha256"] = hashlib.sha256(_meta["data"]).hexdigest()


class RangeServerState:
    def __init__(self):
        self.lock = threading.Lock()
        self.requests = []
        self.flaky_chunk_hits = 0

    def record(self, method, path, range_hdr, status):
        with self.lock:
            self.requests.append(
                {
                    "method": method,
                    "path": path,
                    "range": range_hdr,
                    "status": status,
                }
            )


def make_range_handler(state: RangeServerState):
    class RealRangeHandler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format, *args):
            pass

        def _send_cors(self):
            origin = self.headers.get("Origin")
            if origin:
                self.send_header("Access-Control-Allow-Origin", origin)
                self.send_header("Access-Control-Allow-Credentials", "true")
                self.send_header("Vary", "Origin")
            else:
                self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Range, If-Range, Content-Type")
            self.send_header(
                "Access-Control-Expose-Headers",
                "Accept-Ranges, Content-Range, Content-Length, Content-Disposition, Content-Type, ETag, Last-Modified",
            )

        def do_OPTIONS(self):
            self.send_response(204)
            self._send_cors()
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_HEAD(self):
            path = self.path.split("?", 1)[0]
            spec = TEST_FILES.get(path)
            if not spec:
                self.send_response(404)
                self._send_cors()
                self.send_header("Content-Length", "0")
                self.end_headers()
                state.record("HEAD", path, None, 404)
                return

            self.send_response(200)
            self._send_cors()
            if spec.get("no_range"):
                self.send_header("Accept-Ranges", "none")
            else:
                self.send_header("Accept-Ranges", "bytes")
            self.send_header("ETag", spec["etag"])
            self.send_header("Last-Modified", spec["last_modified"])
            self.send_header("Content-Type", spec["content_type"])
            self.send_header("Content-Disposition", f'attachment; filename="{spec["filename"]}"')
            self.send_header("Content-Length", str(len(spec["data"])))
            self.end_headers()
            state.record("HEAD", path, None, 200)

        def do_GET(self):
            path = self.path.split("?", 1)[0]

            if path == "/__meta":
                summary = {
                    k: {"size": len(v["data"]), "sha256": v["sha256"], "filename": v["filename"]}
                    for k, v in TEST_FILES.items()
                }
                body = json.dumps({"files": summary, "requests": state.requests}).encode("utf-8")
                self.send_response(200)
                self._send_cors()
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            if path == "/__reset":
                with state.lock:
                    state.requests.clear()
                    state.flaky_chunk_hits = 0
                body = b'{"ok":true}'
                self.send_response(200)
                self._send_cors()
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return

            spec = TEST_FILES.get(path)
            if not spec:
                self.send_response(404)
                self._send_cors()
                self.send_header("Content-Length", "0")
                self.end_headers()
                state.record("GET", path, self.headers.get("Range"), 404)
                return

            data = spec["data"]
            range_hdr = self.headers.get("Range")

            if spec.get("no_range") or not range_hdr:
                self.send_response(200)
                self._send_cors()
                self.send_header("Accept-Ranges", "none" if spec.get("no_range") else "bytes")
                self.send_header("ETag", spec["etag"])
                self.send_header("Last-Modified", spec["last_modified"])
                self.send_header("Content-Type", spec["content_type"])
                self.send_header("Content-Disposition", f'attachment; filename="{spec["filename"]}"')
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)
                state.record("GET", path, range_hdr, 200)
                return

            if not range_hdr.startswith("bytes="):
                self.send_response(416)
                self._send_cors()
                self.send_header("Content-Range", f"bytes */{len(data)}")
                self.send_header("Content-Length", "0")
                self.end_headers()
                state.record("GET", path, range_hdr, 416)
                return

            s_str, e_str = range_hdr[6:].split(",", 1)[0].strip().split("-", 1)
            start = int(s_str) if s_str else 0
            end = int(e_str) if e_str else len(data) - 1
            end = min(end, len(data) - 1)
            if start < 0 or start > end or start >= len(data):
                self.send_response(416)
                self._send_cors()
                self.send_header("Content-Range", f"bytes */{len(data)}")
                self.send_header("Content-Length", "0")
                self.end_headers()
                state.record("GET", path, range_hdr, 416)
                return

            is_probe = start == 0 and end == 0

            # Simulated flaky failure on full chunks (first hit -> 503, second hit -> truncated body)
            if spec.get("flaky") and not is_probe:
                with state.lock:
                    state.flaky_chunk_hits += 1
                    hit = state.flaky_chunk_hits
                if hit == 1:
                    self.send_response(503)
                    self._send_cors()
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    state.record("GET", path, range_hdr, 503)
                    return
                if hit == 2:
                    # Send 206 with mismatched Content-Length/short payload
                    short_chunk = data[start : min(end + 1, start + 128)]
                    self.send_response(206)
                    self._send_cors()
                    self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
                    self.send_header("Content-Length", str(end - start + 1))
                    self.send_header("ETag", spec["etag"])
                    self.end_headers()
                    self.wfile.write(short_chunk)
                    self.close_connection = True
                    state.record("GET", path, range_hdr, 206)
                    return

            # Simulated invalid/inconsistent Range response after probe
            if spec.get("bad_range") and not is_probe:
                chunk = data[start : end + 1]
                self.send_response(206)
                self._send_cors()
                # Deliberately wrong Content-Range total & mutated ETag
                self.send_header("Content-Range", f"bytes {start}-{end}/{len(data) + 999}")
                self.send_header("Content-Length", str(len(chunk)))
                self.send_header("ETag", '"ff-badrange-changed"')
                self.end_headers()
                self.wfile.write(chunk)
                state.record("GET", path, range_hdr, 206)
                return

            chunk = data[start : end + 1]
            self.send_response(206)
            self._send_cors()
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("ETag", spec["etag"])
            self.send_header("Last-Modified", spec["last_modified"])
            self.send_header("Content-Type", spec["content_type"])
            self.send_header("Content-Disposition", f'attachment; filename="{spec["filename"]}"')
            self.send_header("Content-Range", f"bytes {start}-{end}/{len(data)}")
            self.send_header("Content-Length", str(len(chunk)))
            self.end_headers()

            delay = spec.get("slow_delay", 0)
            if delay > 0 and not is_probe:
                off = 0
                while off < len(chunk):
                    self.wfile.write(chunk[off : off + 65536])
                    self.wfile.flush()
                    off += 65536
                    time.sleep(delay)
            else:
                self.wfile.write(chunk)
            state.record("GET", path, range_hdr, 206)

    return RealRangeHandler


class QuietThreadingHTTPServer(http.server.ThreadingHTTPServer):
    def handle_error(self, request, client_address):
        # Ignore client-side aborts during pause/stop/retry tests
        pass


def start_range_server():
    state = RangeServerState()
    server = QuietThreadingHTTPServer(("127.0.0.1", 0), make_range_handler(state))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, state
