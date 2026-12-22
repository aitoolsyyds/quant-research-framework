"""Serve the independent HTML review with local reload on save."""
import argparse
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from urllib.parse import urlsplit


ROOT = Path(__file__).resolve().parent
DEMO = ROOT / "Portal V1.2 三模板融合 HTML 演示.html"
RELOAD = ROOT / "preview_reload.js"


class PreviewHandler(BaseHTTPRequestHandler):
    def send_payload(self, status, content_type, body):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def do_GET(self):
        if self.headers.get_all("Host") != [f"127.0.0.1:{self.server.server_port}"]:
            return self.send_payload(400, "text/plain; charset=utf-8", b"Invalid preview host")
        path = urlsplit(self.path).path
        if path not in {"/", "/api/dev-version", "/preview_reload.js"}:
            return self.send_payload(404, "text/plain; charset=utf-8", b"Not found")

        try:
            script = RELOAD.read_bytes()
            if path == "/preview_reload.js":
                return self.send_payload(200, "text/javascript; charset=utf-8", script)
            original = DEMO.read_bytes()
        except OSError:
            return self.send_payload(503, "text/plain; charset=utf-8", b"Preview file is being saved")

        page, end, trailing = original.rpartition(b"</body>")
        if not end or trailing.strip() != b"</html>":
            return self.send_payload(503, "text/plain; charset=utf-8", b"Preview file is being saved")
        version = sha256(original + b"\0" + script).hexdigest()
        if path == "/api/dev-version":
            return self.send_payload(200, "application/json", json.dumps({"version": version}).encode())

        reload_script = f'<script defer src="/preview_reload.js" data-version="{version}"></script>\n'.encode()
        return self.send_payload(200, "text/html; charset=utf-8", page + reload_script + end + trailing)

    do_HEAD = do_GET

    def log_request(self, code="-", size="-"):
        if code not in (200, 304):
            super().log_request(code, size)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8766)
    args = parser.parse_args()
    with ThreadingHTTPServer(("127.0.0.1", args.port), PreviewHandler) as server:
        print(f"http://127.0.0.1:{server.server_port}/", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
