"""Run the standalone read-only opportunity API and HTML on loopback."""
import argparse
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import re
import sqlite3
from urllib.parse import parse_qs, urlsplit

from opportunity_page import detail, listing, shell
from opportunity_store import HERE, load_demo, read_opportunities, require


def route(path, db):
    uri = urlsplit(path)
    if uri.path == "/opportunities.css":
        return 200, "text/css; charset=utf-8", (HERE / "opportunities.css").read_bytes()
    match = re.fullmatch(r"(/api)?/opportunities(?:/([a-z0-9_-]+))?/?", uri.path)
    if not match and uri.path != "/":
        return 404, "application/json; charset=utf-8", {"error": "ROUTE_UNKNOWN"}
    is_api, key = match.groups() if match else (None, None)
    query = parse_qs(uri.query, keep_blank_values=True, strict_parsing=True, max_num_fields=3)
    require(set(query) <= {"scope", "as_of", "known_as_of"}
            and all(len(value) == 1 for value in query.values()), "INVALID_QUERY_PARAMETERS")
    options = {key: value[0] for key, value in query.items()}
    result = read_opportunities(db, key=key, **{"scope": "historical", **options})
    if key and not result["items"]:
        if is_api:
            return 404, "application/json; charset=utf-8", {**result, "error": "OPPORTUNITY_NOT_VISIBLE"}
        return 404, "text/html; charset=utf-8", shell(
            '<h1>此时点暂无该机会</h1><p><a href="/opportunities">返回机会列表</a></p>', result["scope"])
    if is_api:
        return 200, "application/json; charset=utf-8", result
    html = detail(result, result["items"][0]) if key else listing(result)
    return 200, "text/html; charset=utf-8", html


class Handler(BaseHTTPRequestHandler):
    def __init__(self, *args, db, **kwargs):
        self.db_path = db
        super().__init__(*args, **kwargs)

    def send_body(self, status, media, data, *, body=True, allow=None):
        if isinstance(data, dict):
            data = json.dumps(data, ensure_ascii=False)
        binary = data.encode() if isinstance(data, str) else data
        self.send_response(status)
        self.send_header("Content-Type", media)
        self.send_header("Content-Length", str(len(binary)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Content-Security-Policy", "default-src 'none'; style-src 'self'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'")
        if allow:
            self.send_header("Allow", allow)
        self.end_headers()
        if body:
            self.wfile.write(binary)

    def do_GET(self):
        try:
            status, media, data = route(self.path, self.db_path)
        except sqlite3.Error:
            status, media, data = 503, "application/json; charset=utf-8", {"error": "OPPORTUNITY_STORE_UNAVAILABLE"}
        except ValueError as error:
            status = 409 if str(error) == "OPPORTUNITY_INTEGRITY_MISMATCH" else 400
            media, data = "application/json; charset=utf-8", {"error": str(error)}
        self.send_body(status, media, data, body=self.command != "HEAD")

    do_HEAD = do_GET

    def do_POST(self):
        self.send_body(405, "application/json; charset=utf-8", {"error": "READ_ONLY"}, allow="GET, HEAD")

    do_PUT = do_DELETE = do_PATCH = do_POST


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, type=Path)
    commands = parser.add_subparsers(dest="operation", required=True)
    commands.add_parser("import-demo")
    server = commands.add_parser("serve")
    server.add_argument("--port", default=0, type=int)
    args = parser.parse_args()
    if args.operation == "import-demo":
        print(json.dumps(load_demo(args.db), ensure_ascii=False))
        return
    read_opportunities(args.db, scope="historical")
    with ThreadingHTTPServer(("127.0.0.1", args.port), partial(Handler, db=args.db)) as http:
        print(f"http://127.0.0.1:{http.server_port}/opportunities", flush=True)
        try:
            http.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
