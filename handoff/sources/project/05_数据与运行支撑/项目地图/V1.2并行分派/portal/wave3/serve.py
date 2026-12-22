"""Run the isolated research display and the existing Portal preview on loopback."""
import argparse
from functools import partial
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib.util import module_from_spec, spec_from_file_location
import json
import sqlite3
from urllib.parse import parse_qs, urlsplit

from research_history import BASE_WEB, MAP, WAVE, instant, require, single_view, sources
from research_page import BASE, PAGE, app_overlay, render, shell


API = "/api/research-history"
P1_RUN_ID = "549b6ee602bc35f08eff61aa044d7089df4488a71efff04465069770c90cb281"


def load_portal():
    spec = spec_from_file_location("original_portal", BASE_WEB / "serve.py")
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def parameters(query, allowed):
    parsed = parse_qs(query, keep_blank_values=True, strict_parsing=bool(query))
    require(set(parsed) <= set(allowed) and all(len(values) == 1 for values in parsed.values()), "INVALID_QUERY")
    return {key: values[0] for key, values in parsed.items()}


class Handler(BaseHTTPRequestHandler):
    def __init__(self, *args, entries, assets, template, legacy_view, **kwargs):
        self.entries = entries
        self.assets = assets
        self.template = template
        self.legacy_view = legacy_view
        super().__init__(*args, **kwargs)

    def route(self):
        url = urlsplit(self.path)
        path = url.path
        if path == "/":
            return 302, "text/plain", b"", BASE
        if path in self.assets:
            kind, body = self.assets[path]
            return 200, kind, body, None
        if path == "/api/simulation/latest":
            legacy = MAP / "V1.2_P2固定样例联验/portal_demo_history.sqlite3"
            return self.json_response(200, self.legacy_view(legacy, P1_RUN_ID))
        if path == API:
            return self.json_response(200, {"strategies": [{"key": key, "label": entry.label}
                                                            for key, entry in self.entries.items()]})
        if path == PAGE or path.startswith(API + "/"):
            is_page = path == PAGE
            query = parameters(url.query, {"strategy", "decision_at"} if is_page else {"decision_at"})
            key = query.get("strategy", "combined") if is_page else path.removeprefix(API + "/")
            if key not in self.entries:
                return self.json_response(404, {"error": "HISTORICAL_STRATEGY_NOT_FOUND"})
            at = query.get("decision_at") or None
            if at is not None:
                try:
                    instant(at)
                except (ValueError, OverflowError):
                    return self.json_response(400, {"error": "INVALID_DECISION_AT"})
            payload = single_view(self.entries[key], at)
            if is_page:
                return 200, "text/html", render(self.template, payload, self.entries, at is not None).encode(), None
            return self.json_response(200, payload)
        return self.json_response(404, {"error": "ROUTE_NOT_FOUND"})

    @staticmethod
    def json_response(status, body):
        return status, "application/json", json.dumps(body, ensure_ascii=False).encode(), None

    def do_GET(self):
        try:
            status, content_type, data, location = self.route()
        except (KeyError, OSError, sqlite3.Error):
            status, content_type, data, location = self.json_response(503, {"error": "HISTORY_UNAVAILABLE"})
        except ValueError as error:
            if str(error) == "INVALID_QUERY":
                status, content_type, data, location = self.json_response(400, {"error": "INVALID_QUERY"})
            else:
                status, content_type, data, location = self.json_response(409, {"error": "HISTORY_BINDING_INVALID"})
        self.send_response(status)
        self.send_header("Content-Type", content_type + "; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        if location:
            self.send_header("Location", location)
        self.end_headers()
        self.wfile.write(data)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--port", type=int, default=0)
    args = cli.parse_args()
    entries = sources()
    web = BASE_WEB / "apps/web"
    index = (web / "index.html").read_text()
    static_home = ("text/html", index.encode())
    assets = {BASE: static_home, BASE + "index.html": static_home,
              BASE + "app.js": ("text/javascript", app_overlay((web / "app.js").read_text()).encode()),
              BASE + "styles.css": ("text/css", (web / "styles.css").read_bytes()),
              BASE + "research-history.css": ("text/css", (WAVE / "research-history.css").read_bytes())}
    handler = partial(Handler, entries=entries, assets=assets, template=shell(index),
                      legacy_view=load_portal().history_view)
    with ThreadingHTTPServer(("127.0.0.1", args.port), handler) as server:
        print(f"http://127.0.0.1:{server.server_port}{PAGE}", flush=True)
        server.serve_forever()


if __name__ == "__main__":
    main()
