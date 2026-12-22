"""Loopback-only configuration preview with immutable historical Portal routes."""
import argparse
from functools import partial
from hmac import compare_digest
from http.server import ThreadingHTTPServer
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import re
from secrets import token_urlsafe
import sqlite3
import sys
from urllib.parse import parse_qs, urlencode, urlsplit

from policy_store import EDITABLE, HERE, PolicyError, SimulationPolicies, check, strategy_key


BASE = HERE.parents[3] / "Investment_OS_2.0"
sys.path.insert(0, str(BASE))
from policy_page import PAGE, overlay_app, render, template

API = "/api/user-config"
LEGACY = HERE.parents[2] / "V1.2_P2固定样例联验/portal_demo_history.sqlite3"
LEGACY_RUN = "549b6ee602bc35f08eff61aa044d7089df4488a71efff04465069770c90cb281"
spec = spec_from_file_location("shared_portal_serve", BASE / "serve.py")
original = module_from_spec(spec)
spec.loader.exec_module(original)
NOTICES = {"draft": "草案已保存。", "effective": "该版本已生效。", "withdrawn": "生效版本已撤回。"}


def parse_query(raw, allowed):
    try:
        pairs = parse_qs(raw, keep_blank_values=True, strict_parsing=True, max_num_fields=24,
                         encoding="utf-8", errors="strict")
    except (ValueError, UnicodeError) as error:
        raise PolicyError("INVALID_QUERY", 400) from error
    check(set(pairs) <= set(allowed) and all(len(values) == 1 for values in pairs.values()), "INVALID_QUERY", 400)
    return {key: values[0] for key, values in pairs.items()}


def unique_json(raw):
    def as_object(pairs):
        result = dict(pairs)
        check(len(result) == len(pairs), "DUPLICATE_JSON_FIELDS", 400)
        return result

    try:
        payload = json.loads(raw, object_pairs_hook=as_object)
    except (json.JSONDecodeError, UnicodeError) as error:
        raise PolicyError("INVALID_JSON", 400) from error
    check(isinstance(payload, dict), "INVALID_JSON", 400)
    return payload


class Handler(original.PortalHandler):
    def __init__(self, *args, store, csrf, assets, **kwargs):
        self.store = store
        self.csrf = csrf
        self.assets = assets
        super().__init__(*args, **kwargs)

    @property
    def authority(self):
        return f"127.0.0.1:{self.server.server_port}"

    def secure_base(self):
        check(self.headers.get_all("Host") == [self.authority], "INVALID_HOST", 400)

    def send_body(self, status, content_type, body, location=None):
        self.send_response(status)
        self.send_header("Content-Type", content_type + "; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Referrer-Policy", "same-origin")
        self.send_header("Content-Security-Policy", "frame-ancestors 'none'; form-action 'self'; base-uri 'none'")
        if location:
            self.send_header("Location", location)
        self.end_headers()
        self.wfile.write(body)

    def error_json(self, error):
        self.send_json(error.status, {"error": error.code, "fields": error.fields})

    def page(self, state, status=200, **values):
        self.send_body(status, "text/html", render(self.assets["template"], state, self.csrf, **values).encode())

    def do_GET(self):
        try:
            self.secure_base()
            url = urlsplit(self.path)
            path = url.path
            if path == PAGE or path in (API, API + "/effective"):
                allowed = {"strategy", "changed"} if path == PAGE else {"strategy", "at"}
                query = parse_query(url.query, allowed)
                if path == API + "/effective":
                    check("strategy" in query, "STRATEGY_SCOPE_REQUIRED", 400)
                scope = strategy_key(query.get("strategy", "combined"))
                state = self.store.state(scope, query.get("at"))
                if path == PAGE:
                    changed = query.get("changed")
                    newest = state["versions"][-1] if state["versions"] else None
                    notice = NOTICES.get(newest["status"]) if newest and newest["config_id"] == changed else None
                    return self.page(state, notice=notice)
                if path == API:
                    return self.send_json(200, {**state, "csrf_token": self.csrf})
                available = state["effective"]
                if not available:
                    return self.send_json(404, {"status": state["effective_status"], "strategy": scope, "configuration": None})
                if available["currency"] != "USD":
                    return self.send_json(422, {"status": "SIMULATION_CURRENCY_UNSUPPORTED",
                                                "currency": available["currency"], "configuration": None})
                return self.send_json(200, {"status": "effective", "configuration": available})
            if path == "/":
                return self.send_body(302, "text/plain", b"", "/apps/web/")
            if path in self.assets and path != "template":
                kind, source = self.assets[path]
                return self.send_body(200, kind, source)
            if path == "/api/simulation/latest" or path == original.HISTORY_PAGE or (
                    path == original.HISTORY_API or path.startswith(original.HISTORY_API + "/")):
                return super().do_GET()
            self.send_json(404, {"error": "ROUTE_NOT_FOUND"})
        except PolicyError as error:
            self.error_json(error)
        except (ValueError, sqlite3.Error, OSError):
            self.send_json(503, {"error": "CONFIG_STORE_UNAVAILABLE"})

    def do_HEAD(self):
        status = 405 if self.headers.get_all("Host") == [self.authority] else 400
        self.send_response(status)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def post_body(self, is_page):
        check(self.headers.get_all("Origin") == ["http://" + self.authority], "INVALID_ORIGIN", 403)
        check(not self.headers.get_all("Transfer-Encoding"), "TRANSFER_ENCODING_UNSUPPORTED", 400)
        lengths = self.headers.get_all("Content-Length") or []
        check(len(lengths) == 1 and re.fullmatch(r"[0-9]{1,5}", lengths[0]), "INVALID_CONTENT_LENGTH", 400)
        count = int(lengths[0])
        check(0 < count <= 16384, "REQUEST_TOO_LARGE", 413)
        expected_type = "application/x-www-form-urlencoded" if is_page else "application/json"
        check(self.headers.get_content_type() == expected_type, "UNSUPPORTED_CONTENT_TYPE", 415)
        raw = self.rfile.read(count)
        check(len(raw) == count, "INCOMPLETE_REQUEST_BODY", 400)
        common = {"action", "strategy", "expected_revision", "draft_id", "draft_sha256", "active_id", "confirmed"}
        if is_page:
            try:
                body = parse_query(raw.decode(), common | set(EDITABLE) | {"csrf"})
            except UnicodeError as error:
                raise PolicyError("INVALID_FORM", 400) from error
            token = body.pop("csrf", "")
            body["confirmed"] = body.get("confirmed") == "1"
            settings = {key: body.pop(key) for key in EDITABLE if key in body}
            if settings:
                body["settings"] = settings
        else:
            body = unique_json(raw)
            tokens = self.headers.get_all("X-Portal-CSRF") or []
            token = tokens[0] if len(tokens) == 1 else ""
        check(isinstance(token, str) and token.isascii() and compare_digest(token, self.csrf), "INVALID_CSRF", 403)
        allowed_by_action = {"draft": {"settings"}, "activate": {"draft_id", "draft_sha256", "confirmed"},
                             "withdraw": {"active_id", "confirmed"}}
        action = body.get("action")
        check(isinstance(action, str) and action in allowed_by_action, "UNKNOWN_ACTION", 400)
        if is_page and action == "draft":
            body.pop("confirmed", None)
            body.setdefault("settings", {})
        required = {"action", "strategy", "expected_revision"}
        check(set(body) == required | allowed_by_action[action], "INVALID_OPERATION_FIELDS", 400)
        return body

    def do_POST(self):
        url = urlsplit(self.path)
        is_page = url.path == PAGE
        body = None
        try:
            self.secure_base()
            check(url.path in (PAGE, API) and not url.query, "ROUTE_NOT_FOUND", 404)
            body = self.post_body(is_page)
            action, scope = body["action"], strategy_key(body["strategy"])
            result = self.store.mutate(action, scope, body["expected_revision"], "html_form" if is_page else "local_api",
                                       settings=body.get("settings"), draft_id=body.get("draft_id"),
                                       draft_hash=body.get("draft_sha256"), active_id=body.get("active_id"),
                                       confirmed=body.get("confirmed"))
            if is_page:
                return self.send_body(303, "text/plain", b"", PAGE + "?" + urlencode({"strategy": scope, "changed": result["config_id"]}))
            self.send_json(201, result)
        except PolicyError as error:
            if is_page and body and body.get("strategy") in {"value", "short_term", "combined"}:
                state = self.store.state(body["strategy"])
                supplied = body.get("settings") if error.code != "STALE_REVISION" else None
                return self.page(state, status=error.status, error=error, supplied=supplied)
            self.error_json(error)
        except (ValueError, sqlite3.Error, OSError):
            self.send_json(503, {"error": "CONFIG_STORE_UNAVAILABLE"})


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--port", type=int, default=0)
    cli.add_argument("--db", type=Path, required=True)
    args = cli.parse_args()
    db = args.db.resolve()
    if not db.is_relative_to(HERE) or db == HERE:
        cli.error("The writable database must be inside the wave5 workspace.")
    store = SimulationPolicies(db)
    try:
        store.initialize()
    except (ValueError, sqlite3.Error, OSError) as error:
        cli.exit(2, f"Cannot initialize user configuration store: {error}\n")
    web = BASE / "apps/web"
    index = (web / "index.html").read_text()
    html = ("text/html", index.encode())
    assets = {"/apps/web/": html, "/apps/web/index.html": html,
              "/apps/web/app.js": ("text/javascript", overlay_app((web / "app.js").read_text()).encode()),
              "/apps/web/styles.css": ("text/css", (web / "styles.css").read_bytes()),
              "/apps/web/research-history.css": ("text/css", (web / "research-history.css").read_bytes()),
              "/apps/web/user-config.css": ("text/css", (HERE / "user-config.css").read_bytes()),
              "template": template(index)}
    factory = partial(Handler, store=store, csrf=token_urlsafe(32), assets=assets, directory=str(BASE),
                      history_db=LEGACY, run_id=LEGACY_RUN)
    with ThreadingHTTPServer(("127.0.0.1", args.port), factory) as server:
        print(f"http://127.0.0.1:{server.server_port}{PAGE}", flush=True)
        server.serve_forever()


if __name__ == "__main__":
    main()
