"""Serve the local preview on loopback only; no external dependencies."""
import argparse
from contextlib import closing
import fcntl
from functools import partial
from hashlib import sha256
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import re
from secrets import token_urlsafe
import sqlite3
from urllib.parse import parse_qs, urlsplit


ROOT = Path(__file__).resolve().parent
LOCAL_STATE = ROOT / "local"
HISTORY_API = "/api/research-history"
HISTORY_PAGE = "/apps/web/research-history"
CLOSE_REPORT_API = "/api/research-close"
CLOSE_OBSERVATION_API = "/api/research-close-observation"
CLOSE_WORKER_API = "/api/research-close-worker"
CLOSE_INBOX_PAGE = "/apps/web/research-close-local-inbox"
ADMITTED_REPORT_PAGE = "/apps/web/admitted-research-history"
ADMITTED_REPORT_API = "/api/admitted-research-history/"
ASSET_RESEARCH_PREVIEW_ROUTES = ("/api/asset-research-preview", "/apps/web/asset-research-preview")


def history_view(path, run_id):
    def record(db, item_id, kind):
        row = db.execute("SELECT body, digest FROM items WHERE id = ? AND kind = ?",
                         (item_id, kind)).fetchone()
        if row is None or sha256(row[0].encode()).hexdigest() != row[1]:
            raise ValueError("Invalid history record")
        return json.loads(row[0])

    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("BEGIN")
        run = record(db, run_id, "run")
        report = record(db, run["report_id"], "report")
        ledger = record(db, run["ledger_id"], "ledger")
        card = record(db, run["card_id"], "card")
        config = record(db, run["config_id"], "config")
        if (run["scope"] != "synthetic_only" or ledger["scope"] != "synthetic_only"
                or report["scope"] != "synthetic_actual_03_handoff"
                or card["purpose"] != "synthetic_only" or config["status"] != "effective"
                or ledger["ledger_id"] != report["ledger_id"] or ledger["card_id"] != card["card_id"]
                or card["instrument_id"] != ledger["instrument_id"]
                or not config["account_id"] == ledger["account_id"] == run["account_id"]):
            raise ValueError("History scope or bindings mismatch")
        return {
            "run_id": run_id, "scope": run["scope"], "config_id": run["config_id"],
            "ledger_id": run["ledger_id"], "instrument_id": card["instrument_id"],
            "decision": card["decision"], "evidence_ids": card["evidence_ids"],
            "target_id": ledger["target_id"], "quantity": ledger["quantity"], "cash": ledger["cash"],
            "order_status": ledger["status"], "nav": report["closing_nav"], "fee": report["fees"],
            "net_return_pct": report["net_return_pct"], "currency": report["currency"],
            "valuation_as_of": report["valuation_as_of"],
        }


class PortalHandler(SimpleHTTPRequestHandler):
    def __init__(self, *args, history_db=None, run_id=None, opportunities_db=None,
                 research_close_source=None, research_close_worker_db=None, state_dir=LOCAL_STATE,
                 asset_research_preview=False, close_inbox_db=None, **kwargs):
        self.research_close_source = research_close_source
        self.research_close_worker_db = research_close_worker_db
        self.close_inbox_db = close_inbox_db
        self.state_dir = state_dir
        self.asset_research_preview = asset_research_preview
        self.history_db = history_db
        self.run_id = run_id
        self.opportunities_db = opportunities_db
        super().__init__(*args, **kwargs)

    def do_GET(self):
        url = urlsplit(self.path)
        if url.path in ASSET_RESEARCH_PREVIEW_ROUTES:
            if not self.asset_research_preview:
                return self.send_json(404, {"error": "ASSET_RESEARCH_PREVIEW_DISABLED"})
            from domains.historical_performance import asset_research_routes

            return asset_research_routes.get(self, url, self.state_dir,
                                             (ROOT / "apps/web/index.html").read_text(encoding="utf-8"))
        if url.path == ADMITTED_REPORT_PAGE or url.path.startswith(ADMITTED_REPORT_API):
            from domains.historical_performance import admitted_routes

            return admitted_routes.get(self, url, self.state_dir,
                                       (ROOT / "apps/web/index.html").read_text(encoding="utf-8"))
        if url.path == CLOSE_INBOX_PAGE:
            from domains.historical_performance import close_inbox

            return close_inbox.get(self, url, self.close_inbox_db, self.research_close_worker_db,
                                   (ROOT / "apps/web/index.html").read_text(encoding="utf-8"))
        if url.path == CLOSE_WORKER_API:
            from domains.historical_performance import worker_status

            return worker_status.get(self, url, self.research_close_worker_db)
        if url.path == CLOSE_REPORT_API:
            from domains.historical_performance import close_reports

            return close_reports.get(self, url, self.research_close_source)
        if url.path == CLOSE_OBSERVATION_API:
            from domains.historical_performance import close_observation

            return close_observation.get(self, url)
        if url.path == "/api/simulation/latest":
            return self.simulation_history()
        if (url.path == HISTORY_PAGE or url.path == HISTORY_API
                or url.path.startswith(HISTORY_API + "/")):
            return self.research_history(url)
        if self.opportunities_db:
            from domains.opportunities import routes

            if routes.matches(url.path):
                return routes.get(self, url, self.opportunities_db,
                                  (ROOT / "apps/web/index.html").read_text(encoding="utf-8"))
        return super().do_GET()

    def do_HEAD(self):
        path = urlsplit(self.path).path
        if (path in (CLOSE_REPORT_API, CLOSE_OBSERVATION_API, CLOSE_WORKER_API, CLOSE_INBOX_PAGE,
                     ADMITTED_REPORT_PAGE, *ASSET_RESEARCH_PREVIEW_ROUTES)
                or path.startswith(ADMITTED_REPORT_API)):
            return self.do_GET()
        if self.opportunities_db:
            from domains.opportunities import routes

            if routes.matches(urlsplit(self.path).path):
                return self.do_GET()
        return super().do_HEAD()

    def reject_write(self):
        path = urlsplit(self.path).path
        if (path in (CLOSE_REPORT_API, CLOSE_OBSERVATION_API, CLOSE_WORKER_API, CLOSE_INBOX_PAGE,
                     ADMITTED_REPORT_PAGE, *ASSET_RESEARCH_PREVIEW_ROUTES)
                or path.startswith(ADMITTED_REPORT_API)):
            return self.send_body(405, "application/json", b'{"error":"READ_ONLY"}', allow="GET, HEAD")
        if self.opportunities_db:
            from domains.opportunities import routes

            if routes.matches(urlsplit(self.path).path):
                return self.send_body(405, "application/json", b'{"error":"READ_ONLY"}', allow="GET, HEAD")
        self.send_error(405)

    do_POST = do_DELETE = do_PATCH = do_PUT = reject_write

    def send_head(self):
        # Server inputs, sealed references, and user's mutable settings are not web assets.
        path = Path(self.translate_path(self.path))
        private = (ROOT / "domains", LOCAL_STATE)
        if any(candidate.is_relative_to(folder) for candidate in (path, path.resolve()) for folder in private):
            self.send_error(404)
            return None
        return super().send_head()

    def simulation_history(self):
        if not self.history_db:
            status, result = 404, {"error": "SIMULATION_HISTORY_UNAVAILABLE"}
        else:
            try:
                result = history_view(self.history_db, self.run_id)
                status = 200
            except (OSError, ValueError, KeyError, sqlite3.Error):
                status, result = 409, {"error": "SIMULATION_HISTORY_INVALID"}
        self.send_json(status, result)

    def research_history(self, url):
        from domains.historical_performance import data as research
        from domains.historical_performance import page as research_page

        is_page = url.path == HISTORY_PAGE

        def error(status, code, message):
            if is_page:
                self.send_body(status, "text/plain", message.encode())
            else:
                self.send_json(status, {"error": code})

        try:
            params = parse_qs(url.query, keep_blank_values=True, strict_parsing=True, max_num_fields=3)
            allowed = {"strategy", "decision_at", "window"} if is_page else (
                {"window"} if url.path == HISTORY_API else {"decision_at", "window"})
            if set(params) - allowed or any(len(values) != 1 for values in params.values()):
                raise ValueError("Unexpected historical query parameters")
            decision_at = params.get("decision_at", [""])[0] or None
        except ValueError:
            return error(400, "INVALID_QUERY", "无法识别历史研究查询条件。")
        if decision_at is not None:
            try:
                research.instant(decision_at)
            except (ValueError, OverflowError):
                return error(400, "INVALID_DECISION_AT", "请输入含时区的 ISO 8601 时间。")

        try:
            catalog = research.windows()
            window = params.get("window", [research.DEFAULT_WINDOW])[0]
            if window not in catalog:
                return error(404, "HISTORICAL_WINDOW_NOT_FOUND", "未找到该历史窗口。")
            entries = research.window_entries(window, catalog)
            if url.path == HISTORY_API:
                return self.send_json(200, {
                    "window": window,
                    "windows": [{"key": key, "label": entry["label"]} for key, entry in catalog.items()],
                    "strategies": [{"key": key, "label": entry.label} for key, entry in entries.items()],
                })
            key = (params.get("strategy", ["combined"])[0] if is_page else
                   url.path.removeprefix(HISTORY_API + "/"))
            if key not in entries:
                return error(404, "HISTORICAL_STRATEGY_NOT_FOUND", "未找到该历史策略。")
            payload = research.single_view(entries[key], decision_at)
            if not is_page:
                return self.send_json(200, payload)
            template = research_page.shell((ROOT / "apps/web/index.html").read_text(encoding="utf-8"))
            body = research_page.render(
                template, payload, entries, decision_at is not None, window, catalog,
                asset_preview_href=ASSET_RESEARCH_PREVIEW_ROUTES[1] if self.asset_research_preview else None)
            self.send_body(200, "text/html", body.encode())
        except (OSError, KeyError, sqlite3.Error):
            error(503, "HISTORY_UNAVAILABLE", "历史研究账本暂时无法读取。")
        except ValueError:
            error(409, "HISTORY_BINDING_INVALID", "历史研究账本校验失败。")

    def send_json(self, status, result):
        self.send_body(status, "application/json", json.dumps(result, ensure_ascii=False).encode())

    def send_body(self, status, content_type, body, location=None, *, allow=None):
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
        if allow:
            self.send_header("Allow", allow)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)


def main():
    from domains.opportunities.routes import initialize as initialize_opportunities
    from domains.user_config.page import template
    from domains.user_config.routes import UserConfigRoutes
    from domains.user_config.store import SimulationPolicies

    class Application(UserConfigRoutes, PortalHandler):
        pass

    parser = argparse.ArgumentParser(description='Investment OS local preview')
    parser.add_argument('--port', type=int, default=8765)
    parser.add_argument('--history-db', type=Path)
    parser.add_argument('--run-id')
    parser.add_argument('--state-dir', type=Path, default=LOCAL_STATE)
    parser.add_argument('--research-close-source', type=Path,
                        help='Opt in to a sealed read-only day/week checkpoint manifest.')
    parser.add_argument('--research-close-worker-db', type=Path,
                        help='Opt in to a read-only local daily-close worker journal.')
    parser.add_argument("--asset-research-preview", action="store_true",
                        help="Expose a separately stored, isolated asset research preview.")
    parser.add_argument("--research-close-inbox-db", type=Path,
                        help="Read a local close-worker inbox without enabling delivery.")
    args = parser.parse_args()
    if bool(args.history_db) != bool(args.run_id) or (args.run_id and not re.fullmatch(r"[a-f0-9]{64}", args.run_id)):
        parser.error("--history-db and a 64-character --run-id must be provided together")
    data = args.state_dir.resolve()
    if args.asset_research_preview and data == LOCAL_STATE:
        parser.error("Asset research preview requires an explicit isolated state directory.")
    worker_db = args.research_close_worker_db.resolve() if args.research_close_worker_db else None
    inbox_db = args.research_close_inbox_db
    if inbox_db is not None:
        if worker_db is None or inbox_db.is_symlink():
            parser.error("A local inbox requires a worker journal and an inbox file without symlinks.")
        inbox_db = inbox_db.resolve()
        if inbox_db.is_relative_to(ROOT) and not inbox_db.is_relative_to(LOCAL_STATE):
            parser.error("Close inbox must be inside local/ or outside the Portal directory.")
    if worker_db and worker_db.is_relative_to(ROOT) and not worker_db.is_relative_to(LOCAL_STATE):
        parser.error('Close-worker journal must be inside local/ or outside the Portal directory.')
    if data.is_relative_to(ROOT) and not data.is_relative_to(LOCAL_STATE):
        parser.error("State must be inside local/ or outside the Portal directory.")
    if args.state_dir == LOCAL_STATE and data != LOCAL_STATE:
        parser.error("The default local state directory must not be a symbolic link.")
    try:
        data.mkdir(mode=0o700, parents=True, exist_ok=True)
        policies, opportunities, lock = (data / name for name in ("policies.sqlite3", "opportunities.sqlite3", ".initialize.lock"))
        if any(path.is_symlink() for path in (policies, opportunities, lock)):
            raise ValueError("Portal state must use local files, not symbolic links.")
        store = SimulationPolicies(policies)
        with lock.open("a") as lease:
            fcntl.flock(lease, fcntl.LOCK_EX)
            store.initialize()
            initialize_opportunities(opportunities)
        policy_template = template((ROOT / "apps/web/index.html").read_text(encoding="utf-8"))
    except (OSError, ValueError, sqlite3.Error) as error:
        parser.exit(2, f"Cannot initialize Portal state: {error}\n")

    handler = partial(Application, directory=str(ROOT), policy_store=store, csrf=token_urlsafe(32),
                      policy_template=policy_template, opportunities_db=opportunities,
                      research_close_source=args.research_close_source, research_close_worker_db=worker_db, state_dir=data,
                      asset_research_preview=args.asset_research_preview, close_inbox_db=inbox_db,
                      history_db=args.history_db.resolve() if args.history_db else None, run_id=args.run_id)
    with ThreadingHTTPServer(('127.0.0.1', args.port), handler) as server:
        print(f'Investment OS: http://127.0.0.1:{server.server_port}/apps/web/', flush=True)
        server.serve_forever()


if __name__ == '__main__':
    main()
