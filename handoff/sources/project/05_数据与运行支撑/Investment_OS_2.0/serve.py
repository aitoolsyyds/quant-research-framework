"""Serve the local preview on loopback only; no external dependencies."""
import sys

if __name__ == "__main__":
    sys.dont_write_bytecode = True

import argparse
import os
from contextlib import closing
from functools import partial
from hashlib import sha256
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
import json
from domains.control.storage import DATABASES, STATE as PORTAL_STATE, verify_state, check_database, guard
from pathlib import Path
import re
from secrets import token_urlsafe
import sqlite3
from urllib.parse import parse_qs, urlsplit


ROOT = Path(__file__).resolve().parent
LOCAL_STATE = PORTAL_STATE
HISTORY_API = "/api/research-history"
HISTORY_PAGE = "/apps/web/research-history"
CLOSE_REPORT_API = "/api/research-close"
CLOSE_OBSERVATION_API = "/api/research-close-observation"
CLOSE_WORKER_API = "/api/research-close-worker"
CLOSE_INBOX_PAGE = "/apps/web/research-close-local-inbox"
WORKSPACE_API = "/api/workspace-snapshot"
ADMITTED_REPORT_PAGE = "/apps/web/admitted-research-history"
ADMITTED_REPORT_API = "/api/admitted-research-history/"
ASSET_RESEARCH_PREVIEW_ROUTES = ("/api/asset-research-preview", "/apps/web/asset-research-preview")
IEX_TRIAL_ROUTES = ("/api/iex-technical-trial", "/apps/web/iex-technical-trial")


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
        if url.path in IEX_TRIAL_ROUTES:
            from domains.historical_performance import iex_technical

            return iex_technical.get(self, url, self.state_dir)
        if url.path == WORKSPACE_API:
            from domains.historical_performance import workspace_snapshot

            return workspace_snapshot.get(self, url)
        if url.path == "/api/dev-version":
            from dev_server import revision

            return self.send_json(200, {"version": revision()})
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
        if (path in (WORKSPACE_API, CLOSE_REPORT_API, CLOSE_OBSERVATION_API, CLOSE_WORKER_API, CLOSE_INBOX_PAGE,
                     ADMITTED_REPORT_PAGE, *ASSET_RESEARCH_PREVIEW_ROUTES, *IEX_TRIAL_ROUTES)
                or path.startswith(ADMITTED_REPORT_API)):
            return self.do_GET()
        if self.opportunities_db:
            from domains.opportunities import routes

            if routes.matches(urlsplit(self.path).path):
                return self.do_GET()
        return super().do_HEAD()

    def reject_write(self):
        path = urlsplit(self.path).path
        if (path in (WORKSPACE_API, CLOSE_REPORT_API, CLOSE_OBSERVATION_API, CLOSE_WORKER_API, CLOSE_INBOX_PAGE,
                     ADMITTED_REPORT_PAGE, *ASSET_RESEARCH_PREVIEW_ROUTES, *IEX_TRIAL_ROUTES)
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
        assets = ROOT / "apps/web"
        if not path.is_relative_to(assets):
            self.send_error(404)
            return None
        target = path / "index.html" if path.is_dir() else path
        if (target.resolve() != target or not target.is_file()
                or target.suffix.lower() not in {".html", ".css", ".js", ".svg", ".ico", ".png", ".woff2"}):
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
            params = parse_qs(url.query, keep_blank_values=True, strict_parsing=True, max_num_fields=5)
            versioned = {"decision_at", "window", "ledger_id", "report_id"}
            allowed = (versioned | {"strategy"} if is_page else
                       {"window"} if url.path == HISTORY_API else versioned)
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
            key = (params.get("strategy", [catalog[window].get("default_strategy", "combined")])[0] if is_page else
                   url.path.removeprefix(HISTORY_API + "/"))
            if key not in entries:
                return error(404, "HISTORICAL_STRATEGY_NOT_FOUND", "未找到该历史策略。")
            payload = research.single_view(entries[key], decision_at)
            report = payload["report"] or {}
            for parameter, field in (("ledger_id", "source_ledger_id"), ("report_id", "report_id")):
                if parameter in params and params[parameter][0] != report.get(field):
                    return error(409, "HISTORICAL_REVISION_MISMATCH", "该链接指定的账本或报告版本不可用。")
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


# Required on every read-only startup and refresh. Optional research tables may coexist.
_STORE_COLUMNS = {
    "policies.sqlite3": {"portal_records": "kind id owner body digest"},
    "opportunities.sqlite3": {
        "opportunity_version": "card_id scope key decision_time imported_at model_fingerprint body",
    },
    "research-integrations/jobs.sqlite3": {
        "disabled": "tool changed_at",
        "jobs": "id operation params status created_at started_at ended_at error artifact artifact_sha256",
        "job_bindings": "id input_sha256",
    },
}


def _check_schema(path, name):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("BEGIN")
        if name == "control.sqlite3":
            from domains.control.service import validate_schema

            validate_schema(db)
            return
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        for table, fields in _STORE_COLUMNS[name].items():
            columns = db.execute(f"PRAGMA table_xinfo({table})").fetchall()
            if table not in tables or [c[1] for c in columns] != fields.split() or not any(c[5] for c in columns):
                raise RuntimeError(f"Unexpected Portal schema: {table}")
        if name == "policies.sqlite3":
            from domains.user_config.store import ACCOUNT, MODE, SCHEMA, SimulationPolicies

            marker = SimulationPolicies.read_record(db, "namespace", SCHEMA)
            if marker != {"schema": SCHEMA, "account_id": ACCOUNT, "mode": MODE}:
                raise RuntimeError("Incompatible policy store")


def check_stores(state, *, create=False):
    verify_state(state)
    for name in DATABASES:
        path = state / name
        check_database(path, create=create)
        if not create and path.stat().st_size < 100:
            raise RuntimeError("Uninitialized Portal database")
    if not create:
        for name in DATABASES:
            _check_schema(state / name, name)


class AccessBoundary:
    """The first handler in the MRO owns all HTTP method decisions."""

    writable = False
    ready = False
    preview = False
    research_writes = False

    def check_stores(self):
        check_stores(self.state_dir)

    def do_GET(self):
        url = urlsplit(self.path)
        path = url.path
        if path.startswith("/api/portal/"):
            from domains.portal.desk import get
            return get(self, url, self.preview)
        if path == "/api/control/status":
            available = self.ready
            if available:
                try:
                    self.check_stores()
                except (OSError, RuntimeError, ValueError, sqlite3.Error):
                    available = False
            return self.send_json(200, {"mode": "write" if self.writable else "read_only",
                                        "scheduler": False, "research_writes": self.research_writes,
                                        "state_at_start": self.ready, "state_available": available})
        if path in ("/", "/apps", "/apps/"):
            return self.send_body(302, "text/plain", b"", location="/apps/web/")
        if path == "/api/dev-version":
            return super().do_GET()
        if path in ("/apps/web/", "/apps/web/index.html") and os.environ.get("PORTAL_DEV_RELOAD") == "1":
            shell = (ROOT / "apps/web/index.html").read_text(encoding="utf-8")
            script = '<script src="/apps/web/live-reload.js" defer></script>'
            return self.send_body(200, "text/html", shell.replace("</head>", script + "</head>").encode())
        if path.startswith("/apps/web/") and (path in ("/apps/web/", "/apps/web/index.html")
                                            or Path(path).suffix in {".css", ".js", ".svg", ".ico"}):
            if self.command == "HEAD":
                return SimpleHTTPRequestHandler.do_HEAD(self)
            return SimpleHTTPRequestHandler.do_GET(self)
        if not self.ready:
            return self.send_json(503, {"error": "STATE_UNAVAILABLE"})
        # These legacy projections resolve registered ledgers independently of state_dir.
        if self.state_dir != PORTAL_STATE and (
                path in (WORKSPACE_API, HISTORY_PAGE, HISTORY_API, CLOSE_OBSERVATION_API, CLOSE_INBOX_PAGE,
                         ADMITTED_REPORT_PAGE, *IEX_TRIAL_ROUTES, "/api/user-config/paper-readiness",
                         "/api/user-config/first-decision")
                or path.startswith((HISTORY_API + "/", ADMITTED_REPORT_API))
                or (path == CLOSE_REPORT_API and "managed_run" in parse_qs(url.query, keep_blank_values=True))):
            return self.send_json(503, {"error": "REGISTERED_STATE_REQUIRED"})
        try:
            self.check_stores()
            if path == "/api/simulation/latest" and self.history_db:
                check_database(self.history_db)
            if path in (CLOSE_WORKER_API, CLOSE_INBOX_PAGE) and self.research_close_worker_db:
                check_database(self.research_close_worker_db)
            if path == CLOSE_INBOX_PAGE and self.close_inbox_db:
                check_database(self.close_inbox_db)
            if path == "/api/workspace":
                from domains.portal import routes as workspace_routes
                return workspace_routes.get(self, url)
            if path == "/api/control/overview":
                from domains.control.service import overview
                return self.send_json(200, overview(self.state_dir))
            return super().do_GET()
        except (OSError, RuntimeError, ValueError, sqlite3.Error):
            return self.send_json(503, {"error": "STATE_UNAVAILABLE"})

    def do_HEAD(self):
        self.do_GET()

    def do_POST(self):
        if urlsplit(self.path).path.startswith("/api/portal/") or urlsplit(self.path).path == "/api/workspace" or not self.writable:
            return self.send_body(405, "application/json", b'{"error":"READ_ONLY"}', allow="GET, HEAD")
        if urlsplit(self.path).path in ("/api/research-tools", "/apps/web/research-tools") and not self.research_writes:
            return self.send_json(403, {"error": "RESEARCH_DISABLED"})
        try:
            self.check_stores()
            return super().do_POST()
        except (OSError, RuntimeError, ValueError, sqlite3.Error):
            return self.send_json(503, {"error": "STATE_UNAVAILABLE"})


class OfflineApplication(AccessBoundary, PortalHandler):
    """The shell can open while the registered disk is offline."""


class StudyPreview(OfflineApplication):
    """No startup of stores, jobs, account APIs or legacy preview handlers."""
    preview = True

    def do_GET(self):
        url = urlsplit(self.path)
        if self.headers.get_all("Host") != ["127.0.0.1:" + str(self.server.server_port)]:
            return self.send_json(403, {"error": "LOCAL_ONLY"})
        if url.path.startswith("/api/") and not url.path.startswith("/api/portal/"):
            return self.send_json(403, {"error": "PREVIEW_ONLY"})
        if url.path == "/apps/web/selection":
            return self.send_body(200, "text/html", (ROOT / "apps/web/research/customer.html").read_bytes())
        if url.path in ("/apps/web/", "/apps/web/index.html", "/apps/web/admin"):
            return self.send_body(200, "text/html", (ROOT / "apps/web/index.html").read_bytes())
        if not (url.path.startswith("/api/portal/") or url.path in ("/", "/apps", "/apps/")
                or re.fullmatch(r"/apps/web/(?:research/)?[A-Za-z-]+\.(?:js|css)", url.path)
                or url.path == "/apps/web/vendor/echarts-6.1.0/echarts.common.min.js"):
            return self.send_json(404, {"error":"NOT_FOUND"})
        return super().do_GET()

    do_PATCH = do_DELETE = do_PUT = AccessBoundary.do_POST

    def log_request(self, code="-", size="-"):
        # Do not keep user queries or credentials in logs.
        pass


def initialize(data):
    """Explicit schema setup. No live ingestion, demonstration rows or server."""
    from domains.control.service import initialize_control
    from domains.opportunities.store import SCHEMA
    from domains.user_config.store import SimulationPolicies
    from domains.research_integrations.store import initialize_jobs

    verify_state(data, initializing=True)
    data.mkdir(mode=0o700, parents=True, exist_ok=True)
    check_stores(data, create=True)
    with guard.external_output_lock(data / ".initialize.lock"):
        check_stores(data, create=True)
        SimulationPolicies(data / "policies.sqlite3").initialize()
        verify_state(data)
        with closing(sqlite3.connect(data / "opportunities.sqlite3")) as db:
            db.executescript(SCHEMA)
        initialize_jobs(data)
        initialize_control(data)
        check_stores(data)


def application(data, writable, research_writes=False):
    """Build the routing layer without creating anything on a read-only start."""
    if research_writes and not writable:
        raise ValueError("Research writes require explicit write mode")
    check_stores(data)
    from domains.research_integrations.routes import ResearchToolsRoutes
    from domains.research_integrations.store import Jobs, JobReader
    from domains.user_config.page import template
    from domains.user_config.routes import UserConfigRoutes
    from domains.user_config.store import SimulationPolicies

    class Application(AccessBoundary, ResearchToolsRoutes, UserConfigRoutes, PortalHandler):
        ready = True

    Application.writable = writable
    Application.research_writes = research_writes
    index = (ROOT / "apps/web/index.html").read_text(encoding="utf-8")
    policy_template = template(index)
    jobs = Jobs(data) if research_writes else JobReader(data)
    return partial(Application, state_dir=data, policy_store=SimulationPolicies(data / "policies.sqlite3"),
                   csrf=token_urlsafe(32), research_jobs=jobs, policy_template=policy_template,
                   tiger_index=index, opportunities_db=data / "opportunities.sqlite3"), jobs


def main(argv=None):
    parser = argparse.ArgumentParser(description='Investment OS local preview', allow_abbrev=False)
    parser.add_argument('--port', type=int, default=8765)
    parser.add_argument('--history-db', type=Path)
    parser.add_argument('--run-id')
    parser.add_argument('--state-dir', type=Path, default=LOCAL_STATE)
    parser.add_argument('--no-close-scheduler', action='store_true',
                        help='Serve the Portal without continuous managed-close checks.')
    parser.add_argument('--research-close-source', type=Path,
                        help='Opt in to a sealed read-only day/week checkpoint manifest.')
    parser.add_argument('--research-close-worker-db', type=Path,
                        help='Opt in to a read-only local daily-close worker journal.')
    parser.add_argument("--asset-research-preview", action="store_true",
                        help="Expose a separately stored, isolated asset research preview.")
    parser.add_argument("--research-close-inbox-db", type=Path,
                        help="Read a local close-worker inbox without enabling delivery.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--research-only", action="store_true", help="Serve only the isolated read-only research Portal.")
    mode.add_argument("--initialize", action="store_true", help="Create schemas explicitly and exit.")
    mode.add_argument("--enable-writes", action="store_true", help="Enable local writes, without scheduling.")
    parser.add_argument("--enable-research-jobs", action="store_true",
                        help="Separate opt-in for the job queue. Requires --enable-writes.")
    args = parser.parse_args(argv)
    if args.enable_research_jobs and not args.enable_writes:
        parser.error("--enable-research-jobs requires --enable-writes")
    if bool(args.history_db) != bool(args.run_id) or (args.run_id and not re.fullmatch(r"[a-f0-9]{64}", args.run_id)):
        parser.error("--history-db and a 64-character --run-id must be provided together")
    data = args.state_dir.absolute()
    if data != data.resolve():
        parser.error("State directory must not be redirected")
    if args.asset_research_preview and data == LOCAL_STATE:
        parser.error("Asset research preview requires an explicit isolated state directory.")

    def direct_database(path):
        if path is None:
            return None
        path = path.absolute()
        if path.is_symlink() or path != path.resolve():
            parser.error("Database input must not be redirected")
        return path

    history_db = direct_database(args.history_db)
    worker_db = direct_database(args.research_close_worker_db)
    inbox_db = direct_database(args.research_close_inbox_db)
    if inbox_db is not None:
        if worker_db is None:
            parser.error("A local inbox requires a worker journal and an inbox file without symlinks.")
        if inbox_db.is_relative_to(ROOT) and not inbox_db.is_relative_to(LOCAL_STATE):
            parser.error("Close inbox must be inside local/ or outside the Portal directory.")
    if worker_db and worker_db.is_relative_to(ROOT) and not worker_db.is_relative_to(LOCAL_STATE):
        parser.error('Close-worker journal must be inside local/ or outside the Portal directory.')
    if data.is_relative_to(ROOT) and not data.is_relative_to(LOCAL_STATE):
        parser.error("State must be inside local/ or outside the Portal directory.")
    if args.state_dir in (ROOT / "local", LOCAL_STATE) and data != LOCAL_STATE:
        parser.error("The default local state directory must not be a symbolic link.")
    jobs = None
    if args.initialize:
        try:
            initialize(data)
        except (OSError, RuntimeError, sqlite3.Error, ValueError) as error:
            parser.exit(2, f"Cannot initialize Portal state: {error}\n")
        return
    try:
        if args.research_only:
            if any((history_db, worker_db, inbox_db, args.asset_research_preview, args.research_close_source)):
                parser.error("Preview does not accept additional business sources")
            handler = StudyPreview
        else:
            handler, jobs = application(data, args.enable_writes, args.enable_research_jobs)
    except (OSError, RuntimeError, sqlite3.Error, ValueError) as error:
        if args.enable_writes or data != LOCAL_STATE:
            parser.exit(2, f"Cannot open Portal state: {error}\n")
        handler = OfflineApplication
    handler = partial(handler, directory=str(ROOT),
                      research_close_source=args.research_close_source, research_close_worker_db=worker_db, state_dir=data,
                      asset_research_preview=args.asset_research_preview, close_inbox_db=inbox_db,
                      history_db=history_db, run_id=args.run_id)
    try:
        with ThreadingHTTPServer(('127.0.0.1', args.port), handler) as server:
            print(f'Investment OS: http://127.0.0.1:{server.server_port}/apps/web/', flush=True)
            server.serve_forever()
    finally:
        if args.enable_research_jobs and jobs is not None:
            jobs.close()


if __name__ == '__main__':
    main()
