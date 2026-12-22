"""Read-only loopback API and local management commands for the isolated Portal store."""
import argparse
from functools import partial
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sqlite3
from urllib.parse import parse_qs, unquote, urlsplit

from history import PortalHistory
from ledger_inputs import normalize_continuous
from performance import require


def response(path, store):
    uri = urlsplit(path)
    parts = uri.path.rstrip("/").split("/")
    query = parse_qs(uri.query, strict_parsing=True)
    if parts == ["", "api", "performance", "configs"]:
        return 200, store.config_history(query["account_id"][0], query["strategy_id"][0],
                                         query["at"][0] if "at" in query else store.now())
    if len(parts) in {5, 6} and parts[:4] == ["", "api", "performance", "runs"]:
        run_id = unquote(parts[4])
        if len(parts) == 5:
            return 200, store.history(run_id)
        if parts[5] == "feedback":
            value = store.feedback(run_id, query["decision_at"][0])
            return 200, {"status": "available", "feedback": value} if value else {"status": "not_yet_available"}
    return 404, {"error": "ROUTE_UNKNOWN"}


class Handler(BaseHTTPRequestHandler):
    def __init__(self, *args, store, **kwargs):
        self.store = store
        super().__init__(*args, **kwargs)

    def do_GET(self):
        try:
            status, result = response(self.path, self.store)
        except KeyError:
            status, result = 400, {"error": "QUERY_REQUIRED"}
        except (OSError, sqlite3.OperationalError):
            status, result = 503, {"error": "HISTORY_UNAVAILABLE"}
        except ValueError as exc:
            if str(exc) == "HISTORY_REFERENCE_MISSING":
                status, result = 404, {"error": "HISTORY_REFERENCE_MISSING"}
            elif str(exc) in {"HISTORY_HASH_MISMATCH", "HISTORICAL_BINDING_MISMATCH"}:
                status, result = 409, {"error": "HISTORY_INTEGRITY_ERROR"}
            else:
                status, result = 400, {"error": "INVALID_REQUEST"}
        except sqlite3.DatabaseError:
            status, result = 409, {"error": "HISTORY_INTEGRITY_ERROR"}
        body = json.dumps(result, ensure_ascii=False).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)


def read_json(path):
    return json.loads(path.read_bytes())


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--db", type=Path, required=True)
    commands = cli.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("serve")
    serve.add_argument("--port", type=int, default=8766)
    draft = commands.add_parser("save-draft")
    draft.add_argument("--config-id", required=True)
    draft.add_argument("--settings", type=Path, required=True)
    activate = commands.add_parser("activate")
    activate.add_argument("--config-id", required=True)
    activate.add_argument("--draft-id", required=True)
    activate.add_argument("--effective-at")
    start = commands.add_parser("start-run")
    start.add_argument("--run-id", required=True)
    start.add_argument("--account-id", required=True)
    start.add_argument("--strategy-id", required=True)
    start.add_argument("--started-at", required=True)
    start.add_argument("--opportunity", type=Path)
    publish = commands.add_parser("publish-continuous")
    publish.add_argument("--run-id", required=True)
    publish.add_argument("--source-ledger", type=Path, required=True)
    publish.add_argument("--source-file-sha256", required=True)
    publish.add_argument("--benchmarks", type=Path)
    publish.add_argument("--supersedes")
    commands.add_parser("history").add_argument("--run-id", required=True)
    args = cli.parse_args()
    store = PortalHistory(args.db)
    try:
        if args.command == "serve":
            with ThreadingHTTPServer(("127.0.0.1", args.port), partial(Handler, store=store)) as server:
                print(f"http://127.0.0.1:{server.server_port}", flush=True)
                server.serve_forever()
            return
        if args.command == "save-draft":
            result = store.save_draft(args.config_id, read_json(args.settings))
        elif args.command == "activate":
            result = store.activate(args.config_id, args.draft_id, args.effective_at)
        elif args.command == "start-run":
            opportunity = read_json(args.opportunity) if args.opportunity else None
            result = store.start_run(args.run_id, args.account_id, args.strategy_id, args.started_at, opportunity)
        elif args.command == "publish-continuous":
            raw = args.source_ledger.read_bytes()
            require(sha256(raw).hexdigest() == args.source_file_sha256, "SOURCE_FILE_HASH_MISMATCH")
            source = json.loads(raw)
            result = store.publish(args.run_id, normalize_continuous(source), source,
                                   read_json(args.benchmarks) if args.benchmarks else None, supersedes=args.supersedes)
        else:
            result = store.history(args.run_id)
    except (OSError, ValueError, KeyError, TypeError, ArithmeticError, sqlite3.Error) as exc:
        cli.exit(2, f"{exc}\n")
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
