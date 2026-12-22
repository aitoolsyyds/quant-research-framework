"""Read public Tiger Trade installation metadata and exercise the project-local P1 boundary."""
from contextlib import closing
from hashlib import sha256
from importlib import metadata, util
import json
from pathlib import Path
import re
import shutil
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory


HERE = Path(__file__).resolve().parent
EXECUTION = HERE.parent
MAP = EXECUTION.parents[1]
PROJECT = MAP.parents[1]
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
NATIVE = PROJECT / "03_风控与交易执行/V1.2自有模拟"
APP = Path("/Applications/Tiger Trade.app")
LICENSE = MAP / "同步记录/2026-12-07_用户配置确认.md"
CATALOG = EXECUTION / "p1_open_evidence.json"
MARKET = EXECUTION / "market_fixture.json"
ENGINE = EXECUTION / "continuous_paper.py"
GUARD = EXECUTION / "p1_send_guard.py"
ARCHIVE = EXECUTION / "acceptance_02/ledger_series.json"
POLICY_DB = PORTAL / "local/policies.sqlite3"
sys.path.insert(0, str(PORTAL))

from domains.user_config import managed_close, replay


def require(condition, detail):
    if not condition:
        raise RuntimeError(detail)


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    return {"path": str(path.relative_to(PROJECT)), "sha256": digest(path)}


def read_db(path):
    require(not any(path.with_name(path.name + suffix).exists() for suffix in ("-wal", "-journal")), path)
    return closing(sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True))


def desktop():
    plist = APP / "Contents/Info.plist"
    fields = ("CFBundleIdentifier", "CFBundleShortVersionString", "CFBundleVersion", "CFBundlePackageType")
    data = {key: subprocess.check_output(["/usr/bin/plutil", "-extract", key, "raw", plist], text=True,
                                         timeout=10).strip() for key in fields}
    shown = subprocess.run(["/usr/bin/codesign", "--display", "--verbose=2", APP],
                           check=True, capture_output=True, text=True, timeout=10).stderr
    signature = dict(line.split("=", maxsplit=1) for line in shown.splitlines()
                     if line.startswith(("Identifier=", "Format=", "TeamIdentifier=")))
    require(data["CFBundleIdentifier"] == signature["Identifier"] == "com.itiger.TigerTrade-Mac", data)
    return {"bundle": str(APP), "public_bundle_fields": data, "local_signature_display": signature}


def runtime():
    packages = {}
    for name in ("tigeropen", "tiger-open", "tiger-openapi"):
        try:
            packages[name] = metadata.version(name)
        except metadata.PackageNotFoundError:
            packages[name] = None
    modules = {name: util.find_spec(name) is not None for name in ("tigeropen", "tiger_open", "tiger_openapi")}
    commands = {cmd: shutil.which(cmd) is not None for cmd in ("tigeropen", "tiger-openapi", "tigertrade")}
    # Inspect application source only. Account configuration stores and user credential paths are outside this inventory.
    sources = [path for root in (PORTAL / "domains", PORTAL / "apps", NATIVE) for path in root.rglob("*")
               if path.suffix in (".py", ".js") and path.is_file()]
    marker = re.compile(r"\b(tigeropen|tigerbrokers|tigertrade|itiger)\b|老虎证券", re.IGNORECASE)
    matches = sorted(str(path.relative_to(PROJECT)) for path in sources if marker.search(path.read_text()))
    store = replay.shared_store(POLICY_DB)
    with read_db(POLICY_DB) as db:
        replay.verify_namespace(store, db)
        kinds = dict(db.execute("SELECT kind,count(*) FROM portal_records GROUP BY kind"))
        tables = [name for name, in db.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")]
    registry = managed_close.registry()
    return {"python": sys.executable, "distributions": packages, "module_discovery": modules, "commands_on_path": commands,
            "application_source_count": len(sources), "adapter_markers": matches,
            "local_paper_namespace": {"account": replay.ACCOUNT, "mode": replay.MODE, "kinds": kinds, "tables": tables},
            "current_approved_managed_runs": len(registry["runs"])}


def run(args, scratch, *, reason=None, as_json=True, cwd=PROJECT):
    command = [sys.executable, "-B", *map(str, args)]
    result = subprocess.run(command, capture_output=True, text=True, cwd=cwd, timeout=25)
    require(result.returncode == (2 if reason else 0), (result.returncode, result.stdout, result.stderr))
    body = json.loads(result.stdout) if as_json else {"reason": result.stderr.strip()}
    require((reason is None or body.get("reason") == reason)
            and (not result.stderr if as_json else not result.stdout), (body, result.stderr))
    return {"exit": result.returncode, "argv": [str(part).replace(str(scratch), "<private>").replace(str(PROJECT), "<project>")
                                                for part in args], "body": body}


def local_interlock(app):
    target = read(CATALOG)["target"]
    archived = read(ARCHIVE)
    require(target["target"]["scope"] == archived["scope"] == "synthetic_only"
            and target["target"]["account_id"] == archived["account_id"] == "SIM-ACCOUNT"
            and target["target"]["execution_profile"] == "P1_GUARDED_OPEN_V1", "Unexpected policy scope")
    with TemporaryDirectory(prefix="tiger-native-", dir=HERE) as tmp:
        scratch = Path(tmp)
        target_file = scratch / "sealed_existing_local_target.json"
        target_file.write_text(json.dumps(target))
        db = scratch / "paper.sqlite3"
        prefix = (ENGINE, "--db", db)
        pending = run((*prefix, "submit", "--target", target_file, "--market", MARKET,
                       "--market-sha256", digest(MARKET), "--context", "day1"), scratch)
        target_id = target["target_id"]
        before = digest(db)
        with read_db(db) as connection:
            open_at, = connection.execute("SELECT opening_at FROM execution_intent WHERE id=?", (target_id,)).fetchone()
        result = {"initial_existing_fixture": {"status": pending["body"]["status"], "target_id": target_id},
                  "refused_public_desktop_bundle_as_opening_evidence": run(
                      (*prefix, "record-opening-evidence", "--target-id", target_id, "--evidence-id",
                       app["public_bundle_fields"]["CFBundleIdentifier"]), scratch,
                      reason="P1_OPENING_EVIDENCE_UNKNOWN", as_json=False),
                  "refused_prior_local_book_as_opening_evidence": run(
                      (*prefix, "record-opening-evidence", "--target-id", target_id, "--evidence-id",
                       archived["latest"]["ledger_id"]), scratch, reason="P1_OPENING_EVIDENCE_UNKNOWN", as_json=False),
                  "refused_open_without_source_evidence": run(
                      (*prefix, "receive-open", "--target-id", target_id, "--event-id", "pending-readonly-audit",
                       "--received-at", open_at), scratch, reason="P1_CURRENT_OPENING_EVIDENCE_MISSING", as_json=False),
                  "refused_fill_without_send_claim": run(
                      (*prefix, "advance", "--target-id", target_id, "--event-id", "unsent-fill-audit",
                       "--kind", "match", "--at", open_at, "--slice", "1"), scratch,
                      reason="SEND_NOT_CLAIMED", as_json=False)}
        reread = run((*prefix, "lookup", "--target-id", target_id), scratch)
        with read_db(db) as connection:
            fills = connection.execute("SELECT count(*) FROM execution_event WHERE fill_id IS NOT NULL").fetchone()[0]
            receipts = connection.execute("SELECT count(*) FROM opening_evidence").fetchone()[0]
        require(pending["body"] == reread["body"] and reread["body"]["status"] == "PENDING"
                and digest(db) == before and fills == receipts == 0, "Fail-closed state changed")
        result.update({"reopened_status": reread["body"]["status"], "source_receipts": receipts, "fills": fills,
                       "pending_store_sha256": before, "unchanged_after_refusals": True,
                       "existing_source_scope": archived["scope"], "existing_source_events": len(archived["events"])})
    return result


def main():
    d10 = next(line for line in LICENSE.read_text().splitlines() if line.startswith("- D10 "))
    protected = [CATALOG, MARKET, ENGINE, GUARD, POLICY_DB, managed_close.REGISTRY, ARCHIVE, LICENSE]
    initial = [pin(path) for path in protected]
    app = desktop()
    inventory = runtime()
    result = local_interlock(app)
    require(initial == [pin(path) for path in protected], "Original files changed")
    approval = {"affirmed_D10": d10.removeprefix("- "), "read_only_account_receipt": None,
                "active_project_adapter": None, "paper_account_receipt": None}
    output = {"status": "HELD_TIGER_APP_PRESENT_PROJECT_READ_ONLY_API_UNVERIFIED",
              "desktop": app, "project_runtime": inventory, "original_offline_interlock": result,
              "authority_and_receipts": approval, "source_pins": initial,
              "Tiger_api_calls": 0, "credential_lookups": 0, "real_orders": 0}
    print(json.dumps(output, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
