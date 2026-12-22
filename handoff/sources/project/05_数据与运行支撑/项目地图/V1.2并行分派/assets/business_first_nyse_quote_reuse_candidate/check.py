"""Read retained NYSE chart bytes and exercise the native stock admission boundaries."""
from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo


HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
PROJECT = LANES.parents[2]
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
LOCAL = PORTAL / "local"
QUOTE_DB = LOCAL / "data_support/quote_batches.sqlite3"
POLICY_DB = LOCAL / "policies.sqlite3"
DAY = "2026-12-04"
DATA_C = LANES / "research/wave10/quote_gap.json"
DATA_M = LANES / "research/wave6/captured/nyse_opening_2026-12-04.json"
RECEIPT_M = DATA_M.with_name("manifest.json")
IDENTITY = LANES / "selection/wave25/verification.json"
P1 = LANES / "execution/continuous_paper.py"
P1_TARGET = LANES / "execution/wave21/moderator_20261208_1435/approved_p1_target.json"
sys.path.insert(0, str(PORTAL))

from domains.data_support import close_batches, managed_open_market
from domains.historical_performance import managed_close as reports
from domains.user_config import managed_close, managed_open_sources, replay


def require(condition, detail):
    if not condition:
        raise RuntimeError(detail)


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    raw = path.read_bytes()
    return {"path": str(path.relative_to(PROJECT)), "sha256": sha256(raw).hexdigest()}


def refuse(call, reason):
    try:
        call()
    except (ValueError, replay.Rejected) as error:
        require(getattr(error, "code", str(error)) == reason, str(error))
        return {"reason": reason, "evidence": getattr(error, "evidence", {})}
    raise RuntimeError(f"expected refusal {reason}")


def invoke(args, cwd, scratch, reason=None, *, stderr_reason=False):
    proc = subprocess.run([sys.executable, "-B", *map(str, args)], cwd=cwd, capture_output=True, text=True, timeout=30)
    require(proc.returncode == (2 if reason else 0), (proc.returncode, proc.stderr, proc.stdout))
    body = {"reason": proc.stderr.strip()} if stderr_reason else json.loads(proc.stdout)
    require((not proc.stdout if stderr_reason else not proc.stderr) and
            (reason is None or body.get("reason") == reason), (body, proc.stderr))
    return {"exit": proc.returncode, "body": body, "argv": [
        str(a).replace(str(scratch), "<private>").replace(str(PROJECT), "<project>") for a in args]}


def chart(rows, symbol, archive_at, security, open_at):
    require(all(row["symbol"] == symbol and row["mic"] == "XNYS" and row["tradeDate"][:10] == DAY for row in rows),
            "Wrong source series")
    times = [datetime.fromisoformat(row["tradeDate"]).replace(tzinfo=ZoneInfo("America/New_York")) for row in rows]
    require(sorted(set(times)) == times and datetime.fromisoformat(archive_at) > times[-1], "Source clocks changed")
    price, = {Decimal(str(row["price"])) for row in rows}
    total, = {row["quantity"] for row in rows}
    present = set().union(*(row.keys() for row in rows))
    missing = {"trade_event_id", "trade_condition", "observed_at", "disseminated_at", "source_first_available_at",
               "market_status_at_open", "halted_at_open", "corrects_event_id", "cancel_or_correction_seen", "capacity"}
    require(price > 0 and total > 0 and not present.intersection(missing), "Chart no longer has only minute summaries")
    points = [{"minute_utc": time.astimezone(timezone.utc).isoformat(),
               "paired_avg": row["avgPairedQty"], "imbalance_avg": row["avgImbalanceQty"],
               "book_clearing_price_avg": str(row["avgBookClearingPrice"])} for time, row in zip(times, rows, strict=True)]
    start = next(row for row in points if datetime.fromisoformat(row["minute_utc"]) == datetime.fromisoformat(open_at))
    return {"symbol": symbol, "security_id": security, "venue": "XNYS", "rows": len(rows),
            "chart_price_usd_repeated_even_before_open": str(price), "chart_quantity_repeated_even_before_open": total,
            "scheduled_open_row": start, "minute_rows": points, "columns": sorted(present),
            "missing_native_open_columns": sorted(missing), "archive_known_by_utc": archive_at,
            "native_event_at": None, "historical_project_open_receipt_at": None,
            "executable_target_quantity": None, "eligible_execution_price": None}


def custody(scratch, specs, open_at, close_at, source_at):
    native_policy = scratch / POLICY_DB.name
    close_db = scratch / QUOTE_DB.name
    for path in (POLICY_DB, QUOTE_DB):
        require(not any(path.with_name(path.name + suffix).exists() for suffix in ("-wal", "-journal")), path)
    shutil.copyfile(POLICY_DB, native_policy)
    shutil.copyfile(QUOTE_DB, close_db)
    original = [pin(native_policy), pin(close_db)]
    market = ("-m", "domains.data_support.close_batches", "read-session", "--state", scratch, "--session", DAY, "--as-of")
    marks = {"open": invoke([*market, open_at], PORTAL, scratch, "CLOSE_BATCH_NOT_VISIBLE"),
             "close": invoke([*market, close_at], PORTAL, scratch, "CLOSE_BATCH_NOT_VISIBLE"),
             "first_visible": invoke([*market, source_at], PORTAL, scratch)}
    for path, key in [(DATA_C, "C"), (DATA_M, "M")]:
        signature_sha = pin(path)["sha256"]
        authority_refusal = invoke(("-m", "domains.user_config.replay", "--policy-db", native_policy,
                                    "start", "--policy-scope", "value", "--packet", path, "--packet-sha256", signature_sha),
                                   PORTAL, scratch, "HISTORICAL_PACKET_NOT_APPROVED")
        p1_refusal = invoke((P1, "--db", scratch / f"{key}-p1.sqlite3", "submit", "--target", P1_TARGET,
                             "--market", path, "--market-sha256", signature_sha, "--context", "day1"),
                            PROJECT, scratch, "P1_PROFILE_TARGET_NOT_APPROVED", stderr_reason=True)
        native_bound_receipt = specs[key]["source_request"]
        specs[key]["native_05_chart_as_signed_receipt"] = refuse(
            lambda: managed_open_sources.signed_payload(native_bound_receipt, managed_open_market.SOURCE_ROLE, {}),
            "OPEN_INPUT_INVALID_SIGNED_ENVELOPE")
        specs[key]["native_03_historical_packet"] = authority_refusal
        specs[key]["native_03_isolated_profile_input"] = p1_refusal
        # The real chart's hash is used as a lookup only. No 03 run ID was issued for either chart.
        specs[key]["native_04_chart_hash_lookup"] = invoke(
            ("-m", "domains.historical_performance.managed_close", "--state-dir", scratch, "--source",
             specs[key]["source_request"]["url"], "--run-id", signature_sha, "--session", DAY, "--export-03"),
            PORTAL, scratch, "MANAGED_CLOSE_SOURCE_NOT_REGISTERED")
    require([pin(native_policy), pin(close_db)] == original and set(scratch.iterdir()) == {native_policy, close_db},
            "Rejected calls wrote SQLite state")
    return marks


def main():
    current = managed_close.registry()
    origin = current["calendar"]
    paths = [DATA_C, DATA_M, RECEIPT_M, IDENTITY, P1_TARGET, P1, POLICY_DB, QUOTE_DB,
             close_batches.AUTHORITY, managed_close.REGISTRY, reports.CATALOG, replay.CATALOG, Path(replay.__file__),
             PROJECT / origin["schedule"]["path"], PROJECT / origin["authority"]["path"]]
    pins = [pin(path) for path in paths]
    c = read(DATA_C)
    m = read(RECEIPT_M)
    cref = c["requests"]["nyse_12-04-2026"]
    mref = m["requests"]["nyse_opening_2026-12-04"]
    require(cref["status"] == mref["status"] == 200 and pin(DATA_M)["sha256"] == mref["sha256"],
            "Archive response drift")
    require(all("auctionType=OPENING" in ref["url"] and "tradeDate=12-04-2026" in ref["url"] for ref in (cref, mref)),
            "Wrong auction observation")
    ids = {r["ticker_at_judgment"]: r["security_id"] for r in read(IDENTITY)["case_results"]}
    permission = close_batches.authority()
    calendar_refusal = refuse(lambda: managed_open_sources.session_times(origin, DAY), "OPEN_INPUT_NOT_XNYS_CORE_SESSION")
    schedule = managed_close.sessions(origin, include_previous=True)
    anchor = managed_close.reference(origin["schedule"])["boundary_anchors"][DAY]
    open_at = anchor["open_at"]
    require(anchor["date"] == DAY and anchor["close_at"] == schedule[DAY], "NYSE prior-session anchor changed")
    specs = {"C": {**chart(cref["payload"], "C", c["captured_at_utc"], ids["C"], open_at),
                   "source_request": {k: v for k, v in cref.items() if k != "payload"},
                   "body_custody": "JSON payload in sealed probe with reported HTTP digest; raw transport bytes not stored"},
             "M": {**chart(read(DATA_M), "M", m["captured_through_utc"], ids["M"], open_at),
                   "source_request": mref,
                   "body_custody": "raw saved body verifies against original manifest; capture bounded by manifest"}}
    require(not current["runs"] and not reports.catalog()["current_sources"]
            and ids["C"] not in permission["allowed_instruments"].values()
            and ids["M"] not in permission["allowed_instruments"].values(), "New canonical coverage requires review")
    license_test = refuse(lambda: managed_open_market.feed_authority(permission, {}), "05_OPEN_NO_APPROVED_ORIGINAL_OPEN_FEED")
    with closing(sqlite3.connect(QUOTE_DB.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
        visibility = [json.loads(body)["registered_at"] for body, in db.execute(
            "SELECT body FROM portal_records WHERE kind=? AND id=?", (close_batches.KIND, "sharadar-20261208-052350-original"))]
    first_visible, = visibility
    with TemporaryDirectory(prefix="nyse-readback-", dir=HERE) as tmp:
        marks = custody(Path(tmp), specs, open_at, schedule[DAY], first_visible)
    close = marks["first_visible"]["body"]
    require(close["marks_only"] and len(close["revisions"]) == 2 and all(
        row["security_id"] not in {ids["C"], ids["M"]} for row in close["revisions"]), "NYSE marks unexpectedly present")
    require(pins == [pin(path) for path in paths], "Source files changed")
    receipt = {"status": "HELD_C_AND_M_NO_LICENSED_NATIVE_OPEN_OR_REPORT", "pins": pins, "session": DAY,
               "scheduled_open_utc": open_at, "scheduled_close_utc": schedule[DAY], "candidates": specs,
               "native_05_feed_authority": license_test, "native_current_open_calendar": calendar_refusal,
               "native_05_licensed_close_control": marks,
               "04_current_source_rows": 0, "new_real_03_runs": 0, "new_04_reports": 0,
               "rejection_scope": "local chart archives and current pinned authorities; P1 target used solely to check its synthetic-only market scope"}
    print(json.dumps(receipt, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
