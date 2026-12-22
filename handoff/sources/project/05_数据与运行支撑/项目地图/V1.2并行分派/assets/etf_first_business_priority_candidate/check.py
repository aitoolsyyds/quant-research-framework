"""Audit the intersection of actually received 05 marks, the 02 ETF pool and 03 approval."""
from contextlib import closing
from datetime import datetime, timedelta
from hashlib import file_digest
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory


HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
PROJECT = LANES.parents[2]
PORTAL = PROJECT / "05_数据与运行支撑/Investment_OS_2.0"
LOCAL = PORTAL / "local"
SELECT = LANES / "selection/selection.py"
SCORE_CONTROL = SELECT.with_name("etf_control.json")
SPY = "SHARADAR:118691"
DAY = "2026-12-08"
JULY = "2021-07-30"
REVIEW = LANES / "research/wave31/ETF_CLOSE_REVIEW.json"
PREVIEW = LANES / "portal/wave30/moderator_canonical/reopen1_spy-etf-close-20210730.json"
sys.path.insert(0, str(PORTAL))

from domains.data_support import close_batches
from domains.user_config import etf_research, managed_close, managed_open_sources, replay


def require(condition, evidence):
    if not condition:
        raise RuntimeError(evidence)


def read(path):
    return json.loads(path.read_bytes())


def pin(path):
    with path.open("rb") as f:
        checksum = file_digest(f, "sha256").hexdigest()
    return {"path": str(path.relative_to(PROJECT)), "sha256": checksum}


def bound(ref):
    path = PROJECT / ref["path"]
    require(pin(path)["sha256"] == ref["sha256"], ref)
    return path


def ro(path):
    require(not any(path.with_name(path.name + suffix).exists() for suffix in ("-wal", "-journal")), path)
    return closing(sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True))


def invoke(arguments, cwd, scratch, *, reason=None):
    argv = [sys.executable, "-B", *map(str, arguments)]
    actual = subprocess.run(argv, cwd=cwd, check=False, text=True, capture_output=True, timeout=30)
    body = json.loads(actual.stdout)
    require(not actual.stderr and actual.returncode == (2 if reason else 0)
            and (reason is None or body.get("reason") == reason), (actual.returncode, body, actual.stderr))
    return {"exit": actual.returncode, "argv": [
        value.replace(str(scratch), "<private>").replace(str(PROJECT), "<project>") for value in argv[2:]], "body": body}


def captures(quote_db, authority):
    with ro(quote_db) as db:
        rows = [json.loads(body) for body, in db.execute(
            "SELECT body FROM portal_records WHERE kind=? ORDER BY id", (close_batches.KIND,))]
    require({row["proof"]["batch_id"] for row in rows} == set(authority["batches"]), "05 coverage changed")
    return [{"id": row["proof"]["batch_id"], "receipt": row["proof"]["source_received_at"],
             "registered": row["registered_at"], "provider_first_published": row["proof"]["vendor_first_published_at"],
             "pairs": [[rev["security_id"], rev["session_date"]] for rev in row["revisions"]]} for row in rows]


def effective_at(db_path, cuts):
    store = replay.shared_store(db_path)
    with ro(db_path) as db:
        replay.verify_namespace(store, db)
        versions = store.scope_records(db, "etf")
        results = {}
        for name, at in cuts.items():
            try:
                value = replay.effective(store, db, "etf", at)
            except replay.Rejected as error:
                results[name] = {"at": at, "version": None, "reason": error.code, "details": error.evidence}
            else:
                results[name] = {"at": at, "version": value["config_id"]}
        return {"version_count": len(versions), "reads": results}


def main():
    catalog = read(SCORE_CONTROL)
    historical = read(REVIEW)
    archived_preview = read(PREVIEW)
    prior_packet = bound(historical["packet"])
    original_score = bound(catalog["refs"]["original_02_receipt"])
    registry = managed_close.registry()
    authority = close_batches.authority()
    sources = [REVIEW, PREVIEW, prior_packet, SCORE_CONTROL, SELECT.with_name("etf_intake.py"),
               original_score, close_batches.AUTHORITY, etf_research.CATALOG, managed_close.REGISTRY,
               Path(close_batches.__file__), Path(etf_research.__file__), Path(replay.__file__),
               LOCAL / "data_support/quote_batches.sqlite3", LOCAL / "policies.sqlite3"]
    pins = [pin(path) for path in sources]
    authorized_ids = set(authority["allowed_instruments"].values())
    research_ids = {row["instrument_id"] for row in catalog["pool"]["members"]}
    capture_rows = captures(sources[-2], authority)
    day_batch, = [row for row in capture_rows if any(day == DAY for _, day in row["pairs"])]
    spec = authority["batches"][day_batch["id"]]
    src_pin = pin(bound(spec["receipt"]))
    payload_pin = pin(bound(spec["payload"]))
    registered = day_batch["registered"]
    before = (datetime.fromisoformat(registered) - timedelta(microseconds=1)).isoformat()
    open_at, closes = managed_open_sources.session_times(registry["calendar"], DAY)
    stock_close = closes[DAY]
    require(research_ids == {SPY} and historical["instrument_id"] == SPY
            and not read(etf_research.CATALOG)["packets"] and not registry["runs"], "ETF/current authority changed")
    preview_evidence = archived_preview["data"]["evidence"]
    require(archived_preview["status"] == "available" and preview_evidence["instrument_id"] == SPY
            and preview_evidence["historical_project_intake_at"] is None
            and preview_evidence["current_formal_etf_run_id"] is None
            and preview_evidence["source_run_id"] == historical["source_run_id"]
            and preview_evidence["source_ledger_id"] == historical["last_ledger_id"], "2021 custody changed")
    cuts = {"2021_final_research_cut": historical["window"][-1], "2026_session_open": open_at,
            "2026_session_close": stock_close, "2026_batch_first_visible": registered}
    with TemporaryDirectory(prefix="native-etf-", dir=HERE) as temp:
        scratch = Path(temp)
        quote_db, policy_db = [Path(shutil.copyfile(path, scratch / path.name)) for path in sources[-2:]]
        cpins = [pin(quote_db)["sha256"], pin(policy_db)["sha256"]]
        policy = effective_at(policy_db, cuts)

        def close_at(session, cutoff, reason=None):
            return invoke(("-m", "domains.data_support.close_batches", "read-session", "--state", scratch,
                           "--session", session, "--as-of", cutoff), PORTAL, scratch, reason=reason)

        def score_at(cutoff, reason=None):
            return invoke((SELECT, "--etf-research-case", catalog["positive_case_id"], "--as-of", cutoff),
                          PROJECT, scratch, reason=reason)

        def offer(path):
            return invoke(("-m", "domains.user_config.replay", "--policy-db", policy_db, "start", "--policy-scope", "etf",
                           "--packet", path, "--packet-sha256", pin(path)["sha256"]), PORTAL, scratch,
                          reason="ETF_HISTORICAL_PACKET_NOT_APPROVED")

        current = {"05_at_open": close_at(DAY, open_at, "CLOSE_BATCH_NOT_VISIBLE"),
                   "05_at_close": close_at(DAY, stock_close, "CLOSE_BATCH_NOT_VISIBLE"),
                   "05_one_us_before_registration": close_at(DAY, before, "CLOSE_BATCH_NOT_VISIBLE"),
                   "05_at_first_registration": close_at(DAY, registered),
                   "02_at_open": score_at(open_at), "02_at_close": score_at(stock_close),
                   "03_offer_exact_02_research_receipt": offer(original_score)}
        earlier = {"05_at_historical_close": close_at(JULY, historical["window"][-1], "CLOSE_BATCH_NOT_VISIBLE"),
                   "05_at_current_source_cut": close_at(JULY, registered, "CLOSE_BATCH_NOT_VISIBLE"),
                   "02_latest_research_pool_at_historical_close": score_at(historical["window"][-1],
                                                                           "ETF_RESEARCH_POOL_NOT_YET_EFFECTIVE"),
                   "03_offer_original_2021_research_packet": offer(prior_packet)}
        require(cpins == [pin(quote_db)["sha256"], pin(policy_db)["sha256"]] and set(scratch.iterdir()) == {quote_db, policy_db},
                "Native probes changed private SQLite state")
    for key in ("02_at_open", "02_at_close"):
        observed = current[key]["body"]
        require(observed["instrument"]["instrument_id"] == SPY and observed["status"] == "ETF_RESEARCH_SCORE_ACCEPTED"
                and observed["analysis_target"] is None and observed["order_target"] is None
                and observed["decision_at"] is None and observed["execution_eligible"] is False, observed)
    registered_day = current["05_at_first_registration"]["body"]
    marks = {row["security_id"] for row in registered_day["revisions"]}
    require(registered_day["marks_only"] is True and marks == authorized_ids and not marks.intersection(research_ids),
            "05/02 actual exact membership changed")
    require(pins == [pin(path) for path in sources] and src_pin == pin(bound(spec["receipt"]))
            and payload_pin == pin(bound(spec["payload"])), "Source files changed")
    result = {
        "status": "HELD_NO_EXACT_APPROVED_ETF_05_02_03_HANDOFF",
        "scope": "registered 05 market receipts; frozen native ETF research pool; native 03 ETF/current registries",
        "pins": pins + [src_pin, payload_pin], "cuts": cuts, "05_receipt_inventory": capture_rows,
        "eligible_05_identity_ids": sorted(authorized_ids), "02_actual_research_pool_ids": sorted(research_ids),
        "05_02_identity_intersection": sorted(authorized_ids & research_ids),
        "03_approved_etf_packets": 0, "03_approved_current_runs": 0, "03_etf_native_policy": policy,
        "candidates": {"SPY_2026-12-08": current,
                       "SPY_2021-07-30": {"checks": earlier, "archived_original_04_custody": preview_evidence}},
        "formal_writes": 0, "private_sqlite_changed": False,
    }
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
