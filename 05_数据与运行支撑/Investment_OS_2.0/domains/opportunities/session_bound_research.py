"""Prepare an unsigned XNAS valuation review from the immediately preceding 05 close."""
import argparse
import csv
from datetime import date
from decimal import InvalidOperation
import gzip
from io import StringIO
import json
from domains.t7_storage import STATE as PORTAL_STATE
from pathlib import Path
import sqlite3
import sys


SUPPORT_DIR = Path("05_数据与运行支撑")
PROJECT = next(path for path in Path(__file__).resolve().parents if (path / SUPPORT_DIR / "Investment_OS_2.0").is_dir())
PORTAL = PROJECT / SUPPORT_DIR / "Investment_OS_2.0"
LANES = PROJECT / SUPPORT_DIR / "项目地图/V1.2并行分派"
STATE = PORTAL_STATE / "data_support"
sys.path[:0] = [str(PORTAL), str(LANES / "research"), str(LANES / "selection")]

from current_common_stock_rollover import POLICY_FILE, POLICY_ID, POLICY_SHA, v1
from domains.control import storage
from domains.data_support import calendar_release, close_batches
from domains.user_config import managed_open_sources
from performance import document, instant, require, timestamp
import selection


def calendar(registry, opening_date):
    # Read only the original, digest-bound XNAS calendar from the 02 source manifest.
    bindings = selection.EXPORT / "input_bindings.json"
    require(selection.file_sha(bindings) == selection.PRODUCER_BINDINGS_SHA, "01_REVIEW_XNAS_CALENDAR_BINDINGS_CHANGED")
    xnas_ref = selection.read_json(bindings)["calendar"]
    raw = gzip.decompress(selection.checked_bytes(xnas_ref))
    rows = list(csv.DictReader(StringIO(raw.decode())))
    days = [row["session_date"] for row in rows]
    require(all(first < second for first, second in zip(days, days[1:])), "01_REVIEW_XNAS_SESSION_ORDER_INVALID")
    xnas = {row["session_date"]: row for row in rows}
    require(opening_date in xnas, "01_REVIEW_NOT_A_BOUND_XNAS_SESSION")
    index = days.index(opening_date)
    require(index > 0, "01_REVIEW_PREVIOUS_XNAS_SESSION_UNKNOWN")
    previous = days[index - 1]

    base = registry["calendar_versions"][calendar_release.BASE_VERSION]
    origin = {"schedule": base["calendar_review"], "authority": base["calendar_authority"],
              "calendar_rows": "cash_core_sessions"}
    release = calendar_release.active(origin)
    if release is not None:
        origin = release["calendar"]
    open_at, closes = managed_open_sources.session_times(origin, opening_date)
    cash_days = sorted(closes)
    cash_index = cash_days.index(opening_date)
    opening = xnas[opening_date]
    require(
        cash_index > 0 and cash_days[cash_index - 1] == previous
        and selection.instant(opening["open"]) == instant(open_at)
        and selection.instant(opening["close"]) == instant(closes[opening_date])
        and selection.instant(xnas[previous]["close"]) == instant(closes[previous]),
        "01_REVIEW_XNAS_AND_05_SESSION_CLOCKS_DISAGREE",
    )
    return previous, closes[previous], open_at, {"xnas_source": xnas_ref, "05_cash_core": origin}


def _identity_root(policy):
    # The frozen identity validator takes a single root for both sources.
    # Verify the original relative bindings before passing that root to it.
    roots = set()
    for field in ("public_receipt", "security_master"):
        relative = Path(policy[field]["path"])
        require(not relative.is_absolute() and ".." not in relative.parts, "CURRENT_01_EVIDENCE_PATH_OUTSIDE_PROJECT")
        actual = (PROJECT / relative).resolve(strict=True)
        if actual == PROJECT / relative:
            roots.add(PROJECT)
        else:
            require(actual == storage.guard.ROOT / relative, "CURRENT_01_EVIDENCE_PATH_OUTSIDE_PROJECT")
            storage.guard.require_external_output(actual.parent)
            roots.add(storage.guard.ROOT)
    require(len(roots) == 1, "CURRENT_01_INCONSISTENT_IDENTITY_ROOT")
    return roots.pop()


def identities(policy, registry, security_ids):
    requested = set(security_ids)
    cases = {case["permanent_security_id"]: (instrument, case)
             for instrument, case in policy["known_cases"].items()}
    require(requested and len(requested) == len(security_ids) and requested <= cases.keys(),
            "01_REVIEW_UNKNOWN_OR_DUPLICATE_STABLE_SECURITY_ID")
    root = _identity_root(policy)
    for security in sorted(requested):
        instrument, case = cases[security]
        require(registry["allowed_instruments"].get(case["symbol"]) == security, "01_REVIEW_05_SECURITY_NOT_LICENSED")
        v1.validate_identity(root, policy, {"instrument_id": instrument}, case, require)
    return requested


def bound_marks(values, security_ids, registry, previous, prior_close, cutoff):
    reports, batches = {}, {}
    for security in sorted(security_ids):
        revision = values["provenance"][security]
        batch_id = revision["batch_id"]
        if batch_id not in batches:
            batches[batch_id] = close_batches.read(STATE, cutoff, False, batch=batch_id)
        batch = batches[batch_id]
        proof = batch["proof"]
        require(
            proof["batch_id"] == batch_id and proof["scope"] == close_batches.ACTUAL
            and proof["source_id"] == registry["source_id"]
            and proof["receipt_clock_basis"] == "original_project_receipt_clock"
            and proof["currency"] == "USD"
            and proof["valuation_basis"] == "split_normalized_daily_close"
            and proof["license_sha256"] == close_batches.LICENSE_SHA
            and proof["source_receipt_sha256"] == revision["source_receipt_sha256"]
            and revision["scope"] == close_batches.ACTUAL
            and revision["security_id"] == security
            and revision["session_date"] == previous
            and revision["observed_at"] == prior_close
            and revision["registered_at"] == batch["registered_at"]
            and revision["revision_source_received_at"] == proof["source_received_at"]
            and instant(prior_close) <= instant(proof["source_received_at"])
            <= instant(revision["registered_at"]) <= instant(cutoff),
            "01_REVIEW_05_WRONG_SESSION_LICENSE_OR_KNOWLEDGE_CLOCK",
        )
        registered = [row for row in batch["revisions"] if row["security_id"] == security and row["session_date"] == previous]
        require(len(registered) == 1 and registered[0] == {key: revision[key] for key in registered[0]},
                "01_REVIEW_05_REGISTERED_REVISION_MISMATCH")
        mark = values["marks"][security]
        payload = [security, previous, proof["valuation_basis"], mark]
        require(document(payload)[1] == revision["mark_sha256"], "01_REVIEW_05_MARK_SHA_MISMATCH")
        origin = registry["batches"][batch_id]
        require(origin["receipt"]["sha256"] == proof["source_receipt_sha256"]
                and origin["payload"]["sha256"] == proof["response_sha256"], "01_REVIEW_05_BATCH_CATALOG_SHA_MISMATCH")
        reports[security] = {
            "valuation_reference_only": True, "close_usd": mark, "revision": revision["revision"],
            "mark_sha256": revision["mark_sha256"], "source_received_at": proof["source_received_at"],
            "registered_at": batch["registered_at"], "batch_id": batch_id,
            "registered_batch_sha256": document(batch)[1], "batch_proof_sha256": document(proof)[1],
            "source_receipt_sha256": proof["source_receipt_sha256"], "response_sha256": proof["response_sha256"],
            "license_sha256": proof["license_sha256"], "source_id": proof["source_id"],
            "source_receipt": origin["receipt"],
        }
    return reports


def prepare(opening_date, as_of, security_ids, expected_prior=None):
    opening_date = date.fromisoformat(opening_date).isoformat()
    close_batches.query_time(as_of)
    cutoff = timestamp(as_of)
    policy_bytes = storage.read_project_file(POLICY_FILE, "CURRENT_01_EVIDENCE_PATH_OUTSIDE_PROJECT")
    require(selection.digest(policy_bytes) == POLICY_SHA, "CURRENT_01_EVIDENCE_HASH_MISMATCH")
    policy = json.loads(policy_bytes)
    require(policy["id"] == POLICY_ID and policy["listing_mic"] == "XNAS"
            and policy["asset_class"] == "common_stock", "01_REVIEW_XNAS_POLICY_CHANGED")
    registry = close_batches.authority()
    requested = identities(policy, registry, security_ids)
    previous, prior_close, open_at, calendar_refs = calendar(registry, opening_date)
    require(expected_prior is None or expected_prior == previous, "01_REVIEW_WRONG_EXPECTED_PRIOR_SESSION")
    require(instant(cutoff) < instant(open_at), "01_REVIEW_CUTOFF_AT_OR_AFTER_OPEN")
    result = {
        "schema": "01.unsigned_session_bound_valuation_review.v1", "assessed_as_of": cutoff,
        "opening_session": opening_date, "scheduled_open_at": open_at,
        "required_close_session": previous, "scheduled_close_at": prior_close,
        "listing_mic": "XNAS", "security_ids": sorted(requested), "calendar": calendar_refs,
        "research_policy": {"id": policy["id"], "sha256": POLICY_SHA},
        "05_close_authority": {"path": str(close_batches.AUTHORITY), "sha256": close_batches.AUTHORITY_SHA},
        "valuation_reference_only": True, "execution_eligible": False, "order_authorization": False,
        "marks": {},
    }
    if instant(cutoff) < instant(prior_close):
        return result | {"status": "awaiting_prior_session_close"}
    try:
        values = close_batches.valuation_marks(STATE, day=previous, as_of=cutoff)
    except ValueError as error:
        if str(error) != "CLOSE_BATCH_NOT_VISIBLE":
            raise
        return result | {"status": "awaiting_visible_licensed_05_batch"}
    if not requested <= values["marks"].keys():
        return result | {"status": "awaiting_visible_licensed_05_mark_coverage",
                         "missing_security_ids": sorted(requested - values["marks"].keys())}
    require(values["session_date"] == previous and values["known_as_of"] == cutoff, "01_REVIEW_05_WRONG_SESSION")
    marks = bound_marks(values, requested, registry, previous, prior_close, cutoff)
    return result | {"status": "unsigned_valuation_review_ready", "marks": marks}


def add_arguments(parser):
    parser.add_argument("--opening-date", required=True, help="Proposed XNAS trading-session date.")
    parser.add_argument("--as-of", required=True, help="Actual observation cutoff with timezone.")
    parser.add_argument("--security-id", required=True, action="append", help="Exact permanent security ID. Repeat as needed.")
    parser.add_argument("--expected-prior-session", help="Reject a mismatch with this proposed prior close date.")


def run_cli(args):
    try:
        report = prepare(args.opening_date, args.as_of, args.security_id, args.expected_prior_session)
    except (ValueError, OSError, KeyError, TypeError, InvalidOperation, sqlite3.Error) as error:
        print(json.dumps({"status": "rejected", "reason": str(error)}, ensure_ascii=False))
        return 2
    print(json.dumps(report, ensure_ascii=False, indent=2, allow_nan=False))
    return 0 if report["status"] == "unsigned_valuation_review_ready" else 75


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_arguments(parser)
    raise SystemExit(run_cli(parser.parse_args()))
