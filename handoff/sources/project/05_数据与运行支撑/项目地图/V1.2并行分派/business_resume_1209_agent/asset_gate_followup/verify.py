"""Check the sealed October SPX source custody and Portal scopes without network."""

import csv
from datetime import datetime, timezone
from decimal import Decimal
from hashlib import file_digest
from http.client import HTTPMessage
import json
from pathlib import Path
import shutil
import sys
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from urllib.parse import urlencode

HERE = Path(__file__).resolve().parent
LANES = HERE.parents[1]
ASSETS = LANES / "assets"
ENGINE = HERE.parents[3] / "Investment_OS_2.0"
CASE = "spx-20231020-put"
FIXTURE = ASSETS / "wave8/fixture"
PRIOR = ASSETS / "option_formal_next_exact_candidate/RESULT.json"
BOOK = ASSETS / "wave8/moderator_canonical_series/oct_reopen_after_delivery.json"
PUBLIC = ASSETS / "wave_spx_actual_set_receipt/PUBLIC_STANDARD_2023_READBACK.json"
SET = LANES / "research/wave4/sources/SET_History.csv"
PREVIEW_STORE = ASSETS / "wave9/moderator_canonical_portal/state/asset_research_preview.sqlite3"

sys.path.insert(0, str(ENGINE))
from domains.historical_performance import admitted, asset_research
from domains.user_config import option_research, replay
from performance import instant
from serve import PortalHandler


def load(path):
    return json.loads(path.read_bytes())


def pin(path):
    with path.open("rb") as stream:
        return {"path": str(path), "sha256": file_digest(stream, "sha256").hexdigest()}


def actual_set_and_book(case, book):
    public = load(PUBLIC)
    rows = public["sources"]["standard_2023"]["exact_date_matches"]
    official, = [row for row in rows if row["expiration_date"] == case["expiration"] and row["trading_symbol"] == "SPX"]
    pm, = [row for row in rows if row["expiration_date"] == case["expiration"] and row["trading_symbol"] == "SPXW"]
    with SET.open(newline="") as stream:
        daily, = [row["SET"] for row in csv.DictReader(stream) if row["DATE"] == "10/20/2023"]
    terms = case["cash_settlement_reference"]
    assert official["settlement_symbol"] == terms["symbol"] == "SET" and pm["settlement_symbol"] == "SPX"
    set_value = Decimal(str(official["settlement_value"]))
    assert set_value == Decimal(daily) == Decimal(terms["value"])
    assert terms["historical_publication_at_utc"] is terms["historical_project_ingested_at_utc"] is None
    assert instant(public["observed_at_utc"]) > instant(book["events"][-1]["as_of"])
    premium = Decimal(case["quote"]["ask"]) * 100
    due = (4490 - set_value) * 100
    alternative = (4490 - Decimal(str(pm["settlement_value"]))) * 100
    opening, expiry, end = [book["events"][i] for i in (1, 3, 4)]
    assert book["formal_admission"] is False and end["native_evidence"]["actual_cash_posting_at_utc"] is None
    assert book["events"][0]["available_cash_cents"] - opening["available_cash_cents"] == premium * 100
    assert expiry["available_cash_cents"] == opening["available_cash_cents"]
    assert expiry["settlement_receivable_cents"] == due * 100 and not end["settlement_receivable_cents"]
    assert end["available_cash_cents"] == expiry["available_cash_cents"] + due * 100
    return {"standard": official, "other_series": pm, "old_source_readback_time": public["observed_at_utc"],
            "priced_premium_usd": str(premium), "actual_archive_calculation_only": str(due),
            "wrong_pm_value_difference_usd": str(alternative - due), "modeled_cash_value_time": end["as_of"],
            "historical_set_publication": None, "historical_set_receipt": None, "actual_account_cash_credit": None}


def custody(kind, source, available_archive):
    # Supply the adapter's envelope shape and the existing project files. No historical receipt is generated.
    evidence = {"schema": "03.managed_cash_option_evidence.v1", "source_class": option_research.SOURCE_CLASS,
                kind: {"source": pin(source), "intake": pin(available_archive)}}
    try:
        option_research.source_records(evidence, kinds=(kind,))
    except replay.Rejected as error:
        assert error.code == "OPTION_HISTORICAL_PROJECT_INTAKE_REQUIRED" and error.evidence == {"evidence_kind": kind}
        return {"source": pin(source), "available_archive_tested_as_receipt": pin(available_archive),
                "reason": error.code, "diagnostic": error.evidence}
    raise AssertionError(f"Expected original receipt check to reject {kind}")


def portal_get(path, state, *, preview):
    # Use the actual request dispatcher with a response collector. No server or socket is created.
    handler = object.__new__(PortalHandler)
    handler.path = path
    handler.server = SimpleNamespace(server_port=42421)
    handler.headers = HTTPMessage()
    handler.headers.add_header("Host", "127.0.0.1:42421")
    handler.state_dir = state
    handler.asset_research_preview = preview
    handler.send_json = lambda status, body: (status, body)
    return handler.do_GET()


def portal_scopes(book, now):
    preview_path = "/api/asset-research-preview?" + urlencode({"case": CASE, "decision_at": now})
    formal_path = f"{admitted.API}/{book['run_id']}?" + urlencode({"decision_at": now})
    with TemporaryDirectory(prefix="portal-", dir=HERE) as temp:
        state = Path(temp)
        preview = asset_research.preview_path(state)
        shutil.copyfile(PREVIEW_STORE, preview)
        before = pin(preview)
        status, body = portal_get(preview_path, state, preview=True)
        assert status == 200 and body["status"] == "available" and body["data"]["scope"] == asset_research.SCOPE
        assert body["data"]["evidence"]["source_ledger_id"] == book["events"][-1]["ledger_id"]
        disabled = portal_get(preview_path, state, preview=False)
        assert disabled == (404, {"error": "ASSET_RESEARCH_PREVIEW_DISABLED"})
        formal = portal_get(formal_path, state, preview=True)
        assert formal == (404, {"error": "ADMITTED_HISTORY_UNKNOWN"})
        assert pin(preview) == before and list(state.iterdir()) == [preview]
    return {"method": "original_dispatcher_in_process_without_socket",
            "isolated_preview": {"http_status": status, "scope": body["data"]["scope"],
                                 "report_id": body["data"]["report"]["report_id"],
                                 "report_nav_usd": body["data"]["report"]["closing_nav"]},
            "default_preview": {"http_status": disabled[0], **disabled[1]},
            "formal_route_from_same_state": {"http_status": formal[0], **formal[1]},
            "private_preview_file_unchanged": True}


def main():
    now = datetime.now(timezone.utc).isoformat()
    originals = [PRIOR, BOOK, PUBLIC, SET, PREVIEW_STORE, option_research.CATALOG,
                 FIXTURE / "evidence.json", FIXTURE / "source_audit.json", FIXTURE / "cash_delivery.json"]
    before = [pin(path) for path in originals]
    case = load(FIXTURE / "evidence.json")["cases"]["spx_oct_put"]
    book = load(BOOK)
    prior = load(PRIOR)
    assert prior["instrument"] == case["instrument_id"] and not load(option_research.CATALOG)["packets"]
    actual = actual_set_and_book(case, book)
    checks = {
        "quote": custody("quote", FIXTURE / "evidence.json", FIXTURE / "source_audit.json"),
        "settlement": custody("settlement", FIXTURE / "evidence.json", PUBLIC),
        "posting": custody("posting", FIXTURE / "cash_delivery.json", BOOK),
    }
    portal = portal_scopes(book, now)
    assert before == [pin(path) for path in originals]
    print(json.dumps({
        "status": "OCTOBER_SPX_NEW_SOURCE_CUSTODY_AND_FORMAL_ROUTE_BOUNDARY_VERIFIED",
        "at": now, "instrument": case["instrument_id"], "expected_option_native_policy": "cash_option",
        "reference_calculation": actual, "granular_03_refusals": checks, "same_snapshot_portal": portal,
        "previous_formal_admission_exit": prior["native_probes"]["October_03_packet"]["reason"],
        "original_files_read_back": before, "formal_catalog_rows": 0, "formal_writes": 0, "network_calls": 0,
    }, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
