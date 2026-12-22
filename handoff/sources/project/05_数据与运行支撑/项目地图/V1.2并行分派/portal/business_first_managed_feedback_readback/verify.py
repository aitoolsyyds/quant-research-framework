"""Drive the original managed daily report and HTTP reader across real receipt boundaries."""
import argparse
from datetime import date, timedelta
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path
import sys
from tempfile import mkdtemp
from unittest.mock import patch
from urllib.parse import urlencode

HERE = Path(__file__).resolve().parent
SUITE = HERE.parent / "managed_open_01_evidence_candidate"
sys.path.insert(0, str(SUITE))
import verify_feedback_chain as original

from domains.historical_performance import close_reports, managed_feedback
from performance import instant, timestamp


def saved(fn, output):
    def hook(state, run, strategy, session, published, before_publish, report):
        prior = fn(state, run, strategy, session, published, before_publish, report)
        before = {f.name: sha256(f.read_bytes()).hexdigest() for f in state.glob("*.sqlite3")}
        inbox = managed_feedback.ManagedReceiptStore(state / "feedback_receipts.sqlite3")
        when = inbox.now()
        accepted = {side: inbox.read_daily(side, when)[0] for side in ("01", "02")}
        cut01, cut02 = (accepted[side]["received_at"] for side in ("01", "02"))
        assert instant(cut01) < instant(cut02)
        read_side = []
        for side, receipt in accepted.items():
            assert not inbox.read_daily(side, timestamp((instant(receipt["received_at"]) -
                       timedelta(microseconds=1)).isoformat()), receipt["receipt_id"])
            assert inbox.read_daily(side, receipt["received_at"], receipt["receipt_id"]) == [receipt]
            read_side.append(receipt["receipt_id"])
        location = HERE.parent / "managed_ioc_orders_display_candidate/verify_candidate.py"
        loader = spec_from_file_location("isolated_original_feedback_http", location)
        server = module_from_spec(loader)
        loader.loader.exec_module(server)
        sessions = [
            ("before_first", timestamp((instant(cut01)-timedelta(microseconds=1)).isoformat())),
            ("first", cut01),
            ("before_second", timestamp((instant(cut02)-timedelta(microseconds=1)).isoformat())),
            ("second", cut02),
        ]
        seen = {}
        with server.original_http(state, close_reports, original.case.ENGINE) as request:
            for name, at in sessions:
                query = urlencode({"strategy": strategy, "period": "day", "date": session,
                                   "reported_at": at, "managed_run": run})
                with request("/api/research-close?" + query) as response:
                    result = json.load(response)
                    assert response.status == 200
                    direct = close_reports.managed_day(state, run, strategy, date.fromisoformat(session), at)
                    assert direct == result
                    if name != "before_first":
                        assert result["original_report"]["report_id"] == report["original_report"]["report_id"]
                    seen[name] = result.get("research_feedback_receipts", [])
                    if mode == "after":
                        expected = {"before_first": [], "first": ["01"], "before_second": ["01"], "second": ["01", "02"]}
                        assert [r["consumer"] for r in seen[name]] == expected[name]
                        for item in seen[name]:
                            raw = accepted[item["consumer"]]
                            assert item["receipt_id"] == raw["receipt_id"] and item["received_at"] == raw["received_at"]
                    else:
                        assert not seen[name]
            with request("/apps/web/research-close.js") as response:
                rendered = response.read()
                assert rendered == (original.case.ENGINE / "apps/web/research-close.js").read_bytes()
                assert ("已收研究反馈".encode() in rendered) == (mode == "after")
        assert before == {f.name: sha256(f.read_bytes()).hexdigest() for f in state.glob("*.sqlite3")}
        (output / "HTTP_READBACK.json").write_text(json.dumps({
            "receipt_ids": read_side, "cuts": dict(sessions), "responses": seen,
            "prior_report_path_preserved": bool(prior), "databases_unchanged": True,
        }, ensure_ascii=False, indent=2) + "\n")
        return prior
    return hook


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=["before", "after"])
    mode = parser.parse_args().mode
    out = HERE / mode
    out.mkdir()
    state = Path(mkdtemp(prefix="feedback-portal-boundary-", dir=SUITE))
    # These isolated inputs were built with the original December calendar.
    # Keep that calendar in the fixture as its authority is checked on admission.
    with (patch.object(original, "verify_portal_http", saved(original.verify_portal_http, out)),
          patch.object(original.case.native.calendar_release, "active", return_value=None)):
        raw = original.verify(state, due=True, kill_after_01=True, rejected_target=True)
    assert raw["status"] == "PASS_SINGLE_P1_RUN_TO_BOTH_LOCAL_RESEARCH_FEEDBACK_RECEIVERS"
    assert raw["automatic_delivery"][0]["actual_exit"] == -9
    summary = {"status": "FEEDBACK_HIDDEN_DESPITE_DURABLE_RECEIPTS_REPRODUCED" if mode == "before"
               else "MANAGED_DAILY_FEEDBACK_RECEIPT_HTTP_READBACK_VERIFIED",
               "historical_test_scope": "isolated P1 ledger and synthetic controlled market",
               "recovered_after_01_before_02": True, "model_research_scores_or_targets_changed": False,
               "canonical_sources_unchanged": True, "production_writes": raw["production_writes"],
               "source_run_id": raw["source_run_id"], "http_evidence": str(out / "HTTP_READBACK.json"),
               "isolated_fixture": str(state)}
    (out / "RESULT.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n")
    print(summary["status"])
