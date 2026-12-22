"""Exercise the canonical Portal forms and opportunity history across two restarts."""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory, TemporaryFile
from urllib.parse import urlencode
from urllib.request import Request, urlopen


HERE = Path(__file__).resolve().parent
MAP = HERE.parents[1]
PORTAL = MAP.parent / "Investment_OS_2.0"
TEST = MAP / "V1.2并行分派/portal/wave5"
OPP_API = "/api/opportunities"
OPP_PAGE = "/apps/web/opportunities"
P1_RUN = "549b6ee602bc35f08eff61aa044d7089df4488a71efff04465069770c90cb281"
sys.path.insert(0, str(TEST))
import verify_http as fixture


class Browserless(fixture.Browserless):
    def request(self, route, status=200, **options):
        if route in ("/apps/web/app.js", "/apps/web/user-config.css", "/apps/web/opportunities.css"):
            with urlopen(self.base + route, timeout=5) as reply:
                assert reply.status == status
                return reply.read().decode()
        return super().request(route, status, **options)


@contextmanager
def server(state, commands):
    argv = [sys.executable, "-B", str(PORTAL / "serve.py"), "--port", "0", "--state-dir", str(state),
            "--history-db", str(fixture.LEGACY), "--run-id", P1_RUN]
    with TemporaryFile(mode="w+") as log, subprocess.Popen(
        argv, stdout=subprocess.PIPE, stderr=log, text=True
    ) as child:
        try:
            line = child.stdout.readline().strip()
            assert line.startswith("Investment OS: http://127.0.0.1:") and line.endswith("/apps/web/"), line
            yield Browserless(line.removeprefix("Investment OS: ").removesuffix("/apps/web/"))
        finally:
            child.terminate()
            child.wait(timeout=5)
            log.seek(0)
            commands.append({"argv": argv, "stop_exit": child.returncode, "http_log": log.read()})


def opportunities(browser):
    def request(path="", **options):
        return browser.request(OPP_API + path + ("?" + urlencode(options) if options else ""))

    latest = request()
    items = {row["key"]: row for row in latest["items"]}
    assert latest["scope"] == "historical" and set(items) == {"macys-value", "macys-short_term", "nvda-short_term", "citi-value"}
    assert all(not row["can_create_execution_target"] for row in items.values())
    assert items["macys-short_term"]["display_status"] == "insufficient_evidence"
    current_short = items["macys-short_term"]
    historical_short = request("/macys-short_term", as_of="2024-12-11T11:56:00Z")["items"][0]
    assert current_short["card"]["eps_comparison"]["difference_usd"] == "0.01"
    assert current_short["change"]["supersedes"] == historical_short["card"]["card_id"]
    assert "eps_comparison" not in historical_short["card"] and current_short["card"]["executable_quote_usd"] is None
    prior_revision = (datetime.fromisoformat(current_short["portal_imported_at"]) - timedelta(microseconds=1)).isoformat().replace("+00:00", "Z")
    before_register = request("/macys-short_term", known_as_of=prior_revision)["items"][0]
    assert before_register["card"]["card_id"] == historical_short["card"]["card_id"]
    imported = items["macys-value"]["portal_imported_at"]
    just_before = (datetime.fromisoformat(imported) - timedelta(microseconds=1)).isoformat().replace("+00:00", "Z")
    assert request(known_as_of=just_before)["items"] == []
    assert len(request(known_as_of=imported)["items"]) == 2
    old = request("/macys-value", as_of="2024-11-25T11:55:59.999999Z")["items"][0]
    withdrawn = request("/macys-value", as_of="2024-11-25T11:56:00Z")["items"][0]
    assert old["display_status"] == "candidate" and old["card"]["case_buy_price_cap"] == "18.10"
    assert withdrawn["last_withdrawal"]["supersedes"] == old["card"]["card_id"]
    assert withdrawn["display_status"] == "watch" and withdrawn["card"]["case_buy_price_cap"] is None
    assert len(items["macys-value"]["timeline"]) == 3
    nvda = items["nvda-short_term"]
    assert nvda["display_status"] == "insufficient_evidence" and len(nvda["timeline"]) == 2
    assert nvda["card"]["source_specific_surprise_usd"] == "0.21"
    assert all(nvda["card"][field] is None for field in ("executable_quote_usd", "buy_price_cap", "order_target"))
    nvda_cut = "2026-11-17T21:21:00Z"
    historical_nvda = request("/nvda-short_term", as_of=nvda_cut)["items"][0]
    assert "price_review" not in historical_nvda and nvda["change"]["supersedes"] == historical_nvda["card"]["card_id"]
    assert nvda["price_review"]["reported_cross"]["reported_opening_price_usd"] == "159.23"
    assert nvda["price_review"]["yahoo_first_minute_open_usd"] == "159.19"
    nvda_earlier = (datetime.fromisoformat(nvda["portal_imported_at"]) - timedelta(microseconds=1)).isoformat().replace("+00:00", "Z")
    assert not any(row["key"] == "nvda-short_term" for row in request(known_as_of=nvda_earlier)["items"])
    old_citi = request("/citi-value", as_of="2025-01-15T13:03:59.999999Z")["items"][0]
    withdrawn_citi = request("/citi-value", as_of="2025-01-15T13:04:00Z")["items"][0]
    assert old_citi["display_status"] == "candidate" and old_citi["card"]["case_buy_price_cap"] == "62.76"
    assert withdrawn_citi["display_status"] == "watch" and len(withdrawn_citi["timeline"]) == 2
    assert withdrawn_citi["last_withdrawal"]["supersedes"] == old_citi["card"]["card_id"]
    for case in (old_citi, withdrawn_citi):
        assert not case["can_create_execution_target"] and all(case["card"][key] is None for key in (
            "buy_price_cap", "executable_quote_usd", "order_target", "trading_eligibility"))
    assert request(scope="synthetic")["items"][0]["key"].startswith("p1-")
    assert browser.request(OPP_API, 405, payload={"override": True}, api=True)["error"] == "READ_ONLY"
    with urlopen(Request(browser.base + OPP_API, method="HEAD"), timeout=5) as response:
        assert response.status == 200 and response.read() == b""
    html = browser.request(OPP_PAGE)
    assert "返回投资研究" in html and "Macy’s" in html and 'aria-label="主要导航"' in html
    assert 'href="/apps/web/opportunities/macys-value?' in html
    assert "查看机会" in browser.request("/apps/web/app.js")
    return {"portal_imported_at": imported, "actual_ids": {key: row["card"]["card_id"] for key, row in items.items()},
            "old_value_id": old["card"]["card_id"], "withdrawal_id": withdrawn["card"]["card_id"],
            "short_status": current_short["display_status"], "historical_short_id": historical_short["card"]["card_id"],
            "eps_difference_usd": current_short["card"]["eps_comparison"]["difference_usd"],
            "nvda_historical_id": historical_nvda["card"]["card_id"],
            "nvda_archive_id": nvda["card"]["card_id"], "nvda_retrospective_prices_only": True,
            "citi_historical_id": old_citi["card"]["card_id"], "citi_withdrawn_id": withdrawn_citi["card"]["card_id"],
            "citi_withdrawn_as_of": "2025-01-15T13:04:00Z"}


def run():
    sources = fixture.source_files()
    commands = []
    with TemporaryDirectory() as temp, TemporaryDirectory() as screenshots:
        state, rendered = Path(temp), Path(screenshots)
        with server(state, commands) as first:
            old_reports, active, old_token, conflicts = fixture.first_session(first, rendered)
            cards = opportunities(first)
        opportunity_file = state / "opportunities.sqlite3"
        opportunity_hash = fixture.sha(opportunity_file)
        policies = fixture.SimulationPolicies(state / "policies.sqlite3")
        run = policies.start_run("CANONICAL-POLICY-VERIFY", fixture.ACCOUNT, "value", policies.now())
        assert run["config_id"] == active["config_id"] and run["config_sha256"] == fixture.document(active)[1]
        with server(state, commands) as second:
            changed, _, _ = fixture.second_session(second, old_reports, active, old_token, rendered)
            assert opportunities(second) == cards
        assert policies.history(run["run_id"])["config"] == active
        assert fixture.sha(opportunity_file) == opportunity_hash
        with sqlite3.connect(opportunity_file.as_uri() + "?mode=ro", uri=True) as db:
            assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
            scope_counts = dict(db.execute("SELECT scope,COUNT(*) FROM opportunity_version GROUP BY scope"))
        assert scope_counts == {"historical": 10, "synthetic": 3}
    assert sources == fixture.source_files()
    receipt = {"status": "PASS", "at": datetime.now(timezone.utc).isoformat(), "original_history_readback": old_reports,
               "config": {"first_effective_id": active["config_id"], "next_effective_id": changed["config_id"],
                          "run_still_bound_to_original": True, "expired_or_withdrawn_does_not_revert": True,
                          "same_revision_results": sorted(item[0] for item in conflicts),
                          "wrong_origin_and_token_refused": True, "different_planning_currency_refused_by_simulator": True},
               "opportunities": {**cards, "physical_scope_counts": scope_counts, "hash_after_restart": opportunity_hash,
                                 "before_import_hidden": True, "read_only": True, "execution_target_forbidden": True},
               "commands": commands, "all_original_sources_unchanged": True}
    fixture.write(HERE / "workspace_http_receipt.json", receipt)
    print("PASS: policy drafts, activation, concurrent edits, expiry/revocation, two timelines, immutable history after restart")


if __name__ == "__main__":
    run()
