"""Verify the opportunity store, HTTP interface, and rendered page across restarts."""
import argparse
from contextlib import closing, contextmanager
from datetime import datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
import re
import select
import shlex
import sqlite3
import subprocess
import sys
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen

from bs4 import BeautifulSoup
from opportunity_store import HERE, PROJECT, require

PORTAL = HERE / "portal.py"
VALUE = "/api/opportunities/macys-value"
SHORT = "/api/opportunities/macys-short_term"
WITHDRAW = "2024-11-25T11:56:00Z"
BEFORE = "2024-11-25T11:55:59.999999Z"
FINAL = "2024-12-11T11:56:00Z"
CORRECTION = "2024-12-13T05:00:00Z"


def verify(out):
    out.mkdir()
    store = out / "opportunities.sqlite3"
    command_log = []
    http_log = []
    tests = {}
    cli = [str(Path(sys.executable).relative_to(PROJECT)), "-B", str(PORTAL.relative_to(PROJECT)),
           "--db", str(store.relative_to(PROJECT))]

    def check(name, condition):
        require(condition, name)
        tests[name] = "PASS"

    def import_store():
        argv = cli + ["import-demo"]
        run = subprocess.run(argv, cwd=PROJECT, check=True, capture_output=True, text=True)
        command_log.append({"command": shlex.join(argv), "exit_code": run.returncode})
        return json.loads(run.stdout)

    @contextmanager
    def server(label):
        command = cli + ["serve"]
        with (out / f"{label}.server.log").open("w") as log:
            child = subprocess.Popen(command, cwd=PROJECT, stdout=subprocess.PIPE,
                                     stderr=log, text=True)
            try:
                require(select.select([child.stdout], [], [], 10)[0], "SERVER_START_TIMEOUT")
                url = child.stdout.readline().strip()
                require(re.fullmatch(r"http://127\.0\.0\.1:\d+/opportunities", url), "SERVER_START_FAILED")
                yield url.rsplit("/", 1)[0]
            finally:
                child.terminate()
                child.wait(timeout=5)
                child.stdout.close()
                command_log.append({"command": shlex.join(command), "exit_code": child.returncode,
                                    "stop": "test sent SIGTERM after reading real HTTP responses"})

    def fetch(base, path, *, options=None, method="GET", expect=200):
        url = base + path
        if options:
            url += "?" + urlencode(options)
        request = Request(url, method=method)
        try:
            response = urlopen(request, timeout=5)
        except HTTPError as error:
            response = error
        with response:
            raw = response.read()
            media = response.headers["Content-Type"]
            http_log.append({"server": base, "path": request.selector, "method": method,
                             "status": response.status, "content_type": media})
            require(response.status == expect, f"UNEXPECTED_HTTP_STATUS {request.selector} {response.status}")
            return json.loads(raw) if media.startswith("application/json") and raw else raw.decode()

    def selected(base, path, time, **extra):
        return fetch(base, path, options={"as_of": time, **extra})["items"][0]

    def write(name, data):
        (out / name).write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n")

    first = import_store()
    second = import_store()
    write("import_receipt.json", {"first": first, "repeat": second})
    check("five_real_and_three_separate_fixture_versions_imported_once",
          first["inserted"] == first["total_versions"] == 8 and second["inserted"] == 0
          and second["total_versions"] == 8
          and first["first_portal_imported_at"] == second["first_portal_imported_at"])
    unchanged = sha256(store.read_bytes()).hexdigest()
    with closing(sqlite3.connect(store.resolve().as_uri() + "?mode=ro", uri=True)) as native:
        check("sqlite_native_integrity_and_scope_counts",
              native.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
              and native.execute("SELECT scope, COUNT(*) FROM opportunity_version GROUP BY scope ORDER BY scope")
              .fetchall() == [("historical", 5), ("synthetic", 3)])

    with server("first") as base:
        latest = fetch(base, "/api/opportunities")
        check("real_scope_is_default_and_two_paths_present", latest["scope"] == "historical"
              and {item["key"] for item in latest["items"]} == {"macys-value", "macys-short_term"}
              and all(not item["can_create_execution_target"] for item in latest["items"]))
        imported = first["first_portal_imported_at"]
        before_import = (datetime.fromisoformat(imported) - timedelta(microseconds=1)).isoformat().replace("+00:00", "Z")
        check("before_real_portal_import_no_backdated_cards_visible",
              fetch(base, "/api/opportunities", options={"as_of": CORRECTION,
                                                          "known_as_of": before_import})["items"] == [])
        check("at_import_boundary_records_are_visible",
              len(fetch(base, "/api/opportunities", options={"as_of": CORRECTION,
                  "known_as_of": imported})["items"]) == 2)
        old = selected(base, VALUE, BEFORE)
        at = selected(base, VALUE, WITHDRAW)
        revised = selected(base, VALUE, CORRECTION)
        check("old_version_a_microsecond_before_withdrawal",
              old["display_status"] == "candidate" and old["card"]["case_buy_price_cap"] == "18.10"
              and old["last_withdrawal"] is None and len(old["timeline"]) == 1 and not old["change"])
        check("withdrawal_takes_effect_at_boundary",
              at["display_status"] == "watch" and at["last_withdrawal"]["action"] == "withdraw"
              and at["last_withdrawal"]["effective_at"] == WITHDRAW
              and at["last_withdrawal"]["supersedes"] == old["card"]["card_id"]
              and at["card"]["case_buy_price_cap"] is None)
        corrected = next(e for e in revised["evidence"] if e["data"]["document_id"] == "FY2023_BASELINE")
        check("annual_correction_preserves_old_version_and_withdrawal",
              len(revised["timeline"]) == 3 and revised["change"]["action"] == "revise"
              and revised["last_withdrawal"] == at["last_withdrawal"] and corrected["data"]["revision"] == 2
              and corrected["data"]["payload"]["equity_usd"] == 4035000000)
        check("unobserved_sec_first_public_time_is_null",
              corrected["data"]["published_at"] is None
              and corrected["data"]["source"]["clock_basis"] == "next_et_date_after_sec_filing_date"
              and corrected["data"]["available_at"] != corrected["data"]["ingested_at"])
        initial_short = selected(base, SHORT, WITHDRAW)
        final_short = selected(base, SHORT, FINAL)
        check("short_term_keeps_missing_criteria_after_final_earnings",
              initial_short["display_status"] == final_short["display_status"] == "insufficient_evidence"
              and "NO_FINAL_EPS" in initial_short["card"]["reason_codes"]
              and "NO_FINAL_EPS" not in final_short["card"]["reason_codes"]
              and final_short["card"]["case_buy_price_cap"] is None
              and set(final_short["card"]["reason_codes"]) == {
                  "NO_VERIFIED_PRE_RELEASE_EPS_CONSENSUS", "NO_POINT_IN_TIME_EXECUTABLE_QUOTE"})
        check("future_detail_does_not_leak",
              fetch(base, SHORT, options={"as_of": BEFORE}, expect=404)["items"] == [])
        fixture = fetch(base, "/api/opportunities", options={"scope": "synthetic"})
        check("fixture_clock_and_real_scope_are_separate", fixture["display_mode"] == "fixture_versions"
              and {r["key"] for r in fixture["items"]} == {"p1-value", "p1-short_term"}
              and all(r["source_capture_at"] is None for r in fixture["items"]))
        check("cross_scope_url_cannot_fetch_real_record",
              fetch(base, VALUE, options={"scope": "synthetic"}, expect=404)["error"] == "OPPORTUNITY_NOT_VISIBLE")
        check("cross_scope_url_cannot_fetch_synthetic_record",
              fetch(base, "/api/opportunities/p1-value", expect=404)["error"] == "OPPORTUNITY_NOT_VISIBLE")
        seed = "2026-12-07T21:11:00Z"
        check("fixture_late_ingestion_keeps_original",
              selected(base, "/api/opportunities/p1-value", seed, scope="synthetic")["card"]["buy_price_cap"] == "10.50")
        check("all_mutations_rejected",
              all(fetch(base, "/api/opportunities", method=method, expect=405)["error"] == "READ_ONLY"
                  for method in ("POST", "PUT", "PATCH", "DELETE")))
        check("invalid_query_rejected",
              fetch(base, "/api/opportunities?scope=historical&scope=synthetic", expect=400)["error"]
              == "INVALID_QUERY_PARAMETERS")
        check("offset_without_explicit_utc_rejected",
              fetch(base, VALUE, options={"as_of": "2024-11-25T11:56:00"}, expect=400)["error"]
              == "UTC_TIMESTAMP_REQUIRED")

        index_html = fetch(base, "/opportunities")
        index = BeautifulSoup(index_html, "html.parser")
        check("rendered_list_only_contains_real_items", len(index.select("main li.tile")) == 2
              and "合成样例" not in index.select_one("main").get_text()
              and "Portal 可见截止" in index.select_one("main form").get_text())
        first_link = next(link for link in index.select("main li h2 a") if "macys-value" in link["href"])
        detail_html = fetch(base, first_link["href"])
        doc = BeautifulSoup(detail_html, "html.parser")
        main = doc.select_one("main")
        page_text = main.get_text(separator=" ", strip=True)
        check("actual_detail_html_has_conditions_versions_evidence",
              all(keyword in page_text for keyword in ("判断条件", "可见版本", "证据原件", "反证与风险",
                                                       "原候选已于", "判断卡版本 ID", "本版未设买入条件")))
        check("evidence_has_clickable_public_source",
              any(link["href"].startswith("https://www.sec.gov/Archives") for link in doc.select("article.evidence a")))
        previous_page = fetch(base, doc.select(".timeline a")[-1]["href"])
        check("historical_version_ui_link_provides_old_price_without_future",
              "18.10 USD" in previous_page
              and "原候选已于" not in previous_page
              and "M-FY2023-REV2" not in previous_page)
        short_html = fetch(base, "/opportunities/macys-short_term", options={"as_of": FINAL})
        check("short_term_ui_explains_missing_inputs",
              "缺当时可用的可执行报价" in short_html and "本版未设买入条件" in short_html)
        demo_html = fetch(base, "/opportunities", options={"scope": "synthetic"})
        check("synthetic_ui_uses_clear_scope_labels", "P1 合成演示" in demo_html and "Macy’s" not in demo_html)
        check("style_served_with_responsive_grid", "auto-fit" in fetch(base, "/opportunities.css"))
        (out / "opportunities.html").write_text(index_html)
        (out / "value_latest.html").write_text(detail_html)
        (out / "value_old.html").write_text(previous_page)
        (out / "short_final.html").write_text(short_html)
        write("sample_readback.json", {"before_withdrawal": old, "at_withdrawal": at,
                                      "revised_value": revised, "short_final": final_short})
    with server("reopen") as base:
        reopened = selected(base, VALUE, CORRECTION)
        check("server_restart_reopens_same_revision_chain", reopened == revised)
        check("read_only_requests_leave_database_bytes_identical", sha256(store.read_bytes()).hexdigest() == unchanged)

    write("verification.json", {
        "status": "PASS_ISOLATED_OPPORTUNITY_HTTP_AND_STORAGE", "checks": tests,
        "checks_passed": len(tests), "commands": command_log, "http_calls": http_log,
        "actual_first_portal_imported_at": imported, "sqlite_sha256": unchanged,
        "visual_browser_session_verified": False,
    })
    print(f"{len(tests)} checks passed and {len(http_log)} actual HTTP requests, including service reopen.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-name", default="run")
    args = parser.parse_args()
    require(re.fullmatch(r"[a-zA-Z0-9_-]+", args.run_name), "INVALID_RUN_DIRECTORY")
    verify(HERE / args.run_name)


if __name__ == "__main__":
    main()
