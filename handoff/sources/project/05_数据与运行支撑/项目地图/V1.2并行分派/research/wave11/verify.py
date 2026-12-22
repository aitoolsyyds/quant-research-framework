"""Exercise Citigroup candidate versions via the native Portal and two local databases."""
import argparse
from contextlib import closing
from datetime import datetime, timezone
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
import sqlite3
import subprocess
import sys

from serve_candidate import HERE, PORTAL, PROJECT


harness = spec_from_file_location("wave9_http_harness", HERE.parent / "wave9" / "verify.py")
http = module_from_spec(harness)
harness.loader.exec_module(http)

API, PAGE, DB = http.API, http.PAGE, http.DB
KEY = "citi-value"
FIRST = "2024-10-15T20:30:00Z"
WITHDRAW = "2025-01-15T13:04:00Z"
CITI_HTML = PAGE + "/" + KEY


class Checks(http.Checks):
    def visible_at(self, historical, archive, status=200, area=API):
        return self.get(area + "/" + KEY, status=status, as_of=historical, known_as_of=archive)

    def collect_originals(self):
        nvda = self.item("nvda-short_term")
        return {
            "macys_value": self.item("macys-value"),
            "macys_short_old": self.item("macys-short_term", as_of="2024-12-11T11:56:00Z"),
            "macys_short_new": self.item("macys-short_term"),
            "nvda_issuer": self.item("nvda-short_term", as_of="2026-11-17T21:21:00Z",
                                     known_as_of=nvda["portal_imported_at"]),
            "nvda_archive": nvda,
            "synthetic": self.get(API, scope="synthetic")["items"],
        }

    def verify(self):
        launcher = HERE / "serve_candidate.py"
        with self.server("canonical_before", PORTAL / "serve.py"):
            original_rows = self.rows()
            originals = self.collect_originals()
            self.get(API + "/" + KEY, status=404)
            self.check(sum(row[1] == "historical" for row in original_rows) == 8
                       and sum(row[1] == "synthetic" for row in original_rows) == 3
                       and originals["macys_value"]["last_withdrawal"]
                       and len(originals["macys_short_new"]["timeline"]) == 3
                       and "eps_comparison" not in originals["macys_short_old"]["card"]
                       and originals["macys_short_new"]["card"]["eps_comparison"]["difference_usd"] == "0.01"
                       and "price_review" not in originals["nvda_issuer"]
                       and originals["nvda_archive"]["price_review"]["yahoo_first_minute_open_usd"] == "159.19",
                       "canonical has eight historical and three synthetic rows, with Macy’s and NVIDIA revisions")

        started = http.instant(datetime.now(timezone.utc))
        with self.server("candidate_upgrade", launcher):
            ready = http.instant(datetime.now(timezone.utc))
            rows = self.rows()
            citi = [row for row in rows if row[2] == KEY]
            self.check(len(rows) == 13 and [row for row in rows if row[2] != KEY] == original_rows
                       and len(citi) == 2, "11 preexisting SQLite rows byte-identical; two Citi rows added")
            archive = citi[0][4]
            self.check(citi[1][4] == archive and started <= archive <= ready,
                       "both versions share the first measured Portal import timestamp")
            self.visible_at(http.earlier(FIRST), archive, status=404)
            self.visible_at(FIRST, http.earlier(archive), status=404)
            self.visible_at(WITHDRAW, http.earlier(archive), status=404)
            self.visible_at(WITHDRAW, WITHDRAW, status=404)
            self.visible_at(FIRST, http.earlier(archive), status=404, area=PAGE)
            first, = self.visible_at(FIRST, archive)["items"]
            before, = self.visible_at(http.earlier(WITHDRAW), archive)["items"]
            withdrawn, = self.visible_at(WITHDRAW, archive)["items"]
            current = self.item(KEY)
            self.check(first == before and first["display_status"] == "candidate"
                       and first["last_withdrawal"] is None and len(first["timeline"]) == 1
                       and first["source_capture_at"] < archive
                       and not any(row["id"] == "c_q4" for row in first["evidence"]),
                       "old version remains historically visible at withdrawal minus one microsecond")
            self.check(withdrawn == current and withdrawn["display_status"] == "watch"
                       and withdrawn["last_withdrawal"] == withdrawn["change"]
                       and withdrawn["change"] == {
                           "action": "withdraw", "cause": "new_comparable_reporting_period",
                           "effective_at": WITHDRAW, "supersedes": first["card"]["card_id"],
                           "replacement": withdrawn["card"]["card_id"],
                       }
                       and withdrawn["source_change"]["supersedes"] == first["source_card_id"]
                       and withdrawn["source_change"]["replacement"] == withdrawn["source_card_id"]
                       and len(withdrawn["timeline"]) == 2,
                       "current watch equals first withdrawal instant and links old and original source versions")
            self.check(first["card"]["reported_close_usd"] == "62.64"
                       and first["card"]["case_buy_price_cap"] == "62.76"
                       and first["card"]["valid_until"] == "2025-01-23T21:00:00Z"
                       and withdrawn["card"]["case_buy_price_cap"] is None
                       and withdrawn["card"]["reported_close_usd"] is None
                       and all(item["card"]["price_purpose"] == "historical_valuation_reference_only"
                               for item in (first, withdrawn)), "both prices are scoped to historical valuation")
            for version in (first, withdrawn):
                card = version["card"]
                self.check(card["research_case_eligible"] is True and card["execution_eligible"] is False
                           and card["can_create_execution_target"] is False
                           and version["can_create_execution_target"] is False
                           and all(card[key] is None for key in (
                               "trading_eligibility", "executable_quote_usd", "buy_price_cap", "order_target"
                           )), "all actionable prices, targets and real qualification excluded")
            self.check(not any(row["id"] == "c_oct_next_session" for row in first["evidence"])
                       and any(row["id"] == "c_oct_next_session" and row["data"]["payload"]["open_usd"] == "63.44"
                               for row in withdrawn["evidence"])
                       and any(row["id"] == "c_q4" and row["data"]["available_at"] == WITHDRAW
                               and row["data"]["payload"]["period_end"] == "2024-12-31"
                               for row in withdrawn["evidence"]),
                       "after-the-fact price review and Q4 figures are excluded from the initial cutoff")
            self.check(self.collect_originals() == originals,
                       "Macy’s, NVIDIA and synthetic native API results unchanged")
            self.get(API + "/" + KEY, status=404, scope="synthetic")

            first_page = self.visible_at(FIRST, archive, area=PAGE)
            current_page = self.visible_at(WITHDRAW, archive, area=PAGE)
            listing = self.get(PAGE, as_of=WITHDRAW, known_as_of=archive)
            self.check(all(token in first_page for token in (
                "花旗集团 · 价值", "历史候选", "62.64 美元", "62.76 USD", "约 45%", "7.0%",
                "缺当时可用的可执行报价", "花旗第三季度财务", "Portal 实际导入"
            )) and not any(token in first_page for token in ("63.44 美元", "第四季度财务", "撤回。")),
                 "live native historical HTML presents researched prices, risks, sources and archive time")
            self.check(all(token in current_page for token in (
                "观察", "原候选已于", "原候选", "撤回前版", "本版未设买入条件",
                "花旗第四季度财务", "89.34 美元", "6.1%", "63.44"
            )) and "62.76 USD" not in current_page and "/citi-value?" in listing
                       and "花旗集团 · 价值" in listing, "live native list and detail show withdrawal and historical links")
            for name, contents in (
                ("historical.json", first), ("withdrawn.json", withdrawn),
                ("historical.html", first_page), ("withdrawn.html", current_page), ("list.html", listing),
            ):
                self.save(name, contents)

        frozen = sha256((self.state / DB).read_bytes()).hexdigest()
        with self.server("candidate_reopen", launcher):
            self.check(self.rows() == rows and sha256((self.state / DB).read_bytes()).hexdigest() == frozen,
                       "reopen is byte-stable with the exact original Portal import timestamp")
            self.visible_at(FIRST, http.earlier(archive), status=404)
            self.check(self.visible_at(http.earlier(WITHDRAW), archive)["items"] == [first]
                       and self.visible_at(WITHDRAW, archive)["items"] == [withdrawn],
                       "native reopen still honors both historical and registration boundaries")

        fresh_state = self.run / "fresh_state"
        with self.server("candidate_fresh", launcher, fresh_state):
            fresh = self.item(KEY)
            self.check(len(self.rows(fresh_state)) == 13 and fresh["portal_imported_at"] > archive
                       and fresh["card"]["card_id"] == withdrawn["card"]["card_id"],
                       "fresh initialization has the same stable case with its own first real import time")

        with closing(sqlite3.connect(fresh_state / DB)) as db, db:
            db.execute("DELETE FROM opportunity_version WHERE key=? AND card_id=?", (KEY, fresh["card"]["card_id"]))
        corrupted = sha256((fresh_state / DB).read_bytes()).hexdigest()
        command = [sys.executable, "-B", str(launcher), "--port", "0", "--state-dir", str(fresh_state)]
        mismatch = subprocess.run(command, cwd=PROJECT, capture_output=True, text=True, timeout=15)
        self.save("partial_pair.stderr", mismatch.stderr)
        self.processes.append(dict(name="partial_pair", args=command, exit=mismatch.returncode,
                                   log="partial_pair.stderr"))
        self.check(mismatch.returncode == 2 and "CITI_EXISTING_PAIR_MISMATCH" in mismatch.stderr
                   and sha256((fresh_state / DB).read_bytes()).hexdigest() == corrupted,
                   "partial prior Citi pair is rejected with no rewrite of scratch SQLite")
        return dict(
            status="PASS_ISOLATED_NATIVE_PORTAL",
            source_intake_at=first["source_capture_at"],
            actual_portal_imported_at=archive,
            historical_decision_at=FIRST,
            historical_withdrawal_at=WITHDRAW,
            new_card_ids=[row[0] for row in citi],
            source_card_ids=[first["source_card_id"], withdrawn["source_card_id"]],
            database_sha256=frozen,
            rows=dict(preserved_historical=8, preserved_synthetic=3, new_historical=2, total=13),
            checks_passed=len(self.checks),
            checks=self.checks,
            http_calls=self.calls,
            processes=self.processes,
            browser_visual_validation=False,
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_name")
    name = parser.parse_args().run_name
    if "/" in name or name in {"", ".", ".."}:
        parser.error("Use an unused subdirectory name inside wave11")
    run = HERE / name
    run.mkdir()
    check = Checks(run)
    try:
        result = check.verify()
    except Exception as exc:
        check.save("verification.json", dict(status="ISSUES", error=str(exc), checks=check.checks,
                                             http_calls=check.calls, processes=check.processes))
        raise
    check.save("verification.json", result)
    print(result["status"], result["checks_passed"], len(result["http_calls"]))


if __name__ == "__main__":
    main()
