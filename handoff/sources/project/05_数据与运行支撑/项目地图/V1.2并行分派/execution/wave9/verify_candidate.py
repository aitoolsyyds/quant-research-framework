"""Exercise the patched local entrypoint over loopback against real, pinned checkpoints."""
import argparse
from contextlib import closing, contextmanager
from datetime import datetime, timedelta
from hashlib import sha256
import http.client
import json
from pathlib import Path
import select
import shlex
import shutil
import sqlite3
import subprocess
import sys
from urllib.parse import urlencode, urlsplit

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
PORTAL = Path("05_数据与运行支撑/Investment_OS_2.0")
SEED = HERE.parent / "wave8/check_03"
API = "/api/research-close"
ORG = "/api/research-history"


def stamp(at):
    return at.isoformat().replace("+00:00", "Z")


def prior(value):
    return stamp(datetime.fromisoformat(value) - timedelta(microseconds=1))


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


def query(strategy, period, day, at):
    return API + "?" + urlencode({"strategy": strategy, "period": period, "date": day, "reported_at": at})


class Test:
    def __init__(self, output, mirror, source):
        self.output, self.mirror, self.source = output, mirror, source
        self.processes, self.checks, self.http = [], [], []

    def assert_eq(self, label, actual, expected):
        if actual != expected:
            raise AssertionError(f"{label}: {actual!r} != {expected!r}")
        self.checks.append(label)

    @contextmanager
    def serve(self, label, source):
        args = [sys.executable, "-B", str(self.mirror / PORTAL / "serve.py"),
                "--port", "0", "--state-dir", str(self.output / "normal_local_state")]
        if source is not None:
            args.extend(("--research-close-source", str(source)))
        with subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                              cwd=PROJECT) as child:
            try:
                ready, _, _ = select.select([child.stdout], [], [], 15)
                assert ready and (line := child.stdout.readline()).startswith("Investment OS: "), child.poll()
                address = urlsplit(line.strip().split(": ", 1)[1])
                assert address.hostname == "127.0.0.1" and address.port
                yield address.port
            finally:
                if child.poll() is None:
                    child.terminate()
                _, stderr = child.communicate(timeout=10)
                (self.output / f"{label}_service.log").write_text(stderr)
                self.processes.append({"label": label, "command": shlex.join(args), "pid": child.pid,
                                       "exit_code_after_stop": child.returncode})

    def request(self, port, label, path, status=200, *, method="GET", headers=None):
        with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=5)) as conn:
            conn.request(method, path, headers=headers or {})
            response = conn.getresponse()
            raw = response.read()
            self.assert_eq(label + "_http_status", response.status, status)
            self.assert_eq(label + "_no_store", response.getheader("Cache-Control"), "no-store")
            value = json.loads(raw) if raw else None
        self.http.append({"request": path, "method": method, "status": status, "label": label})
        if value is not None:
            save(self.output / (label + ".json"), value)
        return value

    def run(self):
        source = read(self.source)
        durable_db = PROJECT / source["checkpoint_db"]["path"]
        self.assert_eq("source_hash_start", digest(durable_db), source["checkpoint_db"]["sha256"])
        with closing(sqlite3.connect(durable_db.as_uri() + "?mode=ro", uri=True)) as db:
            rows = [(seq, date, json.loads(body), checksum) for seq, date, body, checksum in
                    db.execute("SELECT sequence,as_of,body,digest FROM observations ORDER BY sequence")]
        available = {(row["week"], row["strategy"], row["weekly"]["status"]): (seq, seen, row, sig)
                     for seq, seen, row, sig in rows}
        first = available["2021-05-31", "combined", "pending_close"][1]
        delayed = available["2021-06-07", "combined", "receipt_delayed"][1]
        seq, done, finished, seq_sha = available["2021-06-07", "combined", "ready"]
        holiday_done = available["2021-05-31", "combined", "ready"][1]
        retained = read(SEED / "after_sigkill.json")
        work = next(row for row in retained["checkpoints"] if row["strategy"] == "mom12m")
        original_db = PROJECT / "05_数据与运行支撑/项目地图/V1.2中控联调/combined_portal_run_001/portal_receipt.json"
        report = read(original_db)["history"]["original_publication"]
        ordinary_path = query("combined", "week", "2021-06-07", done)
        daily_path = query("combined", "day", "2021-06-08", done)
        with self.serve("candidate_before_restart", self.source) as port:
            early = self.request(port, "before_original_04_publication", query("combined", "week", "2021-06-07",
                                                                               prior(report["feedback_available_at"])))
            self.assert_eq("no_future_report_or_checkpoint", (early["original_report"], early["checkpoint"], early["metrics"]),
                           (None, None, None))
            waiting = self.request(port, "holiday_week_first_day_awaiting_quotes",
                                   query("combined", "day", "2021-06-01", first))
            self.assert_eq("pending_day_visible_at_first_checkpoint",
                           (waiting["status"], waiting["phase"], waiting["metrics"]), ("awaiting_receipt", "pending", None))
            closed = self.request(port, "memorial_day_not_trading", query("combined", "day", "2021-05-31", holiday_done))
            self.assert_eq("holiday_is_not_eod_task", (closed["status"], closed["reason"], closed["metrics"]),
                           ("non_trading_day", "Memorial Day", None))
            weekly = self.request(port, "holiday_week_report", query("combined", "week", "2021-05-31", holiday_done))
            self.assert_eq("holiday_full_week_and_seed_report", (weekly["phase"], weekly["metrics"]["closing_nav"],
                                                               weekly["original_report"]["report_id"]),
                           ("ready", "1984.36", report["report_id"]))
            early = self.request(port, "one_microsecond_before_gap_checkpoint",
                                 query("combined", "week", "2021-06-07", prior(delayed)))
            self.assert_eq("no_checkpoint_before_first_actual_report_time", early["status"], "not_yet_reported")
            overdue = self.request(port, "ordinary_week_overdue", query("combined", "week", "2021-06-07", prior(done)))
            self.assert_eq("missing_week_retains_no_financial_metrics",
                           (overdue["phase"], overdue["metrics"], overdue["missing_sessions"]),
                           ("overdue", None, ["2021-06-08","2021-06-09"]))
            daily = self.request(port, "ordinary_day_overdue", query("combined", "day", "2021-06-08", delayed))
            self.assert_eq("missing_day_reports_quote_identifiers", (daily["phase"], bool(daily["missing_quote_keys"])),
                           ("overdue", True))
            weekly_ready = self.request(port, "ordinary_week_late_backfill", ordinary_path)
            self.assert_eq("ordinary_backfill_and_original_report_version",
                           (weekly_ready["phase"], weekly_ready["metrics"]["closing_nav"], weekly_ready["checkpoint"]["sequence"],
                            weekly_ready["checkpoint"]["sha256"], weekly_ready["original_report"]["report_id"],
                            [row["phase"] for row in weekly_ready["timeline"]]),
                           ("backfilled", "2045.57", seq, seq_sha, report["report_id"], ["overdue","backfilled"]))
            daily_ready = self.request(port, "ordinary_day_late_backfill", daily_path)
            booked = next(item for item in finished["sessions"] if item["key"] == "2021-06-08")
            self.assert_eq("daily_exact_ledger_link_before_after",
                           (daily_ready["phase"], daily_ready["ledger_snapshot_id"], daily_ready["metrics"]["closing_nav"]),
                           ("backfilled", booked["last_ledger_snapshot_id"], booked["closing_nav"]))
            self.assert_eq("close_and_original_open_valuation_bases_stay_distinct",
                           (daily_ready["valuation_basis"], daily_ready["original_report"]["valuation_basis"],
                            daily_ready["original_report"]["currency"]),
                           ("split_normalized_daily_close", "split_normalized_session_open", "USD"))
            survivor = self.request(port, "crash_committed_first_survives",
                                    query("mom12m", "week", "2021-05-31", work["as_of"]))
            rolled = self.request(port, "crash_staged_second_invisible",
                                   query("assetgrowth", "week", "2021-05-31", work["as_of"]))
            self.assert_eq("wave8_actual_kill_boundary_via_consumer", (survivor["phase"], rolled["phase"], rolled["metrics"]),
                           ("ready", "pending", None))
            self.request(port, "head_readonly", ordinary_path, method="HEAD")
            self.request(port, "post_refused", ordinary_path, 405, method="POST")
            for label, path, status, error in (
                ("strict_timezone", query("combined","week","2021-06-07","2026-12-07T16:07:28"),400,"INVALID_CLOSE_QUERY"),
                ("duplicate_param", ordinary_path+"&date=2021-06-07",400,"INVALID_CLOSE_QUERY"),
                ("non_monday_period", query("combined","week","2021-06-08",done),400,"INVALID_CLOSE_QUERY"),
                ("missing_timestamp",API+"?strategy=combined&period=week&date=2021-06-07",400,"INVALID_CLOSE_QUERY"),
                ("unbound_date",query("combined","day","2018-06-01",done),404,"CLOSE_PERIOD_NOT_COVERED"),
                ("unbound_strategy",query("other","week","2021-06-07",done),404,"CLOSE_STRATEGY_NOT_COVERED"),
            ):
                body = self.request(port, label, path, status)
                self.assert_eq(label+"_specific_error", body["error"], error)
            self.request(port, "invalid_host_refused", daily_path, 400, headers={"Host":"example.test"})
            old = self.request(port, "canonical_2021_report_still_accessible", ORG+"/combined")
            alt = self.request(port, "canonical_2018_report_still_accessible", ORG+"/combined?window=2018-03-to-06")
            self.assert_eq("existing_2021_and_2018_portal_intact",
                           (old["report"]["closing_nav"],alt["report"]["closing_nav"]), ("1709.01","2021.52"))
        with self.serve("candidate_after_restart", self.source) as port:
            self.assert_eq("restart_week_identical", self.request(port,"reopened_week",ordinary_path), weekly_ready)
            self.assert_eq("restart_day_identical", self.request(port,"reopened_day",daily_path), daily_ready)
        with self.serve("candidate_unconfigured", None) as port:
            disabled = self.request(port, "route_opt_in_required", ordinary_path, 404)
            self.assert_eq("disabled_route_reason", disabled, {"error":"CLOSE_SOURCE_NOT_CONFIGURED"})
        touched = self.output / "copy_with_wrong_report.sqlite3"
        shutil.copyfile(durable_db, touched)
        with closing(sqlite3.connect(touched)) as db, db:
            original = db.execute("SELECT body FROM observations WHERE sequence=?", (seq,)).fetchone()[0]
            changed = json.loads(original)
            changed["weekly"]["report_id"] = "0"*64
            text = json.dumps(changed, ensure_ascii=False, sort_keys=True, separators=(",",":"))
            db.execute("UPDATE observations SET body=?,digest=? WHERE sequence=?",
                       (text,sha256(text.encode()).hexdigest(),seq))
        registry = self.output / "tampered_test_manifest.json"
        source["checkpoint_db"]["path"] = str(touched.relative_to(PROJECT))
        save(registry,source)
        with self.serve("candidate_bad_sqlite_seal", registry) as port:
            value = self.request(port,"changed_seal_rejected",ordinary_path,409)
            self.assert_eq("changed_seal_reason",value,{"error":"CLOSE_HISTORY_BINDING_INVALID"})
        source["checkpoint_db"]["sha256"] = digest(touched)
        bad_binding = self.output / "rehashed_bad_binding_manifest.json"
        save(bad_binding,source)
        with self.serve("candidate_bad_04_binding", bad_binding) as port:
            value = self.request(port,"rehashed_04_report_mismatch_rejected",ordinary_path,409)
            self.assert_eq("rehashed_bad_binding_reason",value,{"error":"CLOSE_HISTORY_BINDING_INVALID"})
        self.assert_eq("native_checkpoint_immutable", digest(durable_db), read(self.source)["checkpoint_db"]["sha256"])


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--mirror", type=Path, required=True)
    cli.add_argument("--source", type=Path, required=True)
    cli.add_argument("--out", type=Path, required=True)
    args = cli.parse_args()
    output = args.out.resolve()
    assert output.is_relative_to(HERE) and output != HERE
    output.mkdir()
    test = Test(output, args.mirror.resolve(), args.source.resolve())
    try:
        test.run()
    finally:
        save(output/"verification.json",{"checks":test.checks,"processes":test.processes,"http":test.http})
    print(json.dumps({"status":"PASS","checks":len(test.checks),"processes":len(test.processes),"http":len(test.http)}))


if __name__ == "__main__":
    main()
