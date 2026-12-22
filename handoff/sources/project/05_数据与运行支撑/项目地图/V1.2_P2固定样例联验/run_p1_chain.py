"""Run the pinned synthetic V1.2 chain through the actual CLI and Portal HTTP."""
import argparse
from collections import Counter
from contextlib import closing
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
from urllib.request import urlopen

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[2]
PACK = HERE.parent / "V1.2_P1共用测试包_1.0.0"
EXPECTED_MANIFEST = "58b36d4dbd6e0d7a233341bcdfd35fe65a5ed1d2bef2ac20e9ee1860c74685d9"
RESEARCH = PROJECT / "01_投资目标与研究/V1.2判断卡制作/research_handoff.py"
SELECT = PROJECT / "因子研究与量化选股/V1.2选股制作/build_p1_target.py"
LEDGER = PROJECT / "03_风控与交易执行/V1.2自有模拟/paper_ledger.py"
REPORT = HERE / "replay.py"
SERVE = PROJECT / "05_数据与运行支撑/Investment_OS_2.0/serve.py"
OPENING = "2026-12-08T14:30:00Z"


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def require(ok, label):
    if not ok:
        raise RuntimeError(label)


def run(out):
    require(digest(PACK / "manifest.json") == EXPECTED_MANIFEST, "P1 manifest differs")
    out.mkdir(parents=True, exist_ok=False)
    steps = []
    control = ("--manifest-sha256", EXPECTED_MANIFEST)

    def invoke(key, entry, *args, expected_error=None):
        argv = [sys.executable, "-B", str(entry), *map(str, args)]
        with (out / "steps.jsonl").open("a", encoding="utf-8") as log:
            result = subprocess.run(argv, text=True, capture_output=True, timeout=90)
            row = {"step": key, "argv": argv, "exit": result.returncode}
            steps.append(row)
            if result.stderr:
                (out / (key + ".stderr.txt")).write_text(result.stderr, encoding="utf-8")
            path = out / (key + ".json")
            try:
                if expected_error:
                    row["expected_error"] = expected_error
                    require(result.returncode != 0 and expected_error in result.stderr, key + " rejection")
                else:
                    require(result.returncode == 0, key + " failed: " + result.stderr)
                    json.loads(result.stdout)
                    path.write_text(result.stdout, encoding="utf-8")
                    row["sha256"] = digest(path)
            finally:
                log.write(json.dumps(row, ensure_ascii=False) + "\n")
        return path

    def data(path):
        return json.loads(path.read_bytes())

    snapshot = invoke("05_snapshot", RESEARCH, "publish", *control, "--cutoff", "2026-12-07T21:06:00Z")
    card_args = ("--snapshot", snapshot, "--snapshot-sha256", data(snapshot)["content_sha256"])
    card = invoke("01_value", RESEARCH, "judge", *card_args, "--path", "value")
    no_card = invoke("01_short_term", RESEARCH, "judge", *card_args, "--path", "short_term")
    no_target = invoke("02_no_target", SELECT, "--card", no_card, *control)
    require(data(no_target)["status"] == "NO_TARGET", "evidence-insufficient candidate produced a target")
    target = invoke("02_target", SELECT, "--card", card, *control)
    t = data(target)
    require(t["status"] == "TARGET" and Decimal(t["target"]["target_quantity"]) == 10, "unexpected target")
    db = out / "execution.sqlite3"
    apply = ("--db", db, "advance", "--target-id", t["target_id"])
    lookup = ("--db", db, "lookup", "--target-id", t["target_id"])
    invoke("03_submit", LEDGER, "--db", db, "submit", "--target", target)
    invoke("03_claim", LEDGER, *apply, "--kind", "claim", "--event-id", "P1-CLAIM", "--at", OPENING)
    pending = invoke("03_unknown", LEDGER, *apply, "--kind", "unknown",
                     "--event-id", "P1-UNKNOWN", "--at", OPENING)
    invoke("04_reject_unknown", REPORT, "report-from-03", *control, "--ledger", pending,
           expected_error="LEDGER_NOT_SETTLED")
    fill = ("--kind", "fill", "--at", OPENING, "--fill-id", "P1-FILL", "--qty", "4.000000",
            "--price", "10.00", "--fee", "1.00")
    partial = invoke("03_partial", LEDGER, *apply, *fill, "--event-id", "P1-FILL-ACK")
    repeated = invoke("03_repeat_receipt", LEDGER, *apply, *fill, "--event-id", "P1-FILL-ACK-REPEAT")
    require(data(partial) == data(repeated) and data(partial)["reserved_quantity"] == "6.000000",
            "duplicate acknowledgement or unknown reservation drift")
    invoke("03_cancel", LEDGER, *apply, "--kind", "cancel", "--event-id", "P1-CANCEL",
           "--at", "2026-12-08T14:31:00Z")
    ledger = invoke("03_reopen", LEDGER, *lookup)
    invoke("03_submit_replay", LEDGER, "--db", db, "submit", "--target", target)
    with closing(sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True)) as db_read:
        rows = db_read.execute("SELECT kind FROM event").fetchall()
        require(Counter(v[0] for v in rows) == dict.fromkeys(("submit", "claim", "unknown", "fill", "cancel"), 1),
                "Unexpected event counts")
    l = data(ledger)
    require(l["cash"] == "959.00" and l["quantity"] == "4.000000" and l["reserved_quantity"] == "0.000000",
            "Wrong ledger balances")

    report = invoke("04_report", REPORT, "report-from-03", *control, "--ledger", ledger)
    r = data(report)
    require((r["closing_nav"], r["net_return_pct"], r["fees"]) == ("999.00", "-0.10", "1.00"),
            "Wrong performance")
    histdb = out / "history.sqlite3"
    published = invoke("05_publish", REPORT, "publish-from-03", *control, "--db", histdb, "--report", report,
                       "--card", card, "--ledger", ledger)
    run_id = data(published)["run_id"]
    local = invoke("05_reopen", REPORT, "history", "--db", histdb, "--run-id", run_id)
    require(data(local)["original_ledger"] == l, "Portal storage ledger drift")

    feedback = (*control, "--db", histdb, "--run-id", run_id)
    before_release = "2026-12-08T14:59:59.999999Z"
    release = "2026-12-08T15:00:00Z"
    later = "2026-12-08T15:00:01Z"
    invoke("04_feedback_early_receive", REPORT, "receive-feedback", *feedback, "--consumer", "01",
           "--as-of", before_release, expected_error="P1_FEEDBACK_NOT_YET_AVAILABLE")
    invoke("04_feedback_naive_cutoff", REPORT, "read-feedback", *feedback, "--consumer", "01",
           "--as-of", "2026-12-08T15:00:00", expected_error="P1_FEEDBACK_CUTOFF_TIMEZONE_REQUIRED")
    received_01 = data(invoke("01_feedback_receive", REPORT, "receive-feedback", *feedback,
                              "--consumer", "01", "--as-of", release))
    before_01 = data(invoke("01_feedback_before_release", REPORT, "read-feedback", *feedback,
                            "--consumer", "01", "--as-of", before_release))
    require(before_01 == {"status": "NOT_VISIBLE", "consumer": "01"}, "Future feedback was visible to 01")
    before_02 = data(invoke("02_feedback_before_receipt", REPORT, "read-feedback", *feedback,
                            "--consumer", "02", "--as-of", release))
    require(before_02 == {"status": "NOT_VISIBLE", "consumer": "02"}, "01 receipt leaked to 02")
    received_02 = data(invoke("02_feedback_receive", REPORT, "receive-feedback", *feedback,
                              "--consumer", "02", "--as-of", later))
    for consumer, first, at in (("01", received_01, release), ("02", received_02, later)):
        record = first["receipt"]
        require(first["status"] == "RESEARCH_EVIDENCE_ACCEPTED" and record["consumer"] == consumer
                and record["received_at"] == at and record["available_at"] == release
                and record["card_id"] == data(card)["card"]["card_id"] and record["target_id"] == t["target_id"]
                and record["ledger_id"] == l["ledger_id"] and record["report_id"] == r["report_id"],
                "Feedback lost its source version binding")
        readback = invoke(consumer + "_feedback_reopen", REPORT, "read-feedback", *feedback,
                          "--consumer", consumer, "--as-of", at)
        duplicate = invoke(consumer + "_feedback_repeat", REPORT, "receive-feedback", *feedback,
                           "--consumer", consumer, "--as-of", "2026-12-08T15:05:00Z")
        require(data(readback) == data(duplicate) == first, "Feedback replay changed the first receipt")
    with closing(sqlite3.connect(histdb.resolve().as_uri() + "?mode=ro", uri=True)) as db_read:
        count = db_read.execute("SELECT COUNT(*) FROM items WHERE kind = ?", ("feedback_receipt",)).fetchone()
        require(count == (2,), "Feedback replay changed the recorded receipt count")

    argv = [sys.executable, "-B", str(SERVE), "--port", "0", "--state-dir", str(out / "portal_state"),
            "--history-db", str(histdb), "--run-id", run_id]
    portal = []
    for _ in range(2):
        with subprocess.Popen(argv, stdout=subprocess.PIPE, text=True) as server:
            try:
                endpoint = re.search(r"127\.0\.0\.1:(\d+)", server.stdout.readline())
                require(endpoint, "Portal startup")
                url = "http://127.0.0.1:" + endpoint.group(1) + "/api/simulation/latest"
                with urlopen(url, timeout=5) as response:
                    payload = json.load(response)
                    require(payload["run_id"] == run_id and payload["ledger_id"] == l["ledger_id"]
                            and payload["nav"] == r["closing_nav"], "Portal HTTP record drift")
                    portal.append(payload)
            finally:
                server.terminate()
                server.wait(timeout=10)
    require(portal[0] == portal[1], "Portal differs after restart")

    result = {"scope": "synthetic_only", "manifest_sha256": EXPECTED_MANIFEST, "run_id": run_id,
              "ledger_id": l["ledger_id"], "status": "PASS", "portal_http_restarts": len(portal),
              "feedback_receipts": {"01": received_01["receipt"], "02": received_02["receipt"]},
              "steps": steps, "entry_sha256": {p.name: digest(p) for p in
                                                (Path(__file__), RESEARCH, SELECT, LEDGER, REPORT, SERVE)}}
    (out / "result.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"{run_id} NAV={r['closing_nav']} steps={len(steps)} HTTP={len(portal)}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    run(parser.parse_args().output.resolve())
