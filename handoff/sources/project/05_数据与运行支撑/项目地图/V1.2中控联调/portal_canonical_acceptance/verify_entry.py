"""Verify the normal Investment OS server against the original replay receipts."""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory, TemporaryFile
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import urlopen


WORK = Path(__file__).resolve().parent
MAP = WORK.parents[1]
PORTAL = MAP.parent / "Investment_OS_2.0"
JOINT = WORK.parent
SIMULATION = MAP / "V1.2_P2固定样例联验/portal_demo_history.sqlite3"
SIMULATION_RUN = "549b6ee602bc35f08eff61aa044d7089df4488a71efff04465069770c90cb281"
sys.path.insert(0, str(MAP / "V1.2并行分派/portal/wave3"))
from verify_http import API, BASE, PAGE, file_sha256, http, inspect_strategy

CLOSE_FORMS = ("/api/research-close",)


@contextmanager
def server(commands, with_p1=False):
    argv = [sys.executable, "-B", str(PORTAL / "serve.py"), "--port", "0"]
    if with_p1:
        argv.extend(["--history-db", str(SIMULATION), "--run-id", SIMULATION_RUN])
    with TemporaryDirectory() as state:
        argv += ["--state-dir", state]
        with TemporaryFile(mode="w+") as log, subprocess.Popen(
            argv, stdout=subprocess.PIPE, stderr=log, text=True
        ) as process:
            try:
                ready = process.stdout.readline().strip()
                assert ready.startswith("Investment OS: http://127.0.0.1:") and ready.endswith(BASE), ready
                yield ready.removeprefix("Investment OS: ").removesuffix(BASE)
            finally:
                process.terminate()
                exit_code = process.wait(timeout=5)
                log.seek(0)
                commands.append({"argv": argv, "exit_after_requested_termination": exit_code, "http_log": log.read()})
    assert exit_code == -15


def status(base, path):
    try:
        call = urlopen(base + path, timeout=6)
    except HTTPError as err:
        call = err
    with call:
        return call.status, call.read().decode()


def historical_overlap(base, raw):
    window = "2018-03-to-06"
    listing = http(base, API + "?window=" + window)
    assert listing["window"] == window and [row["key"] for row in listing["strategies"]] == ["combined"]
    at = raw["feedback"]["feedback"]["available_at"]
    before = (datetime.fromisoformat(at) - timedelta(microseconds=1)).isoformat().replace("+00:00", "Z")
    def query(cutoff):
        return "?" + urlencode({"window": window, "decision_at": cutoff})
    pending = http(base, API + "/combined" + query(before))
    ready = http(base, API + "/combined" + query(at))
    assert pending["report"] is None and pending["feedback"] == {"status": "not_yet_available"}
    report = ready["report"]
    assert report["closing_nav"] == "2021.52" and report["fees"] == "7.18"
    assert report["report_id"] == raw["history"]["performance"]["report_id"] and ready["feedback"] == raw["feedback"]
    assert {row["status"] for row in report["benchmarks"]} == {"comparable", "missing"}
    assert any(row.get("cumulative_net_return_pct") == "0.57161070" for row in report["benchmarks"])
    page = http(base, PAGE + query(at))
    assert "2018-03 至 2018-06" in page and "2021.52 USD" in page and 'name="window"' in page
    assert http(base, API + "/combined?window=unknown", 404)["error"] == "HISTORICAL_WINDOW_NOT_FOUND"
    assert http(base, API + "/combined")["run_id"] != ready["run_id"]
    return {"run_id": ready["run_id"], "nav": report["closing_nav"], "fees": report["fees"],
            "published_at": at, "report_id": report["report_id"]}


def run():
    manifest = PORTAL / "domains/historical_performance/sources.json"
    rows = json.loads(manifest.read_bytes())
    receipts = {
        row["key"]: JOINT / row["directory"] / "portal_receipt.json" for row in rows
    }
    overlap_manifest = manifest.with_name("windows.json")
    overlap_path = JOINT / "overlap_2018_portal_run_001/portal_receipt.json"
    pinned = [path for receipt in [*receipts.values(), overlap_path]
              for path in (receipt, receipt.with_name("history.sqlite3"))]
    overlap = json.loads(overlap_path.read_bytes())
    hashes = {str(path): file_sha256(path) for path in [*pinned, manifest, overlap_manifest, SIMULATION]}
    receipts = {key: json.loads(path.read_bytes()) for key, path in receipts.items()}
    commands = []
    with server(commands, with_p1=True) as base:
        home_code, home = status(base, BASE)
        js_code, js = status(base, BASE + "app.js")
        css_code, css = status(base, BASE + "research-history.css")
        assert (home_code, js_code, css_code) == (200, 200, 200)
        assert '<script src="app.js">' in home and f'href="{PAGE}">打开历史研究绩效' in js
        assert ".history-strategies" in css
        subprocess.run(["node", "--check", "-"], input=js, text=True, check=True)
        p1 = http(base, "/api/simulation/latest")
        assert p1["scope"] == "synthetic_only" and p1["nav"] == "999.00"
        assert {item["key"] for item in http(base, API)["strategies"]} == set(receipts)
        assert http(base, API + "/combined?decision_at=now", 400)["error"] == "INVALID_DECISION_AT"
        assert http(base, API + "/combined?decision_at=a&decision_at=b", 400)["error"] == "INVALID_QUERY"
        assert http(base, API + "/unknown", 404)["error"] == "HISTORICAL_STRATEGY_NOT_FOUND"
        for path in ("/domains/historical_performance/sources.json", "/apps/web/history.sqlite3"):
            assert status(base, path)[0] == 404
        first = {key: inspect_strategy(base, key, receipt, additional_form_actions=CLOSE_FORMS)
                 for key, receipt in receipts.items()}
        first_overlap = historical_overlap(base, overlap)

    with server(commands) as base:
        assert http(base, "/api/simulation/latest", 404)["error"] == "SIMULATION_HISTORY_UNAVAILABLE"
        assert "1709.01 USD" in http(base, PAGE)
        second = {key: inspect_strategy(base, key, receipt, additional_form_actions=CLOSE_FORMS)
                  for key, receipt in receipts.items()}
        second_overlap = historical_overlap(base, overlap)
    assert first == second
    assert first_overlap == second_overlap
    assert all(file_sha256(path) == digest for path, digest in hashes.items())
    result = {
        "status": "PASS",
        "verified_at": datetime.now(timezone.utc).isoformat(),
        "canonical_server": str(PORTAL / "serve.py"),
        "strategies": {key: data["at_release"]["api"]["report"]["closing_nav"] for key, data in first.items()},
        "overlap_2018": first_overlap,
        "valuation_time_and_release_cutoff_checks": 9,
        "identical_report_and_feedback_after_restart": True,
        "p1_legacy_nav": p1["nav"],
        "no_source_files_served": True,
        "input_sha256": hashes,
        "commands": commands,
    }
    (WORK / "http_receipt.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(json.dumps({"status": result["status"], "strategies": result["strategies"]}, ensure_ascii=False))


if __name__ == "__main__":
    run()
