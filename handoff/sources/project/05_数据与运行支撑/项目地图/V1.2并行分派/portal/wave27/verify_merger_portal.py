"""Verify six sealed merger previews through native 03, Portal CLI and loopback HTTP."""
import argparse
from contextlib import closing, contextmanager
from datetime import datetime, timedelta
from fractions import Fraction
from hashlib import sha256
from html.parser import HTMLParser
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import time
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import build_opener, ProxyHandler


WAVE = Path(__file__).resolve().parent
PROJECT = WAVE.parents[4]
AREA = Path("05_数据与运行支撑/Investment_OS_2.0")
V12 = WAVE.parents[1]
SOURCE = V12 / "execution/wave25/accepted"
REVIEW = SOURCE.parent / "moderator_canonical_1615/CANONICAL_READBACK.json"
NATIVE = PROJECT / "03_风控与交易执行/V1.2自有模拟"
LEGACY = V12 / "portal/wave25/moderator_readback_canonical"
TICKERS = ("ACIA", "EIGI", "CLCT", "VRTU", "PRGX", "OXFD")
OLD_CASES = {"spy-etf": "publish_spy-etf", "spx-cash": "publish_spx-cash",
             "spx-20231020-put": "publish_spx-20231020-put", "spy-option-same-day": "first_publish"}
API = "/api/asset-research-preview"
PAGE = "/apps/web/asset-research-preview"
REPO_TOOLS = PROJECT / AREA / "domains/historical_performance"


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def json_file(path):
    return json.loads(path.read_bytes())


def before(value):
    return (datetime.fromisoformat(value) - timedelta(microseconds=1)).isoformat().replace("+00:00", "Z")


class Links(HTMLParser):
    def __init__(self, raw):
        super().__init__()
        self.targets = []
        self.feed(raw)

    def handle_starttag(self, tag, attributes):
        if tag == "a":
            self.targets.append(dict(attributes).get("href"))


def verify(portal, out):
    out.mkdir()
    state = out / "state"
    state.mkdir()
    store_name = "asset_research_preview.sqlite3"
    database = state / store_name
    shared_files = (SOURCE / "ledger.sqlite3", SOURCE / "run_metadata.json", REVIEW,
                    NATIVE / "historical_merger_registry.json", NATIVE / "historical_merger_registry.py",
                    NATIVE / "historical_merger_cli.py", NATIVE / "historical_portfolio.py",
                    REPO_TOOLS / "asset_research.py", REPO_TOOLS / "asset_research_routes.py",
                    LEGACY / "state" / store_name)
    inputs = {path: digest(path) for path in shared_files}
    shutil.copyfile(LEGACY / "state" / store_name, database)
    old = {case: json_file(LEGACY / (name + ".json")) for case, name in OLD_CASES.items()}
    inputs.update({LEGACY / (name + ".json"): digest(LEGACY / (name + ".json")) for name in OLD_CASES.values()})
    jobs, requests, processes = [], [], []

    def run(name, *args, expected=0):
        argv = [sys.executable, "-B", *map(str, args)]
        proc = subprocess.run(argv, cwd=portal, capture_output=True, timeout=25)
        artifact = out / (name + ".json")
        artifact.write_bytes(proc.stdout)
        if proc.stderr:
            (out / (name + ".stderr")).write_bytes(proc.stderr)
        jobs.append({"name": name, "argv": argv, "cwd": str(portal), "exit": proc.returncode,
                     "stdout_sha256": digest(artifact), "stderr": proc.stderr.decode()})
        assert proc.returncode == expected, (name, proc.stdout, proc.stderr)
        return json.loads(proc.stdout) if proc.stdout else proc.stderr.decode().strip()

    def preview(name, command, case, *args, expected=0):
        return run(name, "-m", "domains.historical_performance.asset_research", "--state-dir",
                   state, command, "--case", case, *args, expected=expected)

    @contextmanager
    def server(name, server_state=state):
        log = out / (name + ".log")
        argv = [sys.executable, "-B", "serve.py", "--port", "0", "--state-dir", str(server_state),
                "--asset-research-preview"]
        with log.open("wb") as stream:
            proc = subprocess.Popen(argv, cwd=portal, stdout=stream, stderr=stream, stdin=subprocess.DEVNULL)
            proof = {"name": name, "pid": proc.pid, "argv": argv, "cwd": str(portal)}
            processes.append(proof)
            try:
                stop = time.monotonic() + 12
                while time.monotonic() < stop:
                    lines = log.read_text().splitlines()
                    match = next((line for line in lines if line.startswith("Investment OS: http://127.0.0.1:")), None)
                    if match:
                        proof["listen"] = match.split(" ", 2)[2].removesuffix("/apps/web/")
                        break
                    assert proc.poll() is None, (name, lines)
                    time.sleep(0.025)
                else:
                    raise RuntimeError("Portal startup timed out")
                yield proof["listen"]
            finally:
                if proc.poll() is None:
                    proc.terminate()
                proof["exit"] = proc.wait(timeout=8)
                proof["log_sha256"] = digest(log)

    opener = build_opener(ProxyHandler({}))

    def web(name, base, path, *, status=200, html=False, **query):
        url = base + path + ("?" + urlencode(query) if query else "")
        try:
            response = opener.open(url, timeout=15)
        except HTTPError as error:
            response = error
        with response:
            raw, code, media = response.read(), response.code, response.headers.get_content_type()
        target = out / (name + (".html" if html else ".json"))
        target.write_bytes(raw)
        requests.append({"name": name, "url": url, "http": code, "body_sha256": digest(target)})
        assert code == status and media == ("text/html" if html else "application/json"), (name, code, raw)
        return raw.decode() if html else json.loads(raw)

    verify_rows = {row["case"]: row for row in json_file(REVIEW)["registrations"]}
    assert set(verify_rows) == set(TICKERS)
    allowed = {}
    for ticker in TICKERS:
        for path in (SOURCE / ticker).glob("*.json"):
            inputs[path] = digest(path)
        book = run(ticker + "_original_03_read", NATIVE / "historical_merger_cli.py", "read",
                   "--packet", SOURCE / ticker / "03_packet.json", "--db", SOURCE / "ledger.sqlite3")
        assert book == json_file(SOURCE / ticker / "03_book.json")
        assert book["run_id"] == verify_rows[ticker]["run_id"]
        case = "cash-merger-" + ticker.lower()
        registered = preview(ticker + "_publish", "publish-preview", case)
        result = registered["data"]
        report = result["report"]
        assert report == json_file(SOURCE / ticker / "04_report.json")
        assert report["report_id"] == verify_rows[ticker]["report_id"]
        assert all(x["status"] == "missing" for x in report["benchmarks"].values())
        assert report["source_ledger_id"] == book["events"][-1]["ledger_id"]
        assert report["first_input_complete_at"] == datetime.fromisoformat(
            json_file(SOURCE / "run_metadata.json")["report_input_complete_at"]).isoformat().replace("+00:00", "Z")
        assert datetime.fromisoformat(report["first_input_complete_at"]) < datetime.fromisoformat(registered["available_at"])
        assert registered["availability_clock"] == "wall_clock_utc"
        model = result["cash_merger"]
        assert Fraction(model["retired_units"]) * Fraction(model["contract_usd_per_share"]) == Fraction(model["receivable_usd"])
        assert Fraction(model["isolated_cash_usd"]) == Fraction(book["events"][-1]["cash"])
        assert model["broker_cash_available_at"] is model["actual_project_intake_at"] is None
        assert model["broker_cash_credit_in_model_usd"] == "0"
        assert preview(ticker + "_cli_before", "read", case, "--decision-at",
                       before(registered["available_at"]))["status"] == "not_yet_available"
        allowed[case] = registered

    unknown = "cash-merger-unregistered"
    assert preview("unknown_publish", "publish-preview", unknown, expected=2)["reason"] == (
        "ASSET_RESEARCH_SOURCE_NOT_ALLOWLISTED")
    fixture = out / "altered_source"
    shutil.copytree(SOURCE, fixture)
    source_packet = fixture / "ACIA/03_packet.json"
    packet = json_file(source_packet)
    packet["config"]["account_id"] = "different-unregistered-account"
    source_packet.write_text(json.dumps(packet))
    fake_argv = ("-c", "import sys; from pathlib import Path; "
                 "from domains.historical_performance import asset_research as app; "
                 "app.MERGER_ROOT = Path(sys.argv.pop(1)); app.main()", fixture, "--state-dir",
                 state, "publish-preview", "--case", "cash-merger-acia")
    assert run("unregistered_native_packet", *fake_argv, expected=2)["reason"] == "CASH_MERGER_PACKET_NOT_REGISTERED"
    shutil.copyfile(SOURCE / "ACIA/03_packet.json", source_packet)
    fake_report = fixture / "ACIA/04_report.json"
    rerun = json_file(fake_report)
    rerun.pop("report_id")
    rerun["closing_nav"] = "10.00"
    rerun["report_id"] = sha256(json.dumps(rerun, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    fake_report.write_text(json.dumps(rerun))
    assert run("rehashed_04_report", *fake_argv, expected=2)["reason"] == "ASSET_RESEARCH_MERGER_REPORT_MISMATCH"
    shutil.copyfile(SOURCE / "ACIA/04_report.json", fake_report)
    altered_db = fixture / "ledger.sqlite3"
    with closing(sqlite3.connect(altered_db)) as sql, sql:
        row = sql.execute("SELECT snapshot FROM portfolio_events WHERE run_id=? AND seq=3",
                          (verify_rows["ACIA"]["run_id"],)).fetchone()
        event = json.loads(row[0])
        event.pop("ledger_id")
        event["cash"] = "1.00"
        event["ledger_id"] = sha256(json.dumps(event, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        sql.execute("UPDATE portfolio_events SET snapshot=? WHERE run_id=? AND seq=3",
                    (json.dumps(event), verify_rows["ACIA"]["run_id"]))
    assert run("rehashed_03_ledger", NATIVE / "historical_merger_cli.py", "read", "--packet", source_packet,
               "--db", altered_db, expected=2) == "CASH_MERGER_RESULTS_NOT_REGISTERED"
    assert run("changed_sqlite_seal", *fake_argv, expected=2)["reason"] == "ASSET_RESEARCH_SOURCE_HASH_MISMATCH"

    seal = digest(database)
    first_html = {}
    for stage in ("first", "reopen1", "reopen2"):
        with server(stage) as base:
            if stage == "first":
                home = web("project_history", base, "/apps/web/research-history", html=True)
                assert PAGE in Links(home).targets
                listing = web("original_asset_page", base, PAGE, html=True)
                links = Links(listing).targets
                assert all(PAGE + "?" + urlencode({"case": case}) in links for case in (*old, *allowed))
                assert web("unknown_http", base, API, status=404, case=unknown)["error"] == "ASSET_RESEARCH_PREVIEW_UNKNOWN"
            for case, expected in {**old, **allowed}.items():
                at = expected["available_at"]
                body = web(f"{stage}_{case}", base, API, case=case, decision_at=at)
                assert body == {"status": "available", "decision_at": at, **expected}
                if case in allowed:
                    if stage == "first":
                        timed = web("early_" + case, base, API, case=case, decision_at=before(at))
                        assert timed == {"status": "not_yet_available", "decision_at": before(at)}
                        expired = web("early_page_" + case, base, PAGE, html=True, case=case, decision_at=before(at))
                        assert 'id="asset-cash-merger"' not in expired and "该时点尚无可用预览" in expired
                    page = web(f"{stage}_{case}_page", base, PAGE, html=True, case=case, decision_at=at)
                    for text in ("按合约计算的应收", "期末隔离现金余额", "当时实际券商到账", "全股票池正式基准",
                                 "缺合格基准", expected["data"]["report"]["report_id"],
                                 expected["data"]["cash_merger"]["receivable_usd"], at):
                        assert text in page, (case, text)
                    if stage == "first":
                        first_html[case] = page
                    else:
                        assert first_html[case] == page
                else:
                    page = web(f"{stage}_{case}_page", base, PAGE, html=True, case=case, decision_at=at)
                    assert expected["data"]["report"]["report_id"] in page and 'id="asset-cash-merger"' not in page
    for case, expected in allowed.items():
        assert preview("retry_" + case, "publish-preview", case) == expected
        assert preview("read_after_restart_" + case, "read", case, "--decision-at", expected["available_at"]) == {
            "status": "available", "decision_at": expected["available_at"], **expected}
    forged_state = out / "forged_preview_state"
    shutil.copytree(state, forged_state)
    tampered = json.loads(json.dumps(allowed["cash-merger-acia"]))
    tampered["data"]["cash_merger"]["isolated_cash_usd"] = "2.00"
    encoded = json.dumps(tampered, sort_keys=True, separators=(",", ":"))
    tampered["data"]["case"] = unknown
    tampered["data"]["report"]["scope"] = "isolated_asset_history_acceptance"
    unregistered = json.dumps(tampered, sort_keys=True, separators=(",", ":"))
    with closing(sqlite3.connect(forged_state / store_name)) as db, db:
        db.execute("UPDATE portal_records SET body=?, digest=? WHERE id='cash-merger-acia'",
                   (encoded, sha256(encoded.encode()).hexdigest()))
        db.execute("INSERT INTO portal_records VALUES (?, ?, ?, ?, ?)",
                   ("sealed_asset_research_preview", unknown, tampered["data"]["evidence"]["instrument_id"],
                    unregistered, sha256(unregistered.encode()).hexdigest()))
    with server("forged_preview_read", forged_state) as base:
        assert web("rehashed_preview_body_http", base, API, status=409, case="cash-merger-acia")["error"] == (
            "ASSET_RESEARCH_PREVIEW_CONTENT_CONFLICT")
        assert web("unregistered_preview_body_http", base, API, status=404, case=unknown)["error"] == (
            "ASSET_RESEARCH_PREVIEW_UNKNOWN")
    assert seal == digest(database)
    assert all(path.is_file() and digest(path) == ref for path, ref in inputs.items())
    assert len({p["pid"] for p in processes}) == 4 and all(p["exit"] == -15 for p in processes)
    return {"status": "PASS", "cases": allowed, "commands": jobs, "http": requests, "processes": processes,
            "frozen_inputs_before_after_sha256": {str(path): value for path, value in inputs.items()},
            "preview_db_after_restart_and_retry_sha256": seal, "previous_asset_previews_equal": list(old),
            "two_reopens_identical": True, "formal_same_pool_added": 0}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--portal", type=Path, default=WAVE / "mirror" / AREA)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    out = args.out.resolve()
    assert out.is_relative_to(WAVE)
    result = verify(args.portal.resolve(), out)
    (out / "verification.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(result["status"], len(result["cases"]), len(result["commands"]), len(result["http"]))
