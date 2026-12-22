"""Compare original and candidate local processes without reading the licensed price body."""
import argparse
from contextlib import contextmanager
from datetime import datetime, timedelta
from hashlib import sha256
import json
from pathlib import Path
from shutil import copyfile, copytree
import subprocess
import sys
import time
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, ProxyHandler, build_opener


WAVE = Path(__file__).resolve().parent
PROJECT = WAVE.parents[4]
AREA = Path("05_数据与运行支撑/Investment_OS_2.0")
V12 = WAVE.parents[1]
ARCHIVE = WAVE.parent / "moderator_live_source_20261208"
OLD = V12 / "execution/wave15/moderator_continuation_run_01"
MANIFEST = V12 / "execution/wave9/source_manifest.json"
HISTORY = WAVE.parent / "wave24/moderator_canonical_1517/state"
PORTAL = PROJECT / AREA
RUN_REGISTRY = Path("domains/user_config/managed_close_registry.json")
QUOTE_REGISTRY = Path("domains/historical_performance/managed_close_sources.json")
OBSERVATION = "/api/research-close-observation"
CLOSE = "/api/research-close"
INBOX = "/apps/web/research-close-local-inbox"
PAGE = "/apps/web/research-history"
SESSION = "2026-12-07"
HISTORICAL_RUN = "b0dad79ee339a98560889c0b75e78ed5d2a7680e519cd79146a3fc9f78e998b0"
INIT_FILES = ("opportunities.sqlite3", "policies.sqlite3", "admitted_history.sqlite3")


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def load(path):
    return json.loads(path.read_bytes())


def time_key(value):
    return datetime.fromisoformat(value).isoformat(timespec="microseconds").replace("+00:00", "Z")


def previous(value):
    return time_key((datetime.fromisoformat(value) - timedelta(microseconds=1)).isoformat())


def verify(output, candidate):
    output.mkdir()
    receipt = ARCHIVE / "RECEIPT.json"
    readback = ARCHIVE / "readback/MANAGED_CLOSE_SOURCE_READBACK.json"
    received, checked = time_key(load(receipt)["response_received_at"]), time_key(load(readback)["at"])
    managed_origin = HISTORY.parent / "original_managed_control_publish.stdout"
    managed_first = load(managed_origin)["registered_at"]
    worker, inbox = OLD / "worker_state/worker.sqlite3", OLD / "inbox.sqlite3"
    protected = [receipt, readback, managed_origin, worker, inbox, MANIFEST, OLD / "worker_state/close.sqlite3",
                 PORTAL / RUN_REGISTRY, PORTAL / QUOTE_REGISTRY, PORTAL / "serve.py",
                 PORTAL / "domains/user_config/managed_close.py",
                 PORTAL / "domains/historical_performance/managed_close.py",
                 PORTAL / "domains/historical_performance/close_reports.py"]
    protected += [HISTORY / f for f in INIT_FILES]
    source_hashes = {path: digest(path) for path in protected}
    requests, processes = [], []
    opener = build_opener(ProxyHandler({}))

    @contextmanager
    def serve(label, code, *, historical=True):
        state = output / ("state_" + label)
        state.mkdir()
        for filename in INIT_FILES:
            copyfile(HISTORY / filename, state / filename)
        args = [sys.executable, "-B", "serve.py", "--port", "0", "--state-dir", str(state)]
        if historical:
            args.extend(("--research-close-source", str(MANIFEST), "--research-close-worker-db", str(worker),
                         "--research-close-inbox-db", str(inbox)))
        log = output / (label + ".log")
        with log.open("wb") as stream:
            proc = subprocess.Popen(args, cwd=code, stdin=subprocess.DEVNULL, stdout=stream, stderr=stream)
            proof = {"name": label, "argv": args, "pid": proc.pid, "cwd": str(code)}
            processes.append(proof)
            try:
                limit = time.monotonic() + 10
                while time.monotonic() < limit:
                    lines = log.read_text().splitlines()
                    line = next((line for line in lines if line.startswith("Investment OS: http://127.0.0.1:")), None)
                    if line:
                        proof["listen"] = line.split(" ", 2)[2].removesuffix("/apps/web/")
                        break
                    assert proc.poll() is None, lines
                    time.sleep(0.02)
                else:
                    raise AssertionError("Portal could not start")
                yield proof["listen"]
            finally:
                if proc.poll() is None:
                    proc.terminate()
                proof["exit"] = proc.wait(timeout=6)
                proof["log_sha256"] = digest(log)

    def fetch(label, base, path, status=200, mode="json", method="GET", **query):
        url = base + path + ("?" + urlencode(query) if query else "")
        try:
            response = opener.open(Request(url, method=method), timeout=15)
        except HTTPError as exc:
            response = exc
        with response:
            raw, observed, media = response.read(), response.code, response.headers.get_content_type()
        capture = output / f"{label}.{mode}"
        capture.write_bytes(raw)
        requests.append({"request": method, "url": url, "status": observed, "content_type": media,
                         "file": capture.name, "sha256": digest(capture)})
        assert observed == status, (label, observed, raw)
        assert all(x not in raw for x in (b"licensed_prices_private", b"endpoint_without_parameters", b"last_updated_values",
                                         b"present_instruments_with_dates", b"entitlement_reference", b"response_sha256"))
        if mode == "json":
            assert media == "application/json", (label, media)
            return json.loads(raw)
        return raw.decode()

    def historical_routes(label, base):
        responses = {}
        for period, date in (("day", "2021-06-08"), ("week", "2021-06-07")):
            for timing, as_of in (("before", "2026-12-07T16:07:28.595069Z"),
                                  ("first", "2026-12-07T16:07:28.595070Z")):
                name = f"{period}_{timing}"
                responses[name] = fetch(f"{label}_{name}", base, CLOSE, date=date, period=period,
                                        strategy="combined", reported_at=as_of)
        for timing, as_of in (("before", previous(managed_first)), ("after", managed_first)):
            responses["managed_" + timing] = fetch(label + "_managed_" + timing, base, CLOSE, date="2021-06-11",
                                                  period="day", strategy="mom12m", managed_run=HISTORICAL_RUN,
                                                  reported_at=as_of)
        assert responses["managed_after"]["metrics"]["closing_nav"] == "889.40"
        assert responses["managed_before"].get("metrics") is None
        responses["inbox"] = fetch(label + "_inbox", base, INBOX, mode="html")
        assert "本机已送达</dt><dd>33</dd>" in responses["inbox"] and "外部通知</dt><dd>未启用" in responses["inbox"]
        return responses

    candidate_base = None
    with serve("baseline", PORTAL) as base:
        for date_arg in (SESSION, "2026-12-04"):
            issue = fetch("baseline_close_" + date_arg, base, CLOSE, 404, date=date_arg, period="day",
                          strategy="combined", reported_at=checked)
            assert issue == {"error": "CLOSE_PERIOD_NOT_COVERED"}
        baseline = historical_routes("baseline", base)
        html = fetch("baseline_history_page", base, PAGE, mode="html", decision_at=checked)
        assert "已核查的现行日终" not in html

    with serve("observed", candidate) as base:
        candidate_base = base
        first = fetch("first_receipt", base, OBSERVATION, date=SESSION, reported_at=received)
        assert first["quotes"] == {"status": "received", "received_at": received, "row_count": 4,
                                   "session_row_count": 2, "session_count": 2, "provider_publication_known": False}
        assert set(first) == {"schema", "date", "reported_at", "quotes", "verified_close", "notifications"}
        assert first["verified_close"] is None and first["notifications"]["local_report_delivery"] == "unverified"
        early = fetch("receipt_minus_microsecond", base, OBSERVATION, 404, date=SESSION, reported_at=previous(received))
        assert early == {"error": "CURRENT_CLOSE_RECEIPT_NOT_YET_AVAILABLE"}
        first_check = fetch("first_native_readback", base, OBSERVATION, date=SESSION, reported_at=checked)
        assert first_check["verified_close"] == {
            "observed_at": checked, "market_close_at": "2026-12-07T21:00:00.000000Z",
            "run_status": "no_approved_run", "report_status": "no_publishable_report"}
        assert first_check["notifications"] == {
            "local_report_delivery": "no_report_to_deliver", "external_delivery": "disabled_in_portal"}
        assert fetch("check_minus_microsecond", base, OBSERVATION, date=SESSION,
                     reported_at=previous(checked))["verified_close"] is None
        pages = [(previous(received), "该时点尚无已接收的行情回执", "本机已接收 4 条日线"),
                 (received, "本机已接收 4 条日线，本交易日 2 条", "无已批准运行"),
                 (checked, "无可送达的现行报表", "当前交易已发单")]
        for label, (stamp, phrase, forbidden) in enumerate(pages):
            page = fetch(f"current_page_{label}", base, PAGE, mode="html", decision_at=stamp)
            assert 'data-current-session="2026-12-07"' in page and phrase in page and forbidden not in page
            if label == 2:
                assert "无已批准运行" in page and "无可发布报告" in page and "此 Portal 查询未启用" in page
        assert fetch("future_cutoff", base, OBSERVATION, 400, date=SESSION, reported_at="2099-01-01T00:00:00Z") == {
            "error": "CURRENT_CLOSE_OBSERVATION_FUTURE_CUTOFF"}
        assert fetch("other_session", base, OBSERVATION, 404, date="2026-12-04", reported_at=checked) == {
            "error": "CURRENT_CLOSE_OBSERVATION_NOT_FOUND"}
        assert fetch("bad_timestamp", base, OBSERVATION, 400, date=SESSION, reported_at="2026-12-08T05:26:07") == {
            "error": "INVALID_CURRENT_CLOSE_OBSERVATION_QUERY"}
        assert fetch("write_denied", base, OBSERVATION, 405, method="POST", date=SESSION, reported_at=checked) == {
            "error": "READ_ONLY"}
        assert fetch("current_report_direct_unchanged", base, CLOSE, 404, date=SESSION, period="day",
                     strategy="combined", reported_at=checked) == {"error": "CLOSE_PERIOD_NOT_COVERED"}
        assert fetch("current_managed_report_unregistered", base, CLOSE, 404, date=SESSION, period="day",
                     strategy="mom12m", managed_run=HISTORICAL_RUN, reported_at=checked) == {
            "error": "MANAGED_CLOSE_NOT_REGISTERED"}
        assert historical_routes("candidate", base) == baseline
        client_command = ["node", str(WAVE / "verify_current_close_client.cjs"), base, previous(received), received, checked]
        client = subprocess.run(client_command, cwd=candidate, capture_output=True, timeout=24)
        (output / "client_dom.json").write_bytes(client.stdout)
        (output / "client_dom.stderr").write_bytes(client.stderr)
        assert client.returncode == 0, client.stderr
        assert len(json.loads(client.stdout)) == 5

    with serve("reopened_observation", candidate, historical=False) as base:
        assert fetch("reopened_unchanged_state", base, OBSERVATION, date=SESSION, reported_at=checked) == first_check
        assert fetch("inbox_without_archive", base, INBOX, mode="html").count("此服务尚未配置本机收件") == 1
    drift_root = output / "drift_mirror"
    copytree(candidate.parents[1], drift_root, symlinks=True)
    drift = drift_root / AREA
    registry = drift / RUN_REGISTRY
    registry.write_bytes(registry.read_bytes() + b"\n")
    with serve("changed_registry", drift) as base:
        changed = fetch("changed_registry_read", base, OBSERVATION, date=SESSION, reported_at=checked)
        assert changed["verified_close"] is None and changed["verification_changed"] is True
        assert changed["quotes"] == first["quotes"] and changed["notifications"]["local_report_delivery"] == "unverified"
        html = fetch("changed_registry_page", base, PAGE, mode="html", decision_at=checked)
        assert "来源登记有变化，状态待复核" in html and "无已批准运行" not in html
    assert all(digest(path) == checksum for path, checksum in source_hashes.items())
    assert all(proc["exit"] == -15 for proc in processes)
    return {"status": "PASS", "source_readback": first_check, "receipt_before": previous(received),
            "readback_before": previous(checked), "processes": processes, "http": requests,
            "client_command": {"argv": client_command, "endpoint": candidate_base, "exit": client.returncode,
                               "stdout_sha256": digest(output / "client_dom.json"), "cases": 5},
            "input_sha256_before_after": {str(k): v for k, v in source_hashes.items()},
            "historical_close_and_inbox_unchanged": True, "source_drift_disables_verified_claims": True,
            "current_report_published": False, "external_sends": 0}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--portal", type=Path, default=WAVE / "mirror" / AREA)
    parser.add_argument("--out", required=True, type=Path)
    args = parser.parse_args()
    target = args.out.resolve()
    assert target.is_relative_to(WAVE)
    result = verify(target, args.portal.resolve())
    (target / "verification.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(result["status"], len(result["http"]), len(result["processes"]), result["client_command"]["cases"])
