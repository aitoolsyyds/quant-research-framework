"""Apply the page patch in a fresh local mirror, then check actual Portal HTTP."""
from contextlib import contextmanager
from hashlib import sha256
from http.client import HTTPConnection
import json
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import sys
from urllib.parse import urlencode

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
AREA = Path("05_数据与运行支撑")
PORTAL = AREA / "Investment_OS_2.0"
WAVE9 = HERE.parent / "wave9"
MANIFEST = WAVE9 / "source_manifest.json"
PAGE = "/apps/web/research-history"
API = "/api/research-close"
REFERENCE = WAVE9 / "moderator_canonical"
CASES = (
    "before_original_04_publication",
    "holiday_week_first_day_awaiting_quotes",
    "memorial_day_not_trading",
    "holiday_week_report",
    "one_microsecond_before_gap_checkpoint",
    "ordinary_week_overdue",
    "ordinary_week_late_backfill",
    "ordinary_day_overdue",
    "ordinary_day_late_backfill",
    "crash_committed_first_survives",
    "crash_staged_second_invisible",
)


def seal(path):
    return sha256(path.read_bytes()).hexdigest()


def create_mirror(output, commands):
    target = output / "mirror"
    local = target / PORTAL
    local.mkdir(parents=True)
    shutil.copyfile(PROJECT / PORTAL / "serve.py", local / "serve.py")
    for folder in ("apps", "domains"):
        shutil.copytree(PROJECT / PORTAL / folder, local / folder,
                        ignore=shutil.ignore_patterns("__pycache__"))
    for source in (AREA / "项目地图", Path("01_投资目标与研究")):
        (target / source).symlink_to(PROJECT / source, target_is_directory=True)
    patch = ["patch", "-p1", "-f", "-i", str(HERE / "portal_close_history.patch")]
    for command in (patch + ["--dry-run"], patch,
                    ["node", "--check", str(local / "apps/web/research-close.js")]):
        run = subprocess.run(command, cwd=target, check=True, text=True, capture_output=True)
        commands.append({"command": shlex.join(command), "cwd": str(target), "exit": run.returncode,
                         "stdout": run.stdout.strip()})
    return local


@contextmanager
def service(portal, output, label, processes, enabled=True):
    command = [sys.executable, "-B", str(portal / "serve.py"), "--port", "0",
               "--state-dir", str(output / "state")]
    if enabled:
        command += ["--research-close-source", str(MANIFEST)]
    with (output / (label + ".log")).open("w") as log:
        process = subprocess.Popen(command, cwd=portal, stdout=subprocess.PIPE, stderr=log, text=True)
        try:
            line = process.stdout.readline()
            port = int(re.search(r"127\.0\.0\.1:(\d+)", line)[1])
            print(label, port, flush=True)
            yield port
        finally:
            process.terminate()
            code = process.wait(timeout=10)
            process.stdout.close()
            processes.append({"command": shlex.join(command), "cwd": str(portal), "pid": process.pid,
                              "termination": "SIGTERM after checks", "exit": code, "port": port})


def fetch(port, path, method="GET"):
    connection = HTTPConnection("127.0.0.1", port, timeout=15)
    try:
        connection.request(method, path)
        response = connection.getresponse()
        return response.status, dict(response.getheaders()), response.read()
    finally:
        connection.close()


def query(case):
    return urlencode({key: case[key] for key in ("strategy", "period", "date", "reported_at")})


def main():
    output = HERE / (sys.argv[1] if len(sys.argv) > 1 else "http_validation")
    assert output.resolve().parent == HERE
    output.mkdir()
    commands, processes, checks, requests = [], [], [], []
    portal = create_mirror(output, commands)
    manifest = json.loads(MANIFEST.read_text())
    database = (PROJECT / manifest["checkpoint_db"]["path"]).resolve()
    pinned = [PROJECT / PORTAL / member for member in (
        "serve.py", "apps/web/index.html", "apps/web/app.js", "apps/web/research-history.css",
        "domains/historical_performance/page.py", "domains/historical_performance/close_reports.py",
        "domains/historical_performance/data.py",
    )] + [MANIFEST, database]
    baseline = {str(path.relative_to(PROJECT)): seal(path) for path in pinned}
    assert seal(database) == manifest["checkpoint_db"]["sha256"]
    assert seal(portal / "serve.py") == seal(PROJECT / PORTAL / "serve.py")
    assert seal(portal / "domains/historical_performance/close_reports.py") == seal(
        PROJECT / PORTAL / "domains/historical_performance/close_reports.py")

    def check(label, condition):
        assert condition, label
        checks.append(label)

    def get(port, target, expected=200, method="GET"):
        status, headers, raw = fetch(port, target, method)
        check(f"{method} {target} HTTP {expected}", status == expected)
        requests.append({"target": target, "method": method, "status": status,
                         "response_sha256": sha256(raw).hexdigest()})
        return headers, raw

    histories = {}
    with service(portal, output, "configured", processes) as port:
        for key in CASES:
            sample = json.loads((REFERENCE / (key + ".json")).read_text())
            histories[key] = API + "?" + query(sample)
            headers, body = get(port, histories[key])
            check(key + " no-store", headers["Cache-Control"] == "no-store")
            check(key + " identical to accepted canonical response", json.loads(body) == sample)
        headers, body = get(port, PAGE)
        page = body.decode()
        check("accepted page route remains server-rendered", headers["Content-Type"].startswith("text/html"))
        check("page contains local JavaScript, native GET form, current strategy, and accessible status",
              all(value in page for value in ('action="/api/research-close"', 'role="status"',
                                               'value="combined"', '/apps/web/research-close.js', '日终与周汇总')))
        check("2021 opening ledger remains visible", "1709.01 USD" in page)
        check("initial page contains no injected close metrics", "2045.57" not in page)
        get(port, "/apps/web/research-close.js")
        get(port, "/apps/web/research-history.css")
        headers, alt = get(port, PAGE + "?window=2018-03-to-06&strategy=combined")
        check("2018 retains original history without 2021-only form",
              "2021.52 USD" in alt.decode() and "close-query" not in alt.decode())
        _, alt = get(port, PAGE + "?strategy=assetgrowth&decision_at=2026-12-07T16%3A07%3A28.595070Z")
        check("original decision_at and strategy remain independent", all(value in alt.decode() for value in (
            'value="assetgrowth"', 'value="2026-12-07T16:07:28.595070Z"', '939.39 USD')))
        _, raw = get(port, histories["ordinary_week_late_backfill"], 405, "POST")
        check("same source remains read-only", json.loads(raw)["error"] == "READ_ONLY")
        bad = histories["ordinary_week_late_backfill"].replace("2021-06-07", "2021-06-08")
        _, raw = get(port, bad, 400)
        check("bad Monday rejected by original endpoint", json.loads(raw)["error"] == "INVALID_CLOSE_QUERY")
    with service(portal, output, "reopen", processes) as port:
        for key in ("ordinary_week_overdue", "ordinary_week_late_backfill",
                    "ordinary_day_late_backfill", "memorial_day_not_trading"):
            _, raw = get(port, histories[key])
            check(key + " exact data after service restart", json.loads(raw) ==
                  json.loads((REFERENCE / (key + ".json")).read_text()))
    with service(portal, output, "unconfigured", processes, enabled=False) as port:
        _, raw = get(port, histories["ordinary_week_late_backfill"], 404)
        check("unconfigured is the explicit original error", json.loads(raw) == {"error": "CLOSE_SOURCE_NOT_CONFIGURED"})
        _, raw = get(port, PAGE)
        check("portal can still expose dedicated query form", "close-query" in raw.decode())
    check("pinned canonical files and source database unchanged",
          all(seal(PROJECT / path) == digest for path, digest in baseline.items()))
    (output / "verification.json").write_text(json.dumps({
        "status": "PASS", "checks": checks, "requests": requests, "commands": commands,
        "processes": processes, "pinned_inputs": baseline,
    }, indent=2, ensure_ascii=False) + "\n")
    print(len(checks), "checks,", len(requests), "requests", flush=True)


if __name__ == "__main__":
    main()
