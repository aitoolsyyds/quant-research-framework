"""Rebuild the approved private SPY receipts, then exercise a patched mirror over loopback."""

import argparse
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from html.parser import HTMLParser
from pathlib import Path
import json
import os
import re
import select
import shutil
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import ProxyHandler, build_opener


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[4]
SUPPORT = Path("05_数据与运行支撑")
MAP = SUPPORT / "项目地图"
LANES = MAP / "V1.2并行分派"
APP = SUPPORT / "Investment_OS_2.0"
FIXTURE = LANES / "assets/spy_physical_approved_receipt_candidate"
NATIVE = Path("03_风控与交易执行/V1.2自有模拟")
SYNTHETIC_OPPORTUNITIES = Path("01_投资目标与研究/V1.2判断卡制作")
MOD = "domains.historical_performance.asset_research"
API = "/api/asset-research-preview"
PAGE = "/apps/web/asset-research-preview"
EXERCISE = "spy-physical-fixture-exercise"
NONEXERCISE = "spy-physical-fixture-nonexercise"
CASE = {EXERCISE: ("delivered", 3, "50500.00", "双腿交割完成"),
        NONEXERCISE: ("nonexercise", 1, "51000.00", "确认不行权")}
SOURCE = ROOT / FIXTURE
ENV = {"PATH": "/opt/homebrew/bin:/usr/bin:/bin", "LC_ALL": "en_US.UTF-8",
       "PYTHONDONTWRITEBYTECODE": "1", "PYTHONUNBUFFERED": "1"}
OPENER = build_opener(ProxyHandler({}))


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def command(argv, cwd, expected=0):
    out = subprocess.run(argv, cwd=cwd, env=ENV, capture_output=True, text=True, timeout=90)
    assert out.returncode == expected, (out.args, out.returncode, out.stdout, out.stderr)
    return json.loads(out.stdout)


def mirror(private, canonical=False):
    root = private / "workspace"
    app = root / APP
    app.mkdir(parents=True)
    for name in ("domains", "apps"):
        shutil.copytree(ROOT / APP / name, app / name, ignore=shutil.ignore_patterns("__pycache__", "node_modules"))
    shutil.copyfile(ROOT / APP / "serve.py", app / "serve.py")
    lanes = root / LANES
    lanes.mkdir(parents=True)
    for name in ("portal", "research", "execution"):
        (lanes / name).symlink_to(ROOT / LANES / name, target_is_directory=True)
    (root / MAP / "V1.2中控联调").symlink_to(ROOT / MAP / "V1.2中控联调", target_is_directory=True)
    (root / NATIVE).parent.mkdir()
    (root / NATIVE).symlink_to(ROOT / NATIVE, target_is_directory=True)
    (root / SYNTHETIC_OPPORTUNITIES).parent.mkdir()
    (root / SYNTHETIC_OPPORTUNITIES).symlink_to(ROOT / SYNTHETIC_OPPORTUNITIES, target_is_directory=True)
    (root / FIXTURE).mkdir(parents=True)
    legacy = LANES / "assets/wave1"
    (root / legacy).symlink_to(ROOT / legacy, target_is_directory=True)
    for name in ("RESULT.json", "fixture_catalog.json"):
        shutil.copyfile(SOURCE / name, root / FIXTURE / name)
    if not canonical:
        subprocess.run(["/usr/bin/patch", "-p1", "-i", str(HERE / "portal.patch")],
                       cwd=app, env=ENV, capture_output=True, check=True, timeout=20)
    assert (app / "domains/historical_performance/physical_terminal_preview.py").read_bytes() == (
        HERE / "physical_terminal_preview.py").read_bytes()
    return app, root / FIXTURE / "RESULT.json"


def rebuild_03_04(private, frozen):
    sys.path.insert(0, str(SOURCE))
    try:
        import verify as original
    finally:
        sys.path.remove(str(SOURCE))
    assert all(original.source(ROOT / path) == sha for path, sha in original.PINS.items())
    _, wave7 = original.regression(private)
    # The original receipt validator permits its own private descendants only.
    # Use byte-identical fixture sources in their own private workspace, with their path guard intact.
    copy = private / "rebuild" / FIXTURE
    copy.mkdir(parents=True)
    for item in ("verify.py", "receipt_candidate.py", "fixture_payloads.json", "fixture_catalog.json"):
        shutil.copyfile(SOURCE / item, copy / item)
        assert digest(copy / item) == digest(SOURCE / item)
    proof_dir = copy / "private-rebuild"
    proof_dir.mkdir()
    script = """
from pathlib import Path
import json
import sys
copy, target, engine, performance = map(Path, sys.argv[1:])
sys.path.insert(0, str(copy))
from verify import candidate_checks, load
print(json.dumps(candidate_checks(target, load("isolated_portal_native_03", engine),
                                  load("isolated_portal_native_04", performance)), ensure_ascii=False))
"""
    actual = command([sys.executable, "-B", "-c", script, str(copy), str(proof_dir),
                      str(wave7 / "physical_expiry.py"), str(ROOT / LANES / "portal/performance.py")], copy)
    assert actual == frozen["candidate"]
    return actual


@contextmanager
def portal(app, state, enabled=True):
    argv = [sys.executable, "-B", "-u", str(app / "serve.py"), "--port", "0", "--state-dir", str(state)]
    if enabled:
        argv.append("--asset-research-preview")
    child = subprocess.Popen(argv, cwd=app, env=ENV, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        assert select.select([child.stdout], [], [], 20)[0], "isolated Portal startup timeout"
        line = child.stdout.readline()
        match = re.fullmatch(r"Investment OS: (http://127\.0\.0\.1:[0-9]+)/apps/web/\n", line)
        assert match is not None, (line, child.poll(), child.stderr.read() if child.poll() is not None else None)
        yield match.group(1)
    finally:
        child.terminate()
        try:
            child.communicate(timeout=6)
        except subprocess.TimeoutExpired:
            child.kill()
            child.communicate(timeout=6)


def get(base, path, code, **query):
    url = base + path + ("?" + urlencode(query) if query else "")
    try:
        response = OPENER.open(url, timeout=8)
    except HTTPError as error:
        response = error
    with response:
        assert response.code == code, (url, code, response.code)
        body = response.read()
        return json.loads(body) if response.headers.get_content_type() == "application/json" else body.decode()


class ElementText(HTMLParser):
    def __init__(self, html):
        super().__init__(convert_charrefs=True)
        self.nodes = {}
        self.stack = []
        self.feed(html)

    def handle_starttag(self, tag, attributes):
        if tag in {"area", "base", "br", "col", "embed", "hr", "img", "input", "link", "meta",
                   "param", "source", "track", "wbr"}:
            return
        attributes = dict(attributes)
        node_id = attributes.get("id")
        if tag == "section" and "aria-labelledby" in attributes:
            node_id = "aria-labelledby:" + attributes["aria-labelledby"]
        if node_id:
            self.nodes.setdefault(node_id, [])
        self.stack.append((tag, node_id))

    def handle_endtag(self, tag):
        if self.stack and self.stack[-1][0] == tag:
            self.stack.pop()

    def handle_data(self, data):
        for _, node_id in self.stack:
            if node_id and data.strip():
                self.nodes[node_id].append(data.strip())


def read_terminal(base, case, expected, actual, at):
    branch, sequence, nav, label = expected
    record = get(base, API, 200, case=case, decision_at=at)
    content = record["data"]
    event = actual[branch + "_03_event"]
    report = actual[branch + "_04_report"]
    assert record["status"] == "available" and content["report"] == report
    assert content["evidence"]["source_ledger_id"] == report["source_ledger_id"] == event["ledger_id"]
    assert content["evidence"]["event_upper_seq"] == report["event_upper_seq"] == event["seq"] == sequence
    assert content["physical_terminal"]["shares"] == event["state"]["shares"]
    assert content["physical_terminal"]["broker_activity"] is content["physical_terminal"]["formal_admission"] is False
    html = get(base, PAGE, 200, case=case, decision_at=at)
    dom = ElementText(html).nodes
    status = " ".join(dom["physical-terminal"])
    stats = " ".join(dom["aria-labelledby:history-report-title"])
    assert label in status and content["physical_terminal"]["cash_delta"] in status
    assert nav + " USD" in stats and report["report_id"] in stats and event["ledger_id"] in stats
    assert f"截面 {sequence}" in stats and stats.count("缺可比序列") == 2
    return {"same_03_ledger": event["ledger_id"], "04_report_id": report["report_id"], "event_upper_seq": sequence,
            "closing_nav_usd": nav, "visible_at": at, "api_sha256": sha256(canonical(record)).hexdigest(),
            "html_sha256": sha256(html.encode()).hexdigest(), "physical_dom": status}


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()


def isolated_http(app, state, receipt_path, actual):
    cli = [sys.executable, "-B", "-m", MOD, "--state-dir", str(state)]
    records = {}
    with portal(app, state) as url:
        for case in CASE:
            assert get(url, API, 404, case=case)["error"] == "ASSET_RESEARCH_PREVIEW_UNKNOWN"
        for case in CASE:
            records[case] = command([*cli, "publish-preview", "--case", case], app)
            assert command([*cli, "publish-preview", "--case", case], app) == records[case]
        for case, record in records.items():
            branch = CASE[case][0]
            completed = datetime.fromisoformat(actual[branch + "_04_report"]["first_input_complete_at"])
            registered = datetime.fromisoformat(record["available_at"])
            assert completed < registered
            for at in ((completed - timedelta(microseconds=1)).isoformat(),
                       (registered - timedelta(microseconds=1)).isoformat()):
                assert get(url, API, 200, case=case, decision_at=at)["status"] == "not_yet_available"
                html = get(url, PAGE, 200, case=case, decision_at=at)
                assert "该时点尚无可用预览" in html and "physical-terminal" not in ElementText(html).nodes
                assert CASE[case][2] not in html
            assert get(url, API, 200, case=case, decision_at=record["available_at"])["data"] == record["data"]
        assert get(url, API, 404, case="spy-physical")["error"] == "ASSET_RESEARCH_PREVIEW_UNKNOWN"
        assert get(url, API, 404, case="spy-physical-fixture-unapproved")["error"] == "ASSET_RESEARCH_PREVIEW_UNKNOWN"
    original = receipt_path.read_bytes()
    with portal(app, state) as url:
        reopened = {case: read_terminal(url, case, expected, actual, records[case]["available_at"])
                    for case, expected in CASE.items()}
        receipt_path.write_bytes(original + b"\n")
        try:
            assert get(url, API, 409, case=EXERCISE)["error"] == "PHYSICAL_TERMINAL_FIXTURE_HASH_MISMATCH"
        finally:
            receipt_path.write_bytes(original)
        path = state / "asset_research_preview.sqlite3"
        with sqlite3.connect(path) as db:
            table = "portal_records"
            old = db.execute(f"SELECT body,digest FROM {table} WHERE id=?", (EXERCISE,)).fetchone()
            tampered = json.loads(old[0])
            tampered["data"]["report"]["account_id"] = records[NONEXERCISE]["data"]["report"]["account_id"]
            raw = json.dumps(tampered, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
            db.execute(f"UPDATE {table} SET body=?,digest=? WHERE id=?",
                       (raw.decode(), sha256(raw).hexdigest(), EXERCISE))
        try:
            assert get(url, API, 409, case=EXERCISE)["error"] == "ASSET_RESEARCH_PREVIEW_CONTENT_CONFLICT"
        finally:
            with sqlite3.connect(path) as db:
                db.execute(f"UPDATE {table} SET body=?,digest=? WHERE id=?", (*old, EXERCISE))
        assert read_terminal(url, EXERCISE, CASE[EXERCISE], actual, records[EXERCISE]["available_at"]) == reopened[EXERCISE]
    with portal(app, state, enabled=False) as url:
        for route in (API, PAGE):
            assert get(url, route, 404, case=EXERCISE)["error"] == "ASSET_RESEARCH_PREVIEW_DISABLED"
    return reopened


def check_before_receipt(app, state):
    probe = """
from pathlib import Path
import sys
from domains.historical_performance.asset_research import AssetResearchPreview
from datetime import datetime
target = Path(sys.argv[1])
store = AssetResearchPreview(target, clock=lambda: datetime.fromisoformat("2024-12-23T15:02:59.999999Z"))
try:
    store.publish_preview("spy-physical-fixture-nonexercise")
except ValueError as error:
    assert str(error) == "ASSET_RESEARCH_INPUTS_NOT_AVAILABLE"
    print('{"published":false,"reason":"ASSET_RESEARCH_INPUTS_NOT_AVAILABLE"}')
else:
    raise AssertionError("accepted before actual 04 input")
"""
    return command([sys.executable, "-B", "-c", probe, str(state / "early-preview.sqlite3")], app)


if __name__ == "__main__":
    assert __debug__
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--canonical", action="store_true", help="Use a private copy of the merged Portal source.")
    args = parser.parse_args()
    untouched = [SOURCE / "RESULT.json", SOURCE / "fixture_catalog.json", SOURCE / "receipt_candidate.py",
                 ROOT / LANES / "execution/wave7/physical_expiry.py", ROOT / LANES / "portal/performance.py",
                 ROOT / APP / "domains/historical_performance/asset_research.py",
                 ROOT / APP / "domains/historical_performance/asset_research_routes.py",
                 ROOT / APP / "domains/user_config/etf_research_packets.json",
                 ROOT / APP / "domains/user_config/option_research_packets.json", ROOT / APP / "local/policies.sqlite3"]
    before = {str(path): digest(path) for path in untouched}
    if args.canonical:
        module = ROOT / APP / "domains/historical_performance/physical_terminal_preview.py"
        before[str(module)] = digest(module)
        untouched.append(module)
    frozen = json.loads((SOURCE / "RESULT.json").read_bytes())
    with TemporaryDirectory(prefix="private-", dir=HERE) as name:
        private = Path(name)
        actual = rebuild_03_04(private, frozen)
        app, receipt = mirror(private, canonical=args.canonical)
        state = private / "private-portal"
        state.mkdir()
        early = check_before_receipt(app, state)
        reports = isolated_http(app, state, receipt, actual)
        cli = [sys.executable, "-B", "-m", MOD, "--state-dir", str(state)]
        pending = command([*cli, "publish-preview", "--case", "spy-physical"], app, expected=2)
        assert pending["reason"] == "PHYSICAL_EXPIRY_UNRESOLVED", pending
        with sqlite3.connect((state / "policies.sqlite3").as_uri() + "?mode=ro&immutable=1", uri=True) as db:
            policy_counts = dict(db.execute("SELECT kind, count(*) FROM portal_records GROUP BY kind"))
            assert policy_counts == {"namespace": 1}
            assert db.execute("SELECT name FROM sqlite_master WHERE name='replay_admissions'").fetchone() is None
        with sqlite3.connect((state / "asset_research_preview.sqlite3").as_uri() + "?mode=ro&immutable=1", uri=True) as db:
            assert {row[0] for row in db.execute("SELECT id FROM portal_records")} == set(CASE)
    assert before == {str(path): digest(path) for path in untouched}
    print(json.dumps({"status": "PASS_ISOLATED_PHYSICAL_03_04_PORTAL_HTTP_DOM_REOPEN",
                      "portal_source": "canonical" if args.canonical else "candidate_patch",
                      "actual_original_private_checks": len(actual["checks"]), "actual_cases": reports,
                      "original_pending": pending, "early_04_publication": early,
                      "http_reopen": True, "before_registration_hidden": True, "default_routes_disabled": True,
                      "stale_fixture_and_wrong_account_refused": True, "private_portal_row_counts": policy_counts,
                      "formal_admissions_created": 0, "broker_orders_or_sends": 0, "external_calls": 0,
                      "source_sha256": before, "candidate_patch_sha256": digest(HERE / "portal.patch"),
                      "observed_at": datetime.now(timezone.utc).isoformat()}, indent=2, ensure_ascii=False))
