"""Verify canonical managed strategy form through one native Chrome window."""
import hashlib
import json
from datetime import datetime, timedelta
from pathlib import Path
import subprocess
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlencode, urlsplit
from urllib.request import urlopen


ROOT = Path(__file__).resolve().parent
SESSION = "v12-wave32-managed-strategy"
window, = json.loads((ROOT / "new_window.json").read_bytes())
BASE = {"pid": window["pid"], "window_id": window["window_id"], "session": SESSION}
ORIGIN = (ROOT / "server.log").read_text().splitlines()[0].split("Investment OS: ", 1)[1].removesuffix("/apps/web/")
assert urlsplit(ORIGIN).hostname == "127.0.0.1"
FIXTURE = json.loads((ROOT.parent / "http_READBACK.json").read_bytes())
REAL = FIXTURE["real_partial"]["query"]
HIST = FIXTURE["history"]["query"]
REAL_BEFORE = (datetime.fromisoformat(REAL["reported_at"]) - timedelta(microseconds=1)).isoformat().replace("+00:00", "Z")
VISIBLE = "待查|周汇总|纽约交易日期|查询报表|报表可见时点|受管运行 ID|受管策略 ID|地址和搜索栏"
OLD = "周汇总 · 2021-06-07 · 已补齐"
TAIL = "2026-12-08、2026-12-09、2026-12-10、2026-12-11"


def tool(name, method, args):
    process = subprocess.run(["cua-driver", "call", method], input=json.dumps(args, ensure_ascii=False),
                             capture_output=True, text=True, timeout=24)
    (ROOT / f"{name}.json").write_text(process.stdout)
    assert process.returncode == 0, (name, process.stdout, process.stderr)
    return json.loads(process.stdout)


def handle(name, steps, query=VISIBLE):
    result = tool(name, "run_steps", {**BASE, "steps": steps, "observe": {
        "include_screenshot": False, "query": query, "since": None, "timeout_ms": 3800}})
    assert result["ok"], (name, result["steps"])
    return result["observation"]["state"]["tree_markdown"]


def go(url):
    return [{"press_key": {"key": "l", "modifiers": ["cmd"], "delivery_mode": "foreground"}},
            {"type_text": {"text": url, "delivery_mode": "foreground"}},
            {"press_key": {"key": "return", "delivery_mode": "foreground"}}]


def screenshot(name, *tokens):
    file = ROOT / f"{name}.png"
    query = VISIBLE + "|" + "|".join(tokens)
    value = tool(name, "get_window_state", {**BASE, "query": query, "timeout_ms": 4400,
                                          "screenshot_out_file": str(file)})
    assert all(t in value["tree_markdown"] for t in tokens), (name, value.get("tree_markdown"))
    assert file.is_file()
    return value


def input_value(name, value):
    return {"set_value": {"role": "textfield", "name": name, "value": value}}


def baseline_marker():
    return len((ROOT / "server.log").read_text().splitlines())


def check_request(start, expected, status):
    for line in (ROOT / "server.log").read_text().splitlines()[start:]:
        if '"GET /api/research-close?' not in line:
            continue
        request, got = line.split('"GET ', 1)[1].split(' HTTP/1.1" ', 1)
        parsed = {k: vals[0] for k, vals in parse_qs(urlsplit(request).query).items()}
        if parsed == expected and int(got.split()[0]) == status:
            return {"query": parsed, "status": status, "log": line, "sha256": hashlib.sha256(line.encode()).hexdigest()}
    raise AssertionError((expected, status, (ROOT / "server.log").read_text().splitlines()[start:]))


def submit(name, expected_ui, *, strategy=None, run=None, clock=None, other=None):
    steps = []
    if strategy is not None:
        steps.append(input_value("受管策略 ID（可选）", strategy))
    if run is not None:
        # Use ordinary keystrokes for a maximum-length field. AX set_value performs a
        # trailing space/backspace to commit, which clips the last digit at maxlength.
        steps.extend([
            {"press_key": {"role": "textfield", "name": "受管运行 ID（可选）", "key": "a",
                           "modifiers": ["cmd"], "delivery_mode": "foreground"}},
            {"type_text": {"text": run, "delivery_mode": "foreground"}},
        ])
    if clock is not None:
        steps.append(input_value("报表可见时点（ISO 8601，含时区）", clock))
    steps.append({"click": {"role": "button", "name": "查询报表"},
                  "expect": {"text": expected_ui, "timeout_ms": 7000}})
    handle(name, steps, VISIBLE + "|" + expected_ui)
    if other:
        screenshot(name + "_result", expected_ui, *other)


def api_exact(query, filename, expected_status=200):
    target = ORIGIN + "/api/research-close?" + urlencode(query)
    try:
        with urlopen(target, timeout=8) as response:
            raw, status = response.read(), response.status
    except HTTPError as err:
        raw, status = err.read(), err.code
    (ROOT / filename).write_bytes(raw)
    assert status == expected_status
    return json.loads(raw)


def main():
    window_map = json.loads((ROOT.parent / "profile_local_binding.json").read_bytes())
    assert window_map["matches"]["Profile 12"]["local_state_user_name"] == "contact.invalid"
    version = handle("profile_version_readback", go("chrome://version/"),
                     "个人资料路径|Google/Chrome/Profile 12|地址和搜索栏")
    assert "Google/Chrome/Profile 12" in version
    handle("open_portal_home", [*go(ORIGIN + "/apps/web/"),
                                {"expect": {"text": "绩效复盘 S07", "timeout_ms": 6500}}])
    normal = handle("open_historical_performance", [
        {"click": {"role": "link", "name": "绩效复盘 S07"}},
        {"click": {"role": "link", "name": "打开历史研究绩效"},
         "expect": {"text": "受管策略 ID（可选）", "timeout_ms": 6500}},
        {"click": {"role": "link", "name": "Mom12m"},
         "expect": {"text": "受管策略 ID（可选）", "timeout_ms": 6500}}])
    assert "strategy=mom12m" in normal
    seeded = ORIGIN + "/apps/web/research-history?strategy=mom12m#close-reports?" + urlencode(
        {"period": "week", "date": REAL["date"], "reported_at": REAL["reported_at"]})
    handle("prefill_real_date_only", go(seeded))
    ready_message = "周汇总 · 2026-12-07 · 待查"
    start = baseline_marker()
    submit("submit_real_partial", ready_message, strategy="  " + REAL["strategy"] + "  ",
           run=REAL["managed_run"], clock=REAL["reported_at"],
           other=("尚有交易日的受管日终未发布", TAIL, "2026-12-04"))
    evidence = {"real_partial": check_request(start, REAL, 200)}
    start = baseline_marker()
    submit("submit_real_before", ready_message, clock=REAL_BEFORE, other=("2026-12-07、" + TAIL,))
    evidence["real_before"] = check_request(start, {**REAL, "reported_at": REAL_BEFORE}, 200)
    mismatch = "所选策略与受管运行不符"
    start = baseline_marker()
    submit("submit_wrong_strategy", mismatch, strategy="mom12m", clock=REAL["reported_at"])
    evidence["wrong_strategy"] = check_request(start, {**REAL, "strategy": "mom12m"}, 404)
    start = baseline_marker()
    submit("restore_correct_strategy", ready_message, strategy=REAL["strategy"], other=(TAIL,))
    evidence["restored_strategy"] = check_request(start, REAL, 200)

    historic = ORIGIN + "/apps/web/research-history?strategy=combined#close-reports?" + urlencode(
        {"period": "week", "date": HIST["date"], "reported_at": HIST["reported_at"]})
    handle("open_old_history", [*go(historic), {"expect": {"text": OLD, "timeout_ms": 6500}}])
    start = baseline_marker()
    submit("submit_legacy_without_managed_run", OLD, strategy="unrelated-ignored-with-no-run", other=("2045.57 USD",))
    evidence["legacy_without_managed_run"] = check_request(start, HIST, 200)
    exact = api_exact(REAL, "http_real_partial.json")
    assert exact["missing_sessions"] == TAIL.split("、") and exact["metrics"] is None
    assert exact["managed_week"]["sessions"][0]["status"] == "daily_report_visible"
    earliest = api_exact({**REAL, "reported_at": REAL_BEFORE}, "http_real_before.json")
    assert earliest["missing_sessions"] == ["2026-12-07", *TAIL.split("、")] and earliest["metrics"] is None
    older = api_exact(HIST, "http_legacy_week.json")
    assert older["metrics"]["closing_nav"] == "2045.57"
    (ROOT / "browser_request_matches.json").write_text(json.dumps(evidence, ensure_ascii=False, indent=2) + "\n")
    print("PASS: five native form submissions, three independent API receipts")


if __name__ == "__main__":
    main()
