"""Exercise both same-run links in the exact authorized native Chrome profile."""
import json
from datetime import datetime
from pathlib import Path
import subprocess
import time
from urllib.parse import parse_qs, urlsplit

ROOT = Path(__file__).resolve().parent
SESSION = f"v12-managed-close-current-{int(time.time())}"
PROFILE = "Profile 12"
CHROME = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
LOG = ROOT / "native_browser_server.log"


def tool(method, args):
    proc = subprocess.run(["cua-driver", "call", method], input=json.dumps({**args, "session": SESSION}),
                          capture_output=True, timeout=25, text=True, check=True)
    return json.loads(proc.stdout)


def windows():
    return {row["window_id"]: row for row in tool("list_windows", {"app": "com.google.Chrome"})["windows"]
            if row["layer"] == 0}


def go(url):
    return [{"press_key": {"key": "l", "modifiers": ["cmd"], "delivery_mode": "foreground"}},
            {"type_text": {"text": url, "delivery_mode": "foreground"}},
            {"press_key": {"key": "return", "delivery_mode": "foreground"}}]


def key(name):
    return {"press_key": {"key": name, "modifiers": ["cmd"], "delivery_mode": "foreground"}}


def main():
    local_state = Path.home() / "Library/Application Support/Google/Chrome/Local State"
    profile = json.loads(local_state.read_bytes())["profile"]["info_cache"][PROFILE]
    assert profile["user_name"] == "contact.invalid"
    origin = LOG.read_text().splitlines()[0].split("Investment OS: ", 1)[1].removesuffix("/apps/web/")
    assert urlsplit(origin).hostname == "127.0.0.1"
    before = windows()
    subprocess.Popen([CHROME, "--profile-directory=" + PROFILE, "--new-window", "about:blank"],
                     stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
    for _ in range(40):
        after = windows()
        delta = after.keys() - before.keys()
        if len(delta) == 1:
            break
        time.sleep(.2)
    window, = delta
    target = {"pid": after[window]["pid"], "window_id": window}

    def verify(name, steps, expected, *also):
        query = "|".join((expected, *also))
        result = tool("run_steps", {**target, "steps": steps + [{"expect": {"text": expected, "timeout_ms": 8500}}],
                      "observe": {"include_screenshot": False, "query": query, "since": None, "timeout_ms": 4500}})
        (ROOT / f"native_browser_{name}.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
        assert result["ok"], (name, result["steps"])
        tree = result["observation"]["state"].get("tree_markdown", "")
        if not all(value in tree for value in (expected, *also)):
            snapshot = tool("get_window_state", {**target, "query": query, "include_screenshot": False, "timeout_ms": 4500})
            (ROOT / f"native_browser_{name}_recheck.json").write_text(json.dumps(snapshot, ensure_ascii=False, indent=2) + "\n")
            tree = snapshot["tree_markdown"]
        assert all(value in tree for value in (expected, *also)), (name, tree)

    verified_profile = False
    try:
        verify("profile", go("chrome://version/"), "Google/Chrome/Profile 12", "个人资料路径")
        verified_profile = True
        page = origin + "/apps/web/research-history?strategy=mom12m"
        session = "最近已收盘交易日 2026-12-07（纽约）"
        verify("current", go(page), session, "查看日终", "查看周汇总", "已就绪")
        ready = "日终 · 2026-12-07 · 已就绪"
        verify("day", [{"click": {"role": "link", "name": "查看日终"}}], ready, "期末净值")
        verify("day_reopen", [key("r")], ready, "期末净值")
        verify("current_again", go(page), session, "查看周汇总")
        verify("week", [{"click": {"role": "link", "name": "查看周汇总"}}], "周汇总 · 2026-12-07 · 待查",
               "2026-12-08、2026-12-09、2026-12-10、2026-12-11")
        queries = []
        for line in LOG.read_text().splitlines():
            if '"GET /api/research-close?' in line:
                request, status = line.split('"GET ', 1)[1].split(' HTTP/1.1" ', 1)
                assert status.split()[0] == "200"
                queries.append({k: v[0] for k, v in parse_qs(urlsplit(request).query).items()})
        assert [row["period"] for row in queries[-3:]] == ["day", "day", "week"]
        assert len({(row["managed_run"], row["strategy"]) for row in queries[-3:]}) == 1
        report = {"status": "PASS", "at": datetime.now().astimezone().isoformat(), "profile": PROFILE,
                  "email": profile["user_name"], "same_run_requests": queries[-3:], "native_profile_path_verified": True,
                  "reload_ready_day": True, "pending_week_with_missing_days": True, "private_book": True}
        (ROOT / "NATIVE_BROWSER_READBACK.json").write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        print("PASS", ROOT / "NATIVE_BROWSER_READBACK.json")
    finally:
        if verified_profile:
            tool("run_steps", {**target, "steps": [key("w")], "observe": {"include_screenshot": False, "timeout_ms": 2500}})
            assert window not in windows()
        tool("end_session", {})


if __name__ == "__main__":
    main()
