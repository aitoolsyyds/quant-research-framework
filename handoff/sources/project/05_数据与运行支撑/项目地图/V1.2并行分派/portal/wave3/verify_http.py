"""Verify rendered historical views and feedback cutoffs against the three original receipts."""
import argparse
from contextlib import contextmanager
from datetime import timedelta
from html.parser import HTMLParser
import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlencode, urlsplit
from urllib.request import urlopen

from research_history import BASE_WEB, MAP, WAVE, instant, file_sha256
from research_page import BASE, PAGE
from serve import API


ORACLES = {
    "mom12m": ("769.62", "-23.03800000", "2.91", "1000.00", "v12-research-mom12m-001"),
    "assetgrowth": ("939.39", "-6.06100000", "3.73", "1000.00", "v12-research-assetgrowth-001"),
    "combined": ("1709.01", "-14.54950000", "6.64", "2000.00", "v12-research-mom12m-assetgrowth-combined"),
}


class Page(HTMLParser):
    def __init__(self, html):
        super().__init__()
        self.elements = []
        self.text = []
        self.feed(html)

    def handle_starttag(self, tag, attrs):
        self.elements.append((tag, dict(attrs)))

    def handle_data(self, data):
        self.text.append(data)

    def attributes(self, tag, name):
        return [attrs[name] for candidate, attrs in self.elements if candidate == tag and name in attrs]


def http(base, route, expected=200):
    try:
        response = urlopen(base + route, timeout=7)
    except HTTPError as error:
        response = error
    with response:
        assert response.status == expected, (route, expected, response.status)
        assert response.headers["Cache-Control"] == "no-store"
        kind = response.headers.get_content_type()
        body = response.read()
        return json.loads(body) if kind == "application/json" else body.decode()


@contextmanager
def server(commands, out):
    args = [sys.executable, "-B", str(WAVE / "serve.py"), "--port", "0"]
    with TemporaryDirectory(dir=out) as scratch:
        with (Path(scratch) / "service.log").open("w+") as log:
            with subprocess.Popen(args, stdout=subprocess.PIPE, stderr=log, text=True) as service:
                try:
                    url = service.stdout.readline().strip()
                    assert url.startswith("http://127.0.0.1:") and url.endswith(PAGE), url
                    yield url.removesuffix(PAGE)
                finally:
                    service.terminate()
                    code = service.wait(timeout=5)
                    log.seek(0)
                    commands.append({"command": args, "exit_code": code,
                                     "intentional_shutdown": code == -15, "server_log": log.read()})
    assert code == -15


def inspect_navigation(base, commands):
    home = http(base, "/")
    assert '<script src="app.js">' in home
    app = http(base, BASE + "app.js")
    styling = http(base, BASE + "styles.css")
    extra_styles = http(base, BASE + "research-history.css")
    assert ".history-sidebar" in extra_styles and ".sidebar" in styling
    assert "async function loadSimulation(root)" in app and "/api/simulation/latest" in app
    assert f'href="{PAGE}">打开历史研究绩效' in app
    parse = subprocess.run(["node", "--check", "-"], input=app, capture_output=True, text=True)
    commands.append({"command": ["node", "--check", "-"], "exit_code": parse.returncode,
                     "stderr": parse.stderr, "input": "HTTP /apps/web/app.js"})
    assert parse.returncode == 0, parse.stderr
    legacy = http(base, "/api/simulation/latest")
    assert legacy["scope"] == "synthetic_only" and legacy["nav"] == "999.00"
    listing = http(base, API)
    assert {item["key"] for item in listing["strategies"]} == set(ORACLES)
    default_route = Page(http(base, PAGE))
    assert "历史研究绩效" in default_route.text and "1709.01 USD" in default_route.text
    for link in default_route.attributes("a", "href"):
        url = urlsplit(link)
        if url.path == PAGE and "strategy" in parse_qs(url.query):
            found = Page(http(base, link))
            strategy = parse_qs(url.query)["strategy"][0]
            assert ORACLES[strategy][0] + " USD" in found.text
    assert http(base, API + "/combined?decision_at=now", 400)["error"] == "INVALID_DECISION_AT"
    assert http(base, API + "/combined?decision_at=a&decision_at=b", 400)["error"] == "INVALID_QUERY"
    assert http(base, API + "/unknown", 404)["error"] == "HISTORICAL_STRATEGY_NOT_FOUND"
    assert http(base, "/apps/web/history.sqlite3", 404)["error"] == "ROUTE_NOT_FOUND"
    return {"legacy_nav": legacy["nav"], "all_three_links_followed": True, "javascript_parse_exit_code": parse.returncode}


def inspect_strategy(base, key, expected_receipt, *, additional_form_actions=()):
    history = expected_receipt["history"]
    expected = history["performance"]
    source_feedback = expected_receipt["feedback"]["feedback"]
    ready_at = source_feedback["available_at"]
    just_before = (instant(ready_at) - timedelta(microseconds=1)).isoformat().replace("+00:00", "Z")
    old_valuation = expected["valuation_as_of"]
    reads = {}
    for phase, cutoff in (("valuation_time", old_valuation), ("just_before", just_before), ("at_release", ready_at)):
        rel = API + "/" + key + "?" + urlencode({"decision_at": cutoff})
        ui = PAGE + "?" + urlencode({"strategy": key, "decision_at": cutoff})
        view = http(base, rel)
        html = http(base, ui)
        page = Page(html)
        assert page.attributes("form", "action") == [PAGE, *additional_form_actions]
        tab_links = [parse_qs(urlsplit(href).query) for href in page.attributes("a", "href")
                     if urlsplit(href).path == PAGE]
        assert {query["strategy"][0] for query in tab_links} == set(ORACLES)
        assert all(query["decision_at"] == [view["decision_at"]] for query in tab_links)
        assert "运行绑定配置" in page.text and "反馈可用性" in page.text
        assert "所有数值为合成演示数据" not in html
        if phase == "at_release":
            net = view["report"]
            assert (net["closing_nav"], net["net_return_pct"], net["fees"], view["config"]["budget"],
                    view["config"]["account_id"]) == ORACLES[key]
            assert net["report_id"] == expected["report_id"] and net["source_ledger_id"] == expected["source_ledger_id"]
            assert [row["nav"] for row in net["valuations"]] == [row["nav"] for row in expected["valuations"]]
            assert net["benchmarks"][0]["status"] == "missing"
            assert net["benchmarks"][1]["cumulative_net_return_pct"] == "5.10328191"
            assert view["config"] == history["config"]
            assert {version["status"] for version in view["config_history"]["versions"]} == {"draft", "effective"}
            assert view["feedback"] == expected_receipt["feedback"]
            assert expected["closing_nav"] + " USD" in page.text
            assert ready_at in page.attributes("time", "datetime") and old_valuation in page.attributes("time", "datetime")
            assert "缺可比序列" in page.text and "项目配置版本" in page.text
            assert source_feedback["feedback_id"] in page.text
            if key == "combined":
                assert {(row["strategy"], row["closing_nav"], row["net_return_pct"]) for row in view["strategy_split"]} == {
                    ("Mom12m", "769.62", "-23.03800000"), ("AssetGrowth", "939.39", "-6.06100000")}
                assert "合并账本内的策略拆分" in page.text and "769.62" in page.text and "939.39" in page.text
            else:
                assert view["strategy_split"] == [] and "合并账本内的策略拆分" not in page.text
        else:
            assert view["feedback"] == {"status": "not_yet_available"} and view["report"] is None
            assert not view["strategy_split"] and "该判断时点尚无可用反馈。" in page.text
            assert source_feedback["feedback_id"] not in html and expected["closing_nav"] + " USD" not in html
            assert ready_at not in page.attributes("time", "datetime")
            if phase == "valuation_time":
                assert view["config"] is None and view["config_history"]["versions"] == []
        reads[phase] = {"api": view, "page": html}
    return reads


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", default=WAVE / "validation", type=Path)
    args = parser.parse_args()
    out = args.out.resolve()
    out.mkdir(exist_ok=True)
    entries = json.loads((WAVE / "sources.json").read_bytes())
    history_root = MAP / "V1.2中控联调"
    raw_receipts = {row["key"]: json.loads((history_root / row["directory"] / "portal_receipt.json").read_bytes())
                    for row in entries}
    base_files = [BASE_WEB / "apps/web" / name for name in ("index.html", "app.js", "styles.css")]
    source_dbs = [history_root / row["directory"] / "history.sqlite3" for row in entries]
    source_receipts = [path.with_name("portal_receipt.json") for path in source_dbs]
    shared = [BASE_WEB / "serve.py", WAVE.parent / "history.py", WAVE.parent / "performance.py",
              MAP / "V1.2_P2固定样例联验/portal_demo_history.sqlite3"]
    original = {str(path): file_sha256(path) for path in [*base_files, *source_dbs, *source_receipts, *shared]}
    commands = []
    with server(commands, out) as base:
        navigation = inspect_navigation(base, commands)
        first = {key: inspect_strategy(base, key, receipt) for key, receipt in raw_receipts.items()}
    with server(commands, out) as base:
        second = {key: inspect_strategy(base, key, receipt) for key, receipt in raw_receipts.items()}
    assert first == second
    assert all(file_sha256(path) == digest for path, digest in original.items())
    compact = {}
    for key, checks in first.items():
        compact[key] = {}
        for stage, data in checks.items():
            compact[key][stage] = data["api"]
            (out / f"{key}_{stage}.html").write_text(data["page"])
    result = {
        "status": "PASS", "scope": "live loopback HTTP; original sealed historical research stores",
        "navigation": navigation, "exact_feedback_cutoff_all_three": True, "readback_equal_after_restart": True,
        "untouched_input_sha256": original, "commands": commands, "readbacks": compact,
    }
    (out / "verification.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    print(f"PASS: {len(compact)} research runs × 3 times; same HTML/API after two local server processes.")
    for row in entries:
        status = compact[row["key"]]["at_release"]
        print(row["key"], status["report"]["closing_nav"], status["feedback"]["feedback"]["available_at"])


if __name__ == "__main__":
    main()
