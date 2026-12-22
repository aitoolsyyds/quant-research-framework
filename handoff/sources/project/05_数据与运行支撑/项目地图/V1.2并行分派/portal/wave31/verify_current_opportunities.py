"""Replay the accepted native 01 cards and verify the existing opportunity routes."""
import argparse
from contextlib import closing, contextmanager
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from html.parser import HTMLParser
import json
from pathlib import Path
from shutil import copyfile
import sqlite3
import subprocess
import sys
import time
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import ProxyHandler, build_opener


WAVE = Path(__file__).resolve().parent
PROJECT = WAVE.parents[4]
AREA = Path("05_数据与运行支撑/Investment_OS_2.0")
CANONICAL = PROJECT / AREA
PORTAL = WAVE / "mirror" / AREA
V12 = WAVE.parents[1]
NATIVE = V12 / "research/real_handoff.py"
SOURCE = V12 / "research/wave32/moderator_canonical"
SNAPSHOTS = V12 / "selection/wave26"
OLD = V12 / "research/wave22/moderator_canonical/state/opportunities.sqlite3"
FIVE = SOURCE / "quote_state"
API = "/api/opportunities"
PAGE = "/apps/web/opportunities"
INTAKE = "domains.opportunities.current_intake"


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def document(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def read(path):
    return json.loads(path.read_bytes())


def earlier(value):
    return (datetime.fromisoformat(value) - timedelta(microseconds=1)).isoformat(
        timespec="microseconds").replace("+00:00", "Z")


def rows(path):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        return {row[0]: row for row in db.execute("SELECT * FROM opportunity_version ORDER BY card_id")}


class Links(HTMLParser):
    def __init__(self, page):
        super().__init__()
        self.hrefs = []
        self.feed(page)

    def handle_starttag(self, tag, attrs):
        if tag == "a":
            self.hrefs.append(dict(attrs).get("href"))


def verify(out):
    out.mkdir(mode=0o700)
    state = out / "state"
    state.mkdir()
    db = state / "opportunities.sqlite3"
    copyfile(OLD, db)
    original_rows = rows(db)
    assert sum(row[2] == "macys-short_term" for row in original_rows.values()) == 4
    assert sum(row[1] == "synthetic" for row in original_rows.values()) == 3
    original_cutoff = max(row[4] for row in original_rows.values())
    reviewed = read(SOURCE / "verification.json")
    cutoff = reviewed["evidence_cutoff_at"]
    protected = [NATIVE, NATIVE.with_name("current_common_stock_policy.json"), NATIVE.with_name("current_common_stock.py"),
                 SOURCE / "verification.json", OLD, FIVE / "quote_batches.sqlite3",
                 CANONICAL / "domains/opportunities/store.py", CANONICAL / "domains/opportunities/page.py"]
    commands, http, processes = [], [], []

    def command(name, args, *, cwd, expected=0):
        argv = [sys.executable, "-B", *map(str, args)]
        started = datetime.now(timezone.utc)
        job = subprocess.run(argv, cwd=cwd, capture_output=True, timeout=40)
        ended = datetime.now(timezone.utc)
        path = out / (name + ".json")
        path.write_bytes(job.stdout)
        if job.stderr:
            (out / (name + ".stderr")).write_bytes(job.stderr)
        commands.append({"name": name, "argv": argv, "cwd": str(cwd), "exit": job.returncode,
                         "stdout_sha256": digest(path), "started": started.isoformat(), "finished": ended.isoformat()})
        assert job.returncode == expected, (name, job.stdout, job.stderr)
        return json.loads(job.stdout)

    canonical_envelopes = {}
    for symbol in ("WMT", "MSFT"):
        snapshot = SNAPSHOTS / f"{symbol}_native_05_snapshot.json"
        protected.append(snapshot)
        for path in ("value", "short_term"):
            original = SOURCE / f"{symbol}_{path}_current.json"
            protected.append(original)
            canonical_envelopes[f"xnas-current-{symbol.lower()}-{path}"] = read(original)
    frozen = {path: digest(path) for path in protected}
    for key, envelope in canonical_envelopes.items():
        card = envelope["card"]
        snapshot = SNAPSHOTS / f'{card["symbol"]}_native_05_snapshot.json'
        actual = command("original_01_" + key, (NATIVE, "judge", snapshot,
                         "--expected-sha256", read(snapshot)["snapshot_sha256"], "--path", card["path"],
                         "--policy-id", card["policy_id"], "--close-state", FIVE), cwd=PROJECT)
        assert actual == envelope == {"card": reviewed["real_cards"][card["symbol"]][card["path"]], "change": None}

    @contextmanager
    def serve(label, portal, folder):
        argv = [sys.executable, "-B", "serve.py", "--port", "0", "--state-dir", str(folder)]
        path = out / (label + ".log")
        with path.open("wb") as stream:
            process = subprocess.Popen(argv, cwd=portal, stdout=stream, stderr=stream, stdin=subprocess.DEVNULL)
            info = {"name": label, "pid": process.pid, "argv": argv, "cwd": str(portal)}
            processes.append(info)
            try:
                timeout = time.monotonic() + 12
                while time.monotonic() < timeout:
                    lines = path.read_text().splitlines()
                    banner = next((s for s in lines if s.startswith("Investment OS: http://127.0.0.1:")), None)
                    if banner:
                        info["base"] = banner.split(" ", 2)[2].removesuffix("/apps/web/")
                        break
                    assert process.poll() is None, lines
                    time.sleep(0.025)
                else:
                    raise RuntimeError("Portal startup timed out")
                yield info["base"]
            finally:
                if process.poll() is None:
                    process.terminate()
                info["exit"] = process.wait(timeout=6)
                info["log_sha256"] = digest(path)

    opener = build_opener(ProxyHandler({}))

    def fetch(name, base, path, *, expected=200, mode="json", **query):
        url = base + path + ("?" + urlencode(query) if query else "")
        try:
            response = opener.open(url, timeout=15)
        except HTTPError as error:
            response = error
        with response:
            actual, body = response.code, response.read()
        target = out / f"{name}.{mode}"
        target.write_bytes(body)
        http.append({"name": name, "method": "GET", "url": url, "http": actual, "sha256": digest(target)})
        assert actual == expected, (name, actual, body[:500])
        return json.loads(body) if mode == "json" else body.decode()

    def historical(name, base):
        results = {}
        for tag, scope, as_of, key in (
            ("macys_initial", "historical", "2024-11-22T21:30:00Z", "/macys-value"),
            ("macys_after_withdraw", "historical", "2024-11-25T14:30:00Z", "/macys-value"),
            ("macys_fourth", "historical", "2026-12-08T02:00:00Z", "/macys-short_term"),
            ("p1", "synthetic", "2026-12-08T20:00:00Z", ""),
            ("default", "historical", "2026-12-08T06:30:00Z", ""),
        ):
            results[tag] = fetch(f"{name}_{tag}", base, API + key, scope=scope, as_of=as_of,
                                 known_as_of=original_cutoff)
        assert results["macys_initial"]["items"][0]["display_status"] == "candidate"
        assert results["macys_after_withdraw"]["items"][0]["last_withdrawal"]["action"] == "withdraw"
        assert len(results["macys_fourth"]["items"][0]["timeline"]) == 4
        assert sum(len(item["timeline"]) for item in results["p1"]["items"]) == 3
        assert all(not item["key"].startswith("xnas-current-") for item in results["default"]["items"])
        return results

    baseline_state = out / "baseline"
    baseline_state.mkdir()
    copyfile(OLD, baseline_state / db.name)
    with serve("canonical_before_candidate", CANONICAL, baseline_state) as base:
        prior = historical("baseline", base)

    with serve("ordinary_entry", PORTAL, state) as base:
        app = fetch("research_home_link", base, "/apps/web/app.js", mode="js")
        assert f'href="{PAGE}">查看机会' in app
        opening = fetch("ordinary_opportunity_list", base, PAGE, mode="html")
        current_path = next(href for href in Links(opening).hrefs if href == PAGE + "?scope=current")
        empty = fetch("current_tab_before_intake", base, current_path, mode="html")
        assert "暂无可见机会卡" in empty and "Walmart（沃尔玛）" not in empty
        pending = fetch("unpublished_current_detail", base, API + "/xnas-current-wmt-value", expected=404,
                        scope="current")
        assert pending["error"] == "OPPORTUNITY_NOT_VISIBLE" and not pending["items"]
        result = command("current_four_cards_first_intake", ("-m", INTAKE, "--state-dir", state), cwd=PORTAL)
        assert result["inserted"] == 4 and set(result["cards"]) == set(canonical_envelopes)
        registered = result["portal_first_available_at"]
        assert datetime.fromisoformat(commands[-1]["started"]) <= datetime.fromisoformat(registered) <= (
            datetime.fromisoformat(commands[-1]["finished"]))
        current = fetch("current_cutoff_first", base, API, scope="current", as_of=cutoff, known_as_of=registered)
        items = {item["key"]: item for item in current["items"]}
        assert items.keys() == canonical_envelopes.keys()
        current_html = fetch("current_list_first", base, PAGE, mode="html", scope="current", as_of=cutoff,
                             known_as_of=registered)
        links = [href for href in Links(current_html).hrefs if href and href.startswith(PAGE + "/xnas-current-")]
        assert len(links) == 4
        empty_by_version = fetch("before_decision_cutoff", base, API, scope="current", as_of=earlier(cutoff),
                                 known_as_of=registered)
        empty_by_import = fetch("before_visibility_cutoff", base, API, scope="current", as_of=cutoff,
                                known_as_of=earlier(registered))
        assert empty_by_version["items"] == empty_by_import["items"] == []
        early_page = fetch("current_page_before_import", base, PAGE, mode="html", scope="current", as_of=cutoff,
                           known_as_of=earlier(registered))
        assert "暂无可见机会卡" in early_page and "Walmart（沃尔玛）" not in early_page
        for href in links:
            slug = urlsplit(href).path.removeprefix(PAGE + "/")
            card = canonical_envelopes[slug]["card"]
            detail = fetch("walk_" + slug, base, href, mode="html")
            text = ["窗口内已核实 Nasdaq（XNAS）普通股身份", "Portal 首次可见", "缺未复权且可成交的卖一报价",
                    "缺账户与策略的分析授权", "正式授权、目标和订单", card["issuer_observation"]["source_url"],
                    card["card_id"], registered, "本机证据观察"]
            text.append("缺可用于当期价值判断的估值基础" if card["path"] == "value" else "缺经核实的公告前市场预期")
            assert all(value in detail for value in text), slug
            item = items[slug]
            assert item["card"] == card and item["scope"] == "current" and item["portal_imported_at"] == registered
            assert item["case_listing_status"] == "within_recorded_window"
            listing_url = next(e["data"]["source"]["url"] for e in item["evidence"] if e["data"]["document_id"] == "LISTING")
            assert listing_url in detail
            assert item["can_create_execution_target"] is False
            assert all(card[key] is None for key in ("firm_ask", "ask_size_shares", "account_strategy_authorization",
                                                    "analysis_target", "order", "policy_approval"))
            hidden = fetch("detail_before_import_" + slug, base, API + "/" + slug, expected=404, scope="current",
                           as_of=cutoff, known_as_of=earlier(registered))
            assert hidden["items"] == [] and hidden["error"] == "OPPORTUNITY_NOT_VISIBLE"
        outside = fetch("current_key_hidden_in_historical_scope", base, API + "/xnas-current-wmt-value",
                        expected=404, scope="historical", as_of=cutoff, known_as_of=registered)
        assert outside["error"] == "OPPORTUNITY_NOT_VISIBLE" and outside["items"] == []
        assert fetch("opportunity_future_cutoff", base, API, expected=400, scope="current",
                     as_of="2099-01-01T00:00:00Z")["error"] == "CURRENT_OPPORTUNITY_CUTOFF_IN_FUTURE"
        assert historical("candidate_before_reopen", base) == prior
    after = rows(db)
    assert len(after) == len(original_rows) + 4 and all(after[key] == val for key, val in original_rows.items())
    seal = digest(db)
    for turn in ("first_reopen", "second_reopen"):
        with serve(turn, PORTAL, state) as base:
            response = fetch(turn + "_current", base, API, scope="current", as_of=cutoff, known_as_of=registered)
            assert current == response and historical(turn, base) == prior
        replayed = command(turn + "_repeat_intake", ("-m", INTAKE, "--state-dir", state), cwd=PORTAL)
        assert replayed == {**result, "inserted": 0} and digest(db) == seal

    forged = out / "rehashed_state"
    forged.mkdir()
    copyfile(db, forged / db.name)
    card_id = result["cards"]["xnas-current-wmt-value"]
    with closing(sqlite3.connect(forged / db.name)) as sql, sql:
        saved = json.loads(sql.execute("SELECT body FROM opportunity_version WHERE card_id=?", (card_id,)).fetchone()[0])
        card = saved["card"]
        card.pop("card_id")
        card["firm_ask"] = "1.00"
        card["card_id"] = document(card)
        sql.execute("UPDATE opportunity_version SET body=?,model_fingerprint=?,card_id=? WHERE card_id=?",
                    (json.dumps(saved, ensure_ascii=False, sort_keys=True), document(saved), card["card_id"], card_id))
    with serve("forged_current_version", PORTAL, forged) as base:
        assert fetch("rehashed_current_opportunity_refused", base, API, expected=409, scope="current", as_of=cutoff,
                     known_as_of=registered)["error"] == "OPPORTUNITY_INTEGRITY_MISMATCH"
        assert historical("forged_historical_unaffected", base) == prior
    assert all(digest(path) == checksum for path, checksum in frozen.items())
    assert all(proc["exit"] == -15 for proc in processes)
    return {"status": "PASS", "source_evidence_cutoff": cutoff, "portal_first_available_at": registered,
            "portal_first_available_minus_microsecond": earlier(registered), "published_card_ids": result["cards"],
            "input_version": result["input_version"], "original_legacy_row_count": len(original_rows),
            "original_legacy_sql_rows_unchanged": True, "all_current_cards_unqualified_for_execution": True,
            "native_commands": commands, "http": http, "services": processes, "preview_db_sha256": seal,
            "source_sha256_before_after": {str(k): digest for k, digest in frozen.items()}}


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--out", required=True, type=Path)
    out = cli.parse_args().out.resolve()
    assert out.is_relative_to(WAVE)
    evidence = verify(out)
    (out / "verification.json").write_text(json.dumps(evidence, ensure_ascii=False, indent=2) + "\n")
    print(evidence["status"], len(evidence["native_commands"]), len(evidence["http"]))
