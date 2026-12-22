"""Drive both native forms and the configuration API through two real loopback services."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import timedelta
from html.parser import HTMLParser
import json
from pathlib import Path
import re
import sqlite3
from shutil import copyfile
import subprocess
import sys
from tempfile import TemporaryDirectory
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from hashlib import file_digest

from policy_store import ACCOUNT, HERE, SimulationPolicies, document, instant
from serve import API, BASE, LEGACY, PAGE


SETTINGS = {
    "budget": "125000.00", "currency": "USD", "risk_preference": "保留现金并限制单标的集中度",
    "max_order_qty": "120", "max_positions": "12", "max_position_pct": "10",
    "max_gross_exposure_pct": "80", "max_drawdown_pct": "12.5",
    "limit_action": "block_new", "drawdown_action": "pause_and_review",
}


def sha(path):
    with path.open("rb") as file:
        return file_digest(file, "sha256").hexdigest()


def write(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n")


class Forms(HTMLParser):
    def __init__(self, source):
        super().__init__()
        self.forms = []
        self.current = None
        self.feed(source)

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "form":
            self.current = {"attributes": attrs, "fields": {}, "buttons": []}
            self.forms.append(self.current)
        elif self.current and tag == "input" and "name" in attrs:
            self.current["fields"][attrs["name"]] = attrs.get("value", "")
        elif self.current and tag == "button":
            self.current["buttons"].append(attrs)

    def handle_endtag(self, tag):
        if tag == "form":
            self.current = None

    def operation(self, action):
        matches = [item for item in self.forms if item["fields"].get("action") == action]
        assert len(matches) == 1, (action, len(matches))
        form = matches[0]
        assert form["attributes"] == {"method": "post", "action": PAGE}
        return form


class Browserless:
    def __init__(self, base):
        self.base = base

    def request(self, route, status=200, *, payload=None, api=False, headers=None):
        actual_headers = {}
        if payload is not None:
            content = json.dumps(payload).encode() if api else urlencode(payload).encode()
            actual_headers = {"Content-Type": "application/json" if api else "application/x-www-form-urlencoded",
                              "Origin": self.base}
        else:
            content = None
        actual_headers.update(headers or {})
        try:
            response = urlopen(Request(self.base + route, data=content, headers=actual_headers), timeout=8)
        except HTTPError as error:
            response = error
        with response:
            assert response.status == status, (route, status, response.status, response.read())
            assert response.headers["Cache-Control"] == "no-store"
            assert not response.headers.get("Access-Control-Allow-Origin")
            assert "frame-ancestors 'none'" in response.headers["Content-Security-Policy"]
            body = response.read()
            if response.headers.get_content_type() == "application/json":
                return json.loads(body)
            return body.decode()

    def config(self, scope="value", at=None):
        params = {"strategy": scope}
        if at:
            params["at"] = at
        return self.request(API + "?" + urlencode(params))

    def current(self, scope="value", at=None, status=200):
        params = {"strategy": scope}
        if at:
            params["at"] = at
        return self.request(API + "/effective?" + urlencode(params), status)

    def page(self, scope="value"):
        return self.request(PAGE + "?" + urlencode({"strategy": scope}))

    def submit_form(self, page, action, change=None, status=200):
        selected = Forms(page).operation(action)
        values = dict(selected["fields"])
        if change:
            values.update(change)
        if action != "draft":
            values.update(confirmed="1")
        return self.request(PAGE, status, payload=values)

    def submit_api(self, state, action, status=201, extra=None, headers=None):
        values = {"action": action, "strategy": state["strategy"], "expected_revision": state["revision"]}
        values.update(extra or {})
        request_headers = {"X-Portal-CSRF": state["csrf_token"]}
        request_headers.update(headers or {})
        return self.request(API, status, payload=values, api=True, headers=request_headers)


    def submit_api_or_conflict(self, state, settings):
        data = {"action": "draft", "strategy": state["strategy"], "expected_revision": state["revision"],
                "settings": settings}
        req = Request(self.base + API, data=json.dumps(data).encode(),
                      headers={"Content-Type": "application/json", "Origin": self.base,
                               "X-Portal-CSRF": state["csrf_token"]})
        try:
            result = urlopen(req, timeout=8)
        except HTTPError as error:
            result = error
        with result:
            return result.status, json.load(result)

@contextmanager
def server(db, commands):
    command = [sys.executable, "-B", str(HERE / "serve.py"), "--db", str(db), "--port", "0"]
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True) as process:
        try:
            address = process.stdout.readline().strip()
            assert address.startswith("http://127.0.0.1:") and address.endswith(PAGE), address
            yield Browserless(address.removesuffix(PAGE))
        finally:
            process.terminate()
            _, errors = process.communicate(timeout=5)
            commands.append({"command": command, "exit_code": process.returncode,
                             "intentional_shutdown": process.returncode == -15, "stderr": errors})
    assert process.returncode == -15


def activation_payload(data):
    draft = data["draft"]
    return {"draft_id": draft["config_id"], "draft_sha256": document(draft)[1], "confirmed": True}


def save_page(out, filename, page):
    redacted = re.sub(r'(name="csrf" value=")[^"]+(")', r'\1REDACTED\2', page)
    (out / filename).write_text(redacted)


def source_files():
    mapping = json.loads((BASE / "domains/historical_performance/sources.json").read_text())
    maps = HERE.parents[2] / "V1.2中控联调"
    paths = [LEGACY, BASE / "serve.py", BASE / "apps/web/app.js", BASE / "apps/web/index.html",
             BASE / "apps/web/styles.css", BASE / "apps/web/research-history.css",
             BASE / "domains/historical_performance/sources.json", BASE / "domains/historical_performance/page.py",
             BASE / "domains/historical_performance/data.py", HERE.parent / "history.py"]
    paths.extend(maps / row["directory"] / file for row in mapping for file in ("history.sqlite3", "portal_receipt.json"))
    return {str(path): sha(path) for path in paths}


def historical(browser):
    views = {}
    for key, nav in {"mom12m": "769.62", "assetgrowth": "939.39", "combined": "1709.01"}.items():
        response = browser.request(f"/api/research-history/{key}")
        assert response["report"]["closing_nav"] == nav
        views[key] = (response["report"]["report_id"], response["config"]["config_id"], nav)
    assert browser.request("/api/simulation/latest")["nav"] == "999.00"
    return views


def first_session(browser, out):
    original = historical(browser)
    nav = browser.request("/apps/web/app.js")
    assert 'href="/apps/web/user-config">资金与风险配置' in nav and "/api/simulation/latest" in nav
    assert ".config-fields" in browser.request("/apps/web/user-config.css")
    empty = browser.page()
    assert "尚无生效版本" in empty and "保存草案" in empty
    save_page(out, "empty_form.html", empty)
    assert browser.current(status=404)["status"] == "missing"
    assert browser.request(API + "/effective", 400)["error"] == "STRATEGY_SCOPE_REQUIRED"
    spoof_notice = browser.request(PAGE + "?strategy=value&changed=pretend")
    assert "该版本已生效" not in spoof_notice
    incomplete = browser.submit_form(empty, "draft", {"budget": "45000", "currency": "USD"})
    partial = browser.config()
    assert partial["draft"]["budget"] == "45000" and partial["effective"] is None
    assert "disabled" in Forms(incomplete).operation("activate")["buttons"][0]
    assert browser.submit_api(partial, "activate", 422, activation_payload(partial))["error"] == "REQUIRED_FIELDS_MISSING"
    save_page(out, "incomplete_form.html", incomplete)
    foreign = browser.submit_api(partial, "draft", 403, {"settings": SETTINGS}, {"Origin": "https://foreign.example"})
    assert foreign["error"] == "INVALID_ORIGIN"
    spoof = browser.submit_api(partial, "draft", 400, {"settings": SETTINGS}, {"Host": "unrelated.example"})
    assert spoof["error"] == "INVALID_HOST"
    denied = browser.submit_api(partial, "draft", 403, {"settings": SETTINGS}, {"X-Portal-CSRF": "incorrect"})
    assert denied["error"] == "INVALID_CSRF"
    assert browser.submit_api(partial, "draft", 422, {"settings": {**SETTINGS, "budget": "-1"}})["error"] == "INVALID_NUMBER"
    assert browser.submit_api(partial, "draft", 422, {"settings": {**SETTINGS, "max_drawdown_pct": "101"}})[
        "error"] == "PERCENTAGE_OUT_OF_RANGE"
    assert browser.submit_api(partial, "draft", 400, {"settings": {**SETTINGS, "mode": "live"}})["error"] == "UNKNOWN_SETTINGS"
    assert browser.config()["revision"] == partial["revision"]

    def compete(preference):
        candidate = {**SETTINGS, "risk_preference": preference}
        result = browser.submit_api_or_conflict(partial, candidate)
        return result

    with ThreadPoolExecutor() as pool:
        outcomes = list(pool.map(compete, ("先控制集中度 <测试>", "先保留现金 <测试>")))
    assert sorted(row[0] for row in outcomes) == [201, 409]
    winning = next(row[1] for row in outcomes if row[0] == 201)
    current = browser.config()
    assert current["draft"] == winning and current["effective"] is None and len(current["versions"]) == 2
    stale = browser.submit_form(incomplete, "activate", status=409)
    assert "另一页面已写入新版本" in stale
    save_page(out, "stale_form.html", stale)
    assert browser.submit_api(current, "activate", 409, {**activation_payload(current), "draft_sha256": "0" * 64})[
        "error"] == "DRAFT_BINDING_CHANGED"
    assert browser.submit_api(current, "activate", 409, {**activation_payload(current), "confirmed": False})[
        "error"] == "EXPLICIT_CONFIRMATION_REQUIRED"
    assert browser.current(status=404)["status"] == "missing"
    page = browser.page()
    active_page = browser.submit_form(page, "activate")
    active = browser.current()["configuration"]
    assert active["draft_id"] == winning["config_id"] and active["budget"] == "125000"
    assert active["confirmation"]["surface"] == "html_form"
    assert "该版本已生效" in active_page and "125000" in active_page
    assert "&lt;测试&gt;" in active_page and "<测试>" not in active_page
    assert browser.current("short_term", status=404)["status"] == "missing"
    assert browser.current("combined", status=404)["status"] == "missing"
    save_page(out, "active_form.html", active_page)
    return original, active, partial["csrf_token"], outcomes



def second_session(browser, original, active, old_token, out):
    assert historical(browser) == original
    assert browser.current()["configuration"] == active
    reopened = browser.page()
    assert active["config_id"] in reopened and "125000" in reopened
    save_page(out, "reopened_active_form.html", reopened)
    state = browser.config()
    assert state["csrf_token"] != old_token
    assert browser.submit_api(state, "draft", 403, {"settings": SETTINGS}, {"X-Portal-CSRF": old_token})[
        "error"] == "INVALID_CSRF"
    new_page = browser.submit_form(reopened, "draft", {**SETTINGS, "budget": "150000"})
    assert "草案已保存" in new_page and "150000" in new_page
    revised = browser.config()
    next_draft = revised["draft"]
    assert next_draft["budget"] == "150000" and next_draft["drawdown_action"] == "pause_and_review"
    assert browser.current()["configuration"] == active
    next_active = browser.submit_api(revised, "activate", extra=activation_payload(revised))
    assert next_active["draft_id"] == next_draft["config_id"] and next_active["supersedes"] == active["config_id"]
    assert browser.current()["configuration"] == next_active
    before = (instant(next_active["effective_at"]) - timedelta(microseconds=1)).isoformat()
    assert browser.current(at=before)["configuration"] == active
    prior = browser.current(at=next_active["effective_at"])["configuration"]
    assert prior == next_active
    withdrawn_page = browser.submit_form(browser.page(), "withdraw")
    assert browser.current(status=404)["status"] == "withdrawn"
    assert browser.current(at=before)["configuration"] == active
    assert "生效版本已撤回" in withdrawn_page
    save_page(out, "withdrawn_form.html", withdrawn_page)

    short = browser.config("short_term")
    browser.submit_api(short, "draft", extra={"settings": {**SETTINGS, "currency": "AUD"}})
    short_draft = browser.config("short_term")
    aud = browser.submit_api(short_draft, "activate", extra=activation_payload(short_draft))
    assert aud["currency"] == "AUD"
    assert browser.current("short_term", status=422)["status"] == "SIMULATION_CURRENCY_UNSUPPORTED"

    combined = browser.config("combined")
    previous_draft = browser.submit_api(combined, "draft", extra={"settings": SETTINGS})
    previous_on = browser.config("combined")
    previous = browser.submit_api(previous_on, "activate", extra=activation_payload(previous_on))
    assert previous["draft_id"] == previous_draft["config_id"]
    expires = (instant(previous["effective_at"]) + timedelta(hours=1)).isoformat()
    browser.submit_api(browser.config("combined"), "draft", extra={"settings": {**SETTINGS, "expires_at": expires}})
    expiring = browser.config("combined")
    expiring_active = browser.submit_api(expiring, "activate", extra=activation_payload(expiring))
    assert browser.current("combined")["configuration"] == expiring_active
    assert browser.current("combined", at=expires, status=404)["status"] == "expired"
    assert browser.current("combined", at=previous["effective_at"])["configuration"] == previous
    assert historical(browser) == original
    return next_active, aud, expiring_active


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--out", type=Path, required=True)
    out = cli.parse_args().out.resolve()
    assert out.is_relative_to(HERE)
    out.mkdir(parents=True, exist_ok=True)
    commands = []
    source_hashes = source_files()
    with TemporaryDirectory(dir=out) as temp:
        db = Path(temp) / "policy.sqlite3"
        sealed = Path(temp) / "sealed-copy.sqlite3"
        copyfile(LEGACY, sealed)
        sealed_before = sha(sealed)
        command = [sys.executable, "-B", str(HERE / "serve.py"), "--db", str(sealed), "--port", "0"]
        denied = subprocess.run(command, capture_output=True, text=True, timeout=8)
        assert denied.returncode == 2 and "NOT_A_USER_CONFIG_STORE" in denied.stderr and sha(sealed) == sealed_before
        commands.append({"command": command, "exit_code": denied.returncode, "stderr": denied.stderr})
        with server(db, commands) as first:
            old_reports, active, old_token, outcomes = first_session(first, out)
        history = SimulationPolicies(db)
        run = history.start_run("POLICY-VERIFY-NATIVE-RUN", ACCOUNT, "value", history.now())
        assert run["config_id"] == active["config_id"] and run["config_sha256"] == document(active)[1]
        with server(db, commands) as second:
            changed, aud, expiring = second_session(second, old_reports, active, old_token, out)
        assert history.history(run["run_id"])["config"] == active
        assert history.state("value")["effective_status"] == "withdrawn"
        assert history.state("short_term")["effective"]["config_id"] == aud["config_id"]
        with history.transaction() as connection:
            assert connection.execute("PRAGMA integrity_check").fetchone() == ("ok",)
            kind_counts = dict(connection.execute("SELECT kind,COUNT(*) FROM portal_records GROUP BY kind"))
        assert kind_counts == {"config": 12, "namespace": 1, "run": 1}, kind_counts
        db.replace(out / "policy-demo.sqlite3")
    assert source_hashes == source_files()
    receipt = {
        "scope": "simulation-only; HTML forms and API across two actual HTTP service processes",
        "same_origin_required": True, "csrf_required": True, "csrf_rotates_at_restart": True,
        "stale_and_concurrent": {"conflicting_statuses": sorted(row[0] for row in outcomes),
                                  "stale_form_rejected": True, "digest_mismatch_rejected": True},
        "draft_not_current_until_activation": True, "incomplete_activation_rejected": True,
        "sealed_database_rejected_as_writable_store": True,
        "invalid_number_scope_and_live_fields_rejected": True, "success_notice_requires_persisted_version": True,
        "withdrawal_and_expiry_no_fallback": True, "planning_non_usd_native_simulation_blocked": True,
        "after_restart_same_active_config": active, "later_active_config": changed,
        "native_run_pinned_original_config": run, "expiring_config": expiring,
        "original_historical_http_routes": old_reports, "source_hashes_unchanged": source_hashes,
        "commands": commands, "sqlite_integrity": "ok", "sqlite_counts": kind_counts,
        "html_snapshots_csrf_redacted": True,
    }
    write(out / "verification.json", receipt)
    print("PASS: native forms, two service startups, two concurrent edits (201/409), immutable history, checked input hashes.")


if __name__ == "__main__":
    main()
