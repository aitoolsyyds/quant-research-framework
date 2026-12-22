"""Black-box verification against the original Portal HTTP entry point."""
from contextlib import contextmanager
from datetime import datetime
from html.parser import HTMLParser
from http.client import HTTPConnection
import json
from pathlib import Path
import re
import stat
import subprocess
import sys
from tempfile import TemporaryDirectory
from urllib.parse import urlencode


PROJECT = Path(__file__).resolve().parents[4] / "Investment_OS_2.0"
PAGE = "/apps/web/tiger-config"
CHECKS = []


def verify(name, condition):
    assert condition, name
    CHECKS.append(name)


class HiddenFields(HTMLParser):
    def __init__(self, page):
        super().__init__()
        self.values = {}
        self.feed(page)

    def handle_starttag(self, tag, attrs):
        values = dict(attrs)
        if tag == "input" and values.get("type") == "hidden":
            self.values[values["name"]] = values["value"]


@contextmanager
def portal(state):
    command = [sys.executable, "-B", "serve.py", "--port", "0"]
    if state is not None:
        command += ["--state-dir", str(state)]
    with TemporaryDirectory() as directory:
        logs = Path(directory) / "requests.log"
        with logs.open("w+") as output:
            with subprocess.Popen(command, cwd=PROJECT, stdout=subprocess.PIPE, stderr=output,
                                  text=True) as child:
                try:
                    port = int(re.search(r":(\d+)/apps/web/", child.stdout.readline()).group(1))
                    yield port, logs
                finally:
                    child.terminate()
                    child.wait(timeout=10)


def request(port, method, path, body=None, **headers):
    connection = HTTPConnection("127.0.0.1", port, timeout=10)
    if body is not None:
        headers = {"Content-Type": "application/x-www-form-urlencoded",
                   "Origin": f"http://127.0.0.1:{port}", **headers}
        body = urlencode(body)
    try:
        connection.request(method, path, body, headers)
        result = connection.getresponse()
        return result.status, dict(result.getheaders()), result.read().decode()
    finally:
        connection.close()


def run(state, secrets):
    original, replacement, pem = secrets
    account_one = "paper-63571234"
    account_two = "paper-88345678"
    with portal(state) as (port, logs):
        status, headers, initial = request(port, "GET", PAGE)
        verify("original page opens as a private, noncacheable page",
               status == 200 and headers["Cache-Control"] == "no-store" and "尚无已应用配置" in initial)
        verify("GET alone leaves no credential storage", not (state / "tiger").exists())
        _, _, app = request(port, "GET", "/apps/web/app.js")
        verify("existing Personal module links to Tiger configuration",
               f'href="{PAGE}">Tiger 券商配置<' in app and "资金与风险配置" in app)
        fields = HiddenFields(initial).values
        credentials = {"csrf": fields["csrf"], "action": "save", "revision": fields["revision"],
                       "tiger_id": "sample-tiger-123456", "account": account_one, "private_key": pem, "license": ""}
        status, _, _ = request(port, "POST", PAGE, credentials, Origin="https://untrusted.invalid")
        verify("foreign Origin rejected", status == 403)
        status, _, _ = request(port, "POST", PAGE, {**credentials, "csrf": "invalid"})
        verify("invalid CSRF rejected", status == 403)
        status, _, invalid = request(port, "POST", PAGE, {**credentials, "private_key": "REDACTED"})
        verify("invalid credentials rejected and left unsaved",
               status == 422 and "请粘贴" in invalid and not (state / "tiger").exists())
        status, headers, body = request(port, "POST", PAGE, credentials)
        verify("PEM configuration saves as a draft", status == 303 and not body)
        _, _, saved = request(port, "GET", headers["Location"])
        verify("saved draft masks the account and leaves active configuration unchanged",
               "Tiger 配置草稿已保存" in saved and "1234" in saved and "尚无已应用配置" in saved
               and account_one not in saved and original not in saved and "sample-tiger-123456" not in saved)
        path = state / "tiger/profiles.json"
        data = json.loads(path.read_text())
        verify("draft retains normalized key solely in private local storage",
               data["draft"]["settings"]["private_key"] == original and data["active"] is None
               and stat.S_IMODE(path.stat().st_mode) == 0o600
               and stat.S_IMODE(path.parent.stat().st_mode) == 0o700)
        status, _, response = request(port, "POST", PAGE, {**credentials, "account": account_two})
        verify("stale form cannot overwrite a newer draft", status == 409 and account_one not in response)
        verify("settings remain unavailable from static URLs",
               request(port, "GET", "/local/tiger/profiles.json")[0] == 404
               and request(port, "HEAD", "/local/tiger/profiles.json")[0] == 404
               and request(port, "GET", "/local%2ftiger%2fprofiles.json")[0] == 404)
        verify("forged Host is rejected", request(port, "GET", PAGE, Host="wrong.invalid")[0] == 400)
        verify("request logs contain no credentials", original not in logs.read_text() and account_one not in logs.read_text())

    with portal(state) as (port, logs):
        _, _, reopened = request(port, "GET", PAGE)
        verify("draft survives service restart", "待应用草稿" in reopened and "1234" in reopened)
        fields = HiddenFields(reopened).values
        apply = {"csrf": fields["csrf"], "action": "apply", "revision": fields["revision"]}
        status, headers, _ = request(port, "POST", PAGE, apply)
        verify("explicit local apply succeeds", status == 303)
        _, _, applied = request(port, "GET", headers["Location"])
        verify("applied page stays pending connection and shows only the account suffix",
               "Tiger 配置已应用到本机" in applied and "等待你完成接入" in applied
               and "1234" in applied and original not in applied and "待应用草稿" not in applied)
        verify("duplicate stale apply does not change the applied version",
               request(port, "POST", PAGE, apply)[0] == 409)
        fields = HiddenFields(applied).values
        data = json.loads(path.read_text())
        verify("applied record retains the selected key and its timestamps",
               data["draft"] is None and data["active"]["settings"]["private_key"] == original
               and data["active"]["applied_at"] >= data["active"]["saved_at"])
        status, _, _ = request(port, "POST", PAGE, {**credentials, "private_key": replacement,
                               "account": account_two, "csrf": fields["csrf"], "revision": fields["revision"]})
        verify("Base64 replacement draft can be saved", status == 303)
        status, _, policy = request(port, "GET", "/api/user-config?strategy=combined")
        verify("ordinary risk configuration remains available and excludes Tiger credentials",
               status == 200 and json.loads(policy)["strategy"] == "combined"
               and account_one not in policy and account_two not in policy and replacement not in policy)
        policy_fields = json.loads(policy)
        connection = HTTPConnection("127.0.0.1", port, timeout=10)
        try:
            connection.request("POST", "/api/user-config", json.dumps({
                "action": "draft", "strategy": "combined", "expected_revision": policy_fields["revision"],
                "settings": {}}), {"Origin": f"http://127.0.0.1:{port}", "Content-Type": "application/json",
                                   "X-Portal-CSRF": policy_fields["csrf_token"]})
            reply = connection.getresponse()
            verify("existing normal risk draft POST still supports save", reply.status == 201)
            reply.read()
        finally:
            connection.close()

    with portal(state) as (port, logs):
        _, _, both = request(port, "GET", PAGE)
        verify("applied configuration and replacement draft survive together",
               "1234" in both and "5678" in both and "待应用草稿" in both)
        path.chmod(0o644)
        verify("rejects insecure credential file permissions", request(port, "GET", PAGE)[0] == 503)
        path.chmod(0o600)
        path.rename(path.with_suffix(".bak"))
        path.symlink_to(path.with_suffix(".bak"))
        verify("rejects credential symlinks", request(port, "GET", PAGE)[0] == 503)


if __name__ == "__main__":
    with TemporaryDirectory(prefix="tiger-portal-check-") as folder:
        state = Path(folder)
        keys = [subprocess.check_output(["openssl", "genpkey", "-algorithm", "RSA", "-pkeyopt",
                                         "rsa_keygen_bits:2048"], stderr=subprocess.DEVNULL).decode()
                for _ in range(2)]
        stripped = ["".join(line for line in key.splitlines() if not line.startswith("-")) for key in keys]
        run(state, (*stripped, keys[0]))
    default_file = PROJECT / "local/tiger/profiles.json"
    prior_stat = default_file.stat() if default_file.exists() else None
    with portal(None) as (port, logs):
        status, _, page = request(port, "GET", PAGE)
        next_stat = default_file.stat() if default_file.exists() else None
        verify("default Portal state opens the Tiger page without saving",
               status == 200 and "Tiger 券商配置" in page and prior_stat == next_stat)
    print(json.dumps({"status": "passed", "verified_at": datetime.now().astimezone().isoformat(),
                      "check_count": len(CHECKS), "checks": CHECKS, "credential_type": "ephemeral_fixture_only",
                      "tiger_requests": 0, "default_customer_profile_writes": 0}, ensure_ascii=False, indent=2))
