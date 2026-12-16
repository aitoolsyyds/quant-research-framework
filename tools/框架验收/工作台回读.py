"""Exercise the published Portal handler with throwaway state and real HTTP on loopback."""
from contextlib import closing, contextmanager
from functools import partial
from hashlib import sha256
from html.parser import HTMLParser
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
import json
from pathlib import Path
import sys
import tempfile
from threading import Thread
from urllib.parse import urlencode


class Assets(HTMLParser):
    def __init__(self):
        super().__init__()
        self.files = []

    def handle_starttag(self, tag, attrs):
        if tag in ("script", "link"):
            key = "src" if tag == "script" else "href"
            self.files.append(dict(attrs)[key])


@contextmanager
def server(serve, state):
    handler, _ = serve.application(state, False)
    handler = partial(handler, directory=str(serve.ROOT))
    with ThreadingHTTPServer(("127.0.0.1", 0), handler) as http:
        thread = Thread(target=http.serve_forever, daemon=True)
        thread.start()
        try:
            yield http.server_address
        finally:
            http.shutdown()
            thread.join(5)
            if thread.is_alive():
                raise RuntimeError("Portal did not shut down")


def get(address, path, expected=200):
    with closing(HTTPConnection(*address, timeout=15)) as connection:
        connection.request("GET", path)
        response = connection.getresponse()
        body = response.read()
        if response.status != expected:
            raise RuntimeError(f"{path.split('?')[0]} returned {response.status}, expected {expected}")
        return body


def verify_assets(address, portal):
    root = portal / "apps/web"
    html = get(address, "/apps/web/")
    if html != (root / "index.html").read_bytes():
        raise RuntimeError("Unexpected web entry")
    parser = Assets()
    parser.feed(html.decode())
    parser.close()
    if not {"styles.css", "workspace.js", "app.js"} <= set(parser.files):
        raise RuntimeError("Missing Portal asset")
    if not any(key.startswith("vendor/echarts-") for key in parser.files):
        raise RuntimeError("Missing chart reference")
    results = {"index.html": sha256(html).hexdigest()}
    secondary = {"opportunities.css", "research-history.css", "research-tools.css",
                 "user-config.css", "research-close.js"}
    for key in parser.files + sorted(secondary.difference(parser.files)):
        file = root / key
        if file.resolve() != file or not file.is_relative_to(root) or key in results or "live-reload" in key:
            raise RuntimeError(f"Invalid web reference {key}")
        data = get(address, "/apps/web/" + key)
        if not data or data != file.read_bytes():
            raise RuntimeError(f"Web asset differs from source: {key}")
        results[key] = sha256(data).hexdigest()
    return results


def verify_views(address, pages, row, pin):
    params = dict(run_id=row["run_id"], account_id=row["account_id"], snapshot_sha256=pin)

    def query(code=200, **fields):
        return json.loads(get(address, "/api/workspace?" + urlencode(params | fields), code))

    status = json.loads(get(address, "/api/control/status"))
    if status["mode"] != "read_only" or not status["state_available"] or status["scheduler"] or status["research_writes"]:
        raise RuntimeError("Expected read-only isolated Portal")
    merged = query(export=1)
    if len(pages) != 15 or set(merged["pages"]) != set(pages):
        raise RuntimeError("Missing Portal pages")
    result = {}
    for page in pages:
        view = query(page=page)
        if view != merged["pages"][page] or view != query(page=page, export=1):
            raise RuntimeError("Export mismatch: " + page)
        if (view["page"] != page or view["snapshot_sha256"] != pin
                or view["binding"] != merged["binding"]
                or any(view["binding"][key] != row[key] for key in ("run_id", "account_id", "config_sha256",
                                                                    "ledger_id", "ledger_snapshot_sha256"))):
            raise RuntimeError("Mismatched run or account: " + page)
        if view["items"]:
            first = view["items"][0]
            selection = dict(page=page, record_id=first["record_id"])
            detail = query(**selection)
            if detail["items"] != [first] or detail != query(export=1, **selection):
                raise RuntimeError("Filtered export mismatch: " + page)
        result[page] = sha256(json.dumps(view, sort_keys=True).encode()).hexdigest()
    query(403, account_id="not-the-fixture-account")
    query(409, snapshot_sha256="0" * 64)
    for route in ("/api/workspace-snapshot", "/api/research-history", "/api/user-config/paper-readiness"):
        if json.loads(get(address, route, 503))["error"] != "REGISTERED_STATE_REQUIRED":
            raise RuntimeError("Historical route was not isolated")
    return result


def run():
    portal = Path.cwd()
    sys.path[:0] = [str(portal), str(portal / "tests")]
    import serve
    import test_acceptance_host as fixture
    from domains.portal.workspace import PAGES

    tmp = serve.guard.ROOT / ".临时计算"
    serve.guard.require_external_output(tmp)
    if not portal.is_relative_to(tmp) or portal != serve.ROOT:
        raise RuntimeError("Only a temporary Portal tree can run this check")
    with tempfile.TemporaryDirectory(dir=tmp, prefix="portal-readback-") as directory:
        state = Path(directory)
        inputs, _, _ = fixture.bundle(state)
        row, _, pin = fixture.register(state, inputs)
        before = fixture.boot.snapshot(state)
        with server(serve, state) as address:
            assets = verify_assets(address, portal)
            views = verify_views(address, PAGES, row, pin)
        if fixture.boot.snapshot(state) != before:
            raise RuntimeError("HTTP read modified the fixture")
    return dict(assets=assets, pages=views, snapshot=pin, read_only=True,
                rejected=dict(account=403, snapshot=409, history=[503, 503, 503]))


if __name__ == "__main__":
    print(json.dumps(run(), ensure_ascii=False))
