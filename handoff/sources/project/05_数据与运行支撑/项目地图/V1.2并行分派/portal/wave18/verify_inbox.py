"""Exercise the original and candidate Portal and check semantic HTML with native inboxes."""
from contextlib import closing, contextmanager
from hashlib import sha256
from html.parser import HTMLParser
import json
from pathlib import Path
import select
import signal
import sqlite3
import subprocess
import sys
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import build_opener, ProxyHandler, Request

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "wave17"))
from verify_wave17 import PROJECT, PORTAL, OLD_MANIFEST, ENV, write

CANDIDATE = HERE / "portal_mirror" / PORTAL.relative_to(PROJECT)
SAMPLE = HERE / "sample"
PAGE = "/apps/web/research-close-local-inbox"
HISTORY = "/apps/web/research-history"
API = "/api/research-close"
HTTP = build_opener(ProxyHandler({}))


class Semantics(HTMLParser):
    def __init__(self, data):
        super().__init__()
        self.nodes = []
        self.stack = []
        self.feed(data)

    def handle_starttag(self, tag, attributes):
        node = {"tag": tag, "attrs": dict(attributes), "text": ""}
        self.nodes.append(node)
        if tag not in ("area","base","br","col","embed","hr","img","input","link","meta","param","source","track","wbr"):
            self.stack.append(node)

    def handle_endtag(self, tag):
        for index in range(len(self.stack) - 1, -1, -1):
            if self.stack[index]["tag"] == tag:
                del self.stack[index:]
                return

    def handle_data(self, data):
        for node in self.stack:
            node["text"] += data

    def tag(self, tag):
        return [row for row in self.nodes if row["tag"] == tag]


def verify(output):
    output.mkdir()
    commands, requests = [], []

    @contextmanager
    def service(label, directory, *, worker=None, inbox=None):
        state = output / f"{label}_state"
        command = [sys.executable, "-B", str(directory / "serve.py"), "--port", "0", "--state-dir", str(state),
                   "--research-close-source", str(OLD_MANIFEST)]
        if worker:
            command += ["--research-close-worker-db", str(worker)]
        if inbox:
            command += ["--research-close-inbox-db", str(inbox)]
        with (output / f"{label}.log").open("w") as log:
            process = subprocess.Popen(command, cwd=directory, env=ENV, stdout=subprocess.PIPE, stderr=log, text=True)
            try:
                assert select.select([process.stdout], [], [], 8)[0], label
                endpoint = process.stdout.readline()
                port = int(endpoint.split("127.0.0.1:")[1].split("/")[0])
                yield port
            finally:
                if process.poll() is None:
                    process.terminate()
                code = process.wait(timeout=8)
                process.stdout.close()
                commands.append({"label": label, "argv": command, "pid": process.pid, "exit": code,
                                 "intentional_shutdown": code == -signal.SIGTERM})

    def request(port, path, query=None, method="GET", headers=None):
        url = f"http://127.0.0.1:{port}{path}" + ("?" + urlencode(query) if query else "")
        try:
            reply = HTTP.open(Request(url, method=method, headers=headers or {}), timeout=8)
        except HTTPError as error:
            reply = error
        with reply:
            body = reply.read()
            requests.append({"url": url, "method": method, "http": reply.status,
                             "sha256": sha256(body).hexdigest()})
            return reply.status, reply.headers, body.decode()

    def capture(port, path, file):
        code, headers, body = request(port, path)
        assert code == 200 and headers["Cache-Control"] == "no-store"
        (output / file).write_text(body)
        return Semantics(body)

    def link(dom, href, text):
        assert any(row["attrs"].get("href") == href and row["text"].strip() == text for row in dom.tag("a"))

    def day_week(port):
        reports = {}
        for period, date in (("day","2021-06-08"), ("week","2021-06-07")):
            for name, cutoff in (("old","2026-12-07T16:07:28.595069Z"), ("new","2026-12-07T16:07:28.595070Z")):
                code, headers, body = request(port, API, {"strategy":"combined", "period":period,
                                                         "date":date, "reported_at":cutoff})
                assert code == 200 and headers["Cache-Control"] == "no-store"
                reports[f"{period}_{name}"] = json.loads(body)
        for period, nav in (("day","2053.04"),("week","2045.57")):
            assert reports[period+"_old"]["phase"] == "overdue" and reports[period+"_old"]["metrics"] is None
            new = reports[period+"_new"]
            assert new["phase"] == "backfilled" and new["metrics"]["closing_nav"] == nav and new["ledger_snapshot_id"]
        return reports

    full = SAMPLE / "complete.sqlite3"
    partial = SAMPLE / "partial.sqlite3"
    worker = SAMPLE / "partial_worker.sqlite3"
    final_worker = SAMPLE / "complete_worker.sqlite3"
    tampered = output / "corrupt_copy.sqlite3"
    import shutil
    shutil.copyfile(partial, tampered)
    with closing(sqlite3.connect(tampered)) as db, db:
        db.execute("UPDATE outbox SET digest=lower(hex(zeroblob(32))) WHERE sequence=(SELECT min(sequence) FROM outbox)")
    inputs = {str(p): sha256(p.read_bytes()).hexdigest() for p in (full, partial, worker, final_worker, OLD_MANIFEST)}
    with service("official", PORTAL, worker=worker) as port:
        source = capture(port, HISTORY, "official_history.html")
        assert not any(row["attrs"].get("href") == PAGE for row in source.tag("a"))
        assert request(port, PAGE)[0] == 404
        unchanged = day_week(port)

    def current(port, html_name, done, waiting):
        view = capture(port, PAGE, html_name)
        assert any(row["text"] == "本机收件" for row in view.tag("h1"))
        link(view,HISTORY+"#close-reports","返回日终与周汇总")
        labels = [row["text"].strip() for row in view.tag("dt")]
        values = [row["text"].strip() for row in view.tag("dd")]
        metrics = dict(zip(labels,values,strict=True))
        assert metrics["本机已送达"] == str(done)
        assert metrics["本机待送达"] == str(waiting)
        assert metrics["外部通知"] == "未启用"
        assert [row["text"] for row in view.tag("th")] == ["纽约交易日或周起始日","内容","本机状态","首次本机送达"]
        assert all(row["attrs"].get("scope")=="col" for row in view.tag("th"))
        assert sum(row["text"] == "已送达" for row in view.tag("td")) == done
        assert sum(row["text"] == "待送达" for row in view.tag("td")) == waiting
        assert len([row for row in view.tag("time") if row["attrs"].get("datetime")]) == done + 1
        assert not view.tag("form")
        return metrics

    with service("partial", CANDIDATE, worker=worker, inbox=partial) as port:
        source = capture(port, HISTORY, "candidate_history.html")
        link(source, PAGE, "查看本机收件")
        label_ids = {row["attrs"].get("for") for row in source.tag("label")}
        input_ids = {row["attrs"].get("id") for row in source.tag("input")+source.tag("select")}
        assert {"close-period","close-date","close-reported-at"} <= label_ids & input_ids
        assert any(row["attrs"].get("role")=="status" and row["attrs"].get("aria-atomic")=="true"
                   for row in source.tag("p"))
        assert day_week(port) == unchanged
        script = request(port, "/apps/web/research-close.js")[2]
        assert "report.ledger_snapshot_id" in script and "report.ledger_event_upper_seq" in script
        partial_metrics = current(port,"partial.html",5,16)
        assert request(port,PAGE,method="HEAD")[2] == ""
        refused = request(port,PAGE,method="POST")
        assert refused[0] == 405 and refused[1]["Allow"] == "GET, HEAD"
        assert request(port,PAGE,headers={"Host":"localhost"})[0] == 400
        assert request(port,PAGE,query={"send":"1"})[0] == 400
    with service("reopen_partial", CANDIDATE, worker=worker, inbox=partial) as port:
        assert current(port, "partial_reopened.html", 5, 16) == partial_metrics
        assert (output/"partial.html").read_bytes() == (output/"partial_reopened.html").read_bytes()
    with service("reopen_complete", CANDIDATE, worker=final_worker, inbox=full) as port:
        complete_metrics = current(port,"complete.html",21,0)
    with service("unconfigured", CANDIDATE) as port:
        _, _, body = request(port, PAGE)
        dom = Semantics(body)
        assert any("尚未配置" in row["text"] for row in dom.tag("p") if row["attrs"].get("role")=="status")
        assert "本机已送达" not in body
    with service("bad_inbox", CANDIDATE, worker=worker, inbox=tampered) as port:
        code, _, body = request(port,PAGE)
        assert code==409 and "校验未通过" in body and "本机已送达" not in body
    other = (HERE.parent/"wave17/moderator_canonical/worker_mirror/05_数据与运行支撑/项目地图"
             "/V1.2并行分派/execution/wave15/case/worker_state/worker.sqlite3")
    with service("mismatched_worker", CANDIDATE, worker=other, inbox=partial) as port:
        code, _, body = request(port,PAGE)
        assert code == 409 and "校验未通过" in body and "本机已送达" not in body
    with service("not_readable", CANDIDATE, worker=worker, inbox=output/"missing.sqlite3") as port:
        code, _, body = request(port,PAGE)
        assert code==503 and "暂时不可读" in body and "本机已送达" not in body
    assert inputs == {p: sha256(Path(p).read_bytes()).hexdigest() for p in inputs}

    write(output/"verification.json", {"status":"PASS","commands":commands,"requests":requests,
                                      "sources_sha256_before_and_after":inputs,"day_week":unchanged,
                                      "partial":partial_metrics,"complete":complete_metrics,
                                      "semantic_html_checks":"label associations, live status, labeled links, column scopes, semantic delivery times"})


if __name__ == "__main__":
    out = Path(sys.argv[1]).resolve()
    assert out.parent == HERE
    verify(out)
