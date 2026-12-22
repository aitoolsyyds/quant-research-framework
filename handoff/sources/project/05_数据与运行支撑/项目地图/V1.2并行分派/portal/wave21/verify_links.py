"""Test the inbox drill-down against the two original historical sources."""
from contextlib import closing, contextmanager
from datetime import datetime, timedelta
from hashlib import sha256
from html.parser import HTMLParser
import json
from pathlib import Path
import select
import shutil
import signal
import sqlite3
import subprocess
import sys
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlencode, urlsplit
from urllib.request import Request, build_opener, ProxyHandler

HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent/"wave17"))
from verify_wave17 import PROJECT, PORTAL, OLD_MANIFEST, ENV, write

WORK=HERE.parents[1]/"execution/wave15/moderator_continuation_run_01"
INBOX=WORK/"inbox.sqlite3"
WORKER=WORK/"worker_state/worker.sqlite3"
CHECKPOINT=WORK/"worker_state/close.sqlite3"
PAGE="/apps/web/research-close-local-inbox"
CLOSE="/api/research-close"
MID="2026-12-08T12:54:20+11:00"
LATER="2026-12-08T12:54:30+11:00"
HTTP=build_opener(ProxyHandler({}))


class Links(HTMLParser):
    def __init__(self, html):
        super().__init__()
        self.links=[]
        self.label=None
        self.feed(html)
    def handle_starttag(self, tag, attrs):
        if tag=="a":
            self.label=[dict(attrs).get("href"),""]
    def handle_endtag(self,tag):
        if tag=="a" and self.label:
            self.links.append(self.label)
            self.label=None
    def handle_data(self,data):
        if self.label:
            self.label[1]+=data


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def verify(out, candidate=None):
    out.mkdir()
    commands,queries=[],[]
    sources={str(p):digest(p) for p in (INBOX,WORKER,CHECKPOINT,OLD_MANIFEST)}
    def get(port,path,query=None,method="GET",headers=None):
        target=path+("?" + urlencode(query) if query else "")
        try:
            r=HTTP.open(Request(f"http://127.0.0.1:{port}"+target,method=method,headers=headers or {}),timeout=12)
        except HTTPError as error:
            r=error
        with r:
            body=r.read()
            data=json.loads(body) if r.headers.get_content_type()=="application/json" and body else body.decode()
            queries.append({"target":target,"method":method,"code":r.status,"sha256":sha256(body).hexdigest()})
            return r.status,data

    @contextmanager
    def service(label, portal, *, worker=WORKER):
        argv=[sys.executable,"-B",str(portal/"serve.py"),"--state-dir",str(out/(label+"_state")),
              "--port","0","--research-close-source",str(OLD_MANIFEST),"--research-close-worker-db",str(worker),
              "--research-close-inbox-db",str(INBOX)]
        proc=subprocess.Popen(argv,cwd=portal,env=ENV,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        try:
            assert select.select([proc.stdout],[],[],10)[0]
            address=proc.stdout.readline()
            yield int(address.split("127.0.0.1:")[1].split("/")[0])
        finally:
            proc.terminate()
            stdout,stderr=proc.communicate(timeout=10)
            (out/(label+".log")).write_text(stdout+stderr)
            commands.append({"argv":argv,"pid":proc.pid,"exit_code":proc.returncode,"intentional_stop":proc.returncode==-signal.SIGTERM})

    def june(port):
        row={}
        for period,day in (("day","2021-06-08"),("week","2021-06-07")):
            for key,time in (("before","2026-12-07T16:07:28.595069Z"),("after","2026-12-07T16:07:28.595070Z")):
                code,result=get(port,CLOSE,{"strategy":"combined","period":period,"date":day,"reported_at":time})
                assert code==200
                row[period,key]=result
        return row

    with service("native",PORTAL) as port:
        code,html=get(port,PAGE)
        assert code==200 and "本机已送达</dt><dd>33" in html
        assert ["/apps/web/research-history#close-reports","返回日终与周汇总"] in Links(html).links
        (out/"native_inbox.html").write_text(html)
        for time in (MID,LATER):
            assert get(port,CLOSE,{"strategy":"combined","period":"week","date":"2021-11-22","reported_at":time}) == (
                404, {"error":"CLOSE_PERIOD_NOT_COVERED"})
        previous=june(port)
    if candidate is None:
        write(out/"verification.json",{"status":"EXPECTED_GAP","commands":commands,"queries":queries,
                                       "sealed_sources":sources})
        return

    run_candidate(out,candidate,service,get,june,previous)
    assert all(digest(Path(p))==h for p,h in sources.items())
    write(out/"verification.json",{"status":"PASS","commands":commands,"queries":queries,"sealed_sources":sources})


def records(path, query):
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro",uri=True)) as db:
        return db.execute(query).fetchall()


def run_candidate(out, candidate, service, get, june, previous):
    archive={}
    for body, delivered in records(INBOX, "SELECT o.body,i.delivered_at FROM outbox o JOIN inbox i USING(event_id)"):
        notice=json.loads(body)
        archive[notice["event_id"]]=(notice,delivered)
    target={notice["kind"]: (event_id, delivered) for event_id, (notice, delivered) in archive.items()
            if notice["period_key"]=="2021-11-22" and notice["period"]=="weekly"}
    late, ready=(target[k] for k in ("weekly_late","weekly_ready"))
    last=next(key for key,(row,_) in archive.items() if row["period_key"]=="2021-11-26" and row["kind"]=="session_ready")
    published={key:at for key,at in records(WORKER,"SELECT event_key,published_at FROM worker_receipts")}
    restore=published["historical-archive-restored"]
    before=(datetime.fromisoformat(restore)-timedelta(microseconds=1)).isoformat()
    first_published=published["thanksgiving-non-trading"]
    first_before=(datetime.fromisoformat(first_published)-timedelta(microseconds=1)).isoformat()
    expected=json.loads(records(CHECKPOINT,"SELECT body FROM observations WHERE week='2021-11-22' ORDER BY sequence DESC LIMIT 1")[0][0])
    ledger=expected["sessions"][-1]["last_ledger_snapshot_id"]
    report=expected["weekly"]["report_id"]
    assert ledger and report and len(expected["sessions"])==4
    pages={}

    def checked(port,event_id,at,status=True):
        code,body=get(port,PAGE,{"event_id":event_id,"reported_at":at})
        assert code==200,body
        if status:
            assert expected["strategy_id"] in body and expected["run_id"] in body and report in body
            assert "2021-11-26 13:00 EST" in body
            assert 'datetime="2021-11-26T18:00:00Z"' in body
            assert 'datetime="2021-11-26T18:15:00Z"' in body
        assert 'name="event_id" value="'+event_id+'"' in body
        assert 'label for="inbox-as-of"' in body
        assert [PAGE,"返回本机收件"] in Links(body).links
        return body

    for turn in (1,2):
        with service(f"candidate_reopen_{turn}",candidate) as port:
            _,html=get(port,PAGE)
            assert not any(text=="返回日终与周汇总" for _,text in Links(html).links)
            assert ["/apps/web/research-history#close-reports","返回历史研究绩效"] in Links(html).links
            assert "本机已送达</dt><dd>33" in html and "外部通知</dt><dd>未启用" in html
            anchors={}
            for href,text in Links(html).links:
                route=urlsplit(href)
                q=parse_qs(route.query)
                if route.path==PAGE and "event_id" in q:
                    event_id=q["event_id"][0]
                    assert q["reported_at"]==[archive[event_id][1]]
                    assert text in ("查看同源周汇总","查看同源日终")
                    anchors[event_id]=href
            assert set(anchors)==set(archive)
            for key in (late[0],ready[0],last):
                code,markup=get(port,anchors[key])
                assert code==200 and "本机历史回放" in markup
            if turn==1:
                for event_id in set(archive)-{late[0],ready[0],last}:
                    code,markup=get(port,anchors[event_id])
                    assert code==200 and archive[event_id][0]["period_key"] in markup
            left=checked(port,late[0],MID)
            assert "同源周汇总 · 2021-11-22" in left and '>逾期</p>' in left
            assert "987.98 USD" not in left and "期末净值" not in left and "本周期账本事件上界" not in left
            right=checked(port,late[0],LATER)
            assert "987.98 USD" in right and "期初净值</dt><dd>980.75 USD" in right
            assert "已就绪（已补齐）" in right and ledger in right
            assert "本周期账本事件上界</dt><dd>1" in right and "2021-11-25 Thanksgiving Day" in right
            assert checked(port,ready[0],before).count("987.98 USD")==0
            first=checked(port,ready[0],restore)
            assert "987.98 USD" in first and ledger in first
            daily=checked(port,last,LATER)
            assert "同源日终 · 2021-11-26" in daily and ledger in daily and "987.98 USD" in daily
            ancient=checked(port,late[0],first_before,False)
            assert "尚无已发布的同源检查点" in ancient and "期末净值" not in ancient and report not in ancient
            assert june(port)==previous
            for period_time in (MID,LATER):
                assert get(port,CLOSE,{"strategy":"combined","period":"week","date":"2021-11-22","reported_at":period_time})[0]==404
            assert get(port,PAGE,{"event_id":"0"*64})==(404,{"error":"CLOSE_INBOX_NOTICE_UNKNOWN"})
            assert get(port,PAGE,{"event_id":ready[0],"strategy":"combined"})==(400,{"error":"INVALID_INBOX_QUERY"})
            assert get(port,PAGE,{"event_id":ready[0],"reported_at":"2026-12-08T12:54:20"})[0]==400
            assert get(port,PAGE,{"event_id":ready[0],"reported_at":"2099-12-08T12:54:20+11:00"})[0]==400
            assert get(port,PAGE,{"event_id":ready[0]},method="POST")[0]==405
            assert get(port,PAGE,{"event_id":ready[0]},headers={"Host":"localhost"})[0]==400
            snapshots={"inbox":html,"overdue":left,"ready":right,"ready_day":daily,"first_ready":first,"before_first":ancient}
            if not pages:
                pages=snapshots
            else:
                assert pages==snapshots
    without=out/"isolated_sources"
    without.mkdir()
    w=without/"worker.sqlite3"
    shutil.copyfile(WORKER,w)
    with service("no_close_sibling",candidate,worker=w) as port:
        assert get(port,PAGE)[0]==200
        code,body=get(port,PAGE,{"event_id":ready[0]})
        assert code==503 and "987.98 USD" not in body
    corrupt=without/"close.sqlite3"
    shutil.copyfile(CHECKPOINT,corrupt)
    with corrupt.open("ab") as handle:
        handle.write(b"unsealed-test")
    with service("unsealed_checkpoint",candidate,worker=w) as port:
        code,body=get(port,PAGE,{"event_id":ready[0]})
        assert code==409 and "987.98 USD" not in body

    for label, page in pages.items():
        (out/(label+".html")).write_text(page)
    write(out/"matched_source.json",{"event_ids":{"late":late[0],"ready":ready[0],"day":last},
                                      "notice_first_local_delivery":{"late":late[1],"ready":ready[1]},
                                      "publication_first_ready_utc":restore,"as_of_user_inputs":[MID,LATER],
                                      "strategy_id":expected["strategy_id"],"source_run_id":expected["run_id"],
                                      "source_04_report_id":report,"week":expected["week"],
                                      "source_03_final_snapshot_id":ledger,
                                      "ledger_event_upper_seq":expected["weekly"]["event_upper_seq"],
                                      "amounts":{"opening":expected["weekly"]["opening_nav"],
                                                 "closing":expected["weekly"]["closing_nav"],
                                                 "fees":expected["weekly"]["fees"]}})


if __name__=="__main__":
    target=Path(sys.argv[1]).resolve()
    assert target.parent==HERE
    verify(target,Path(sys.argv[2]).resolve() if len(sys.argv)>2 else None)
