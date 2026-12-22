"""Windows MVP isolated portal. No broker, scheduling, account or ledger."""
from pathlib import Path
import re, csv, hashlib, io, json, sys, threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer as HTTPServer
from zoneinfo import ZoneInfo

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
OS = ROOT.parents[1] / 'project/Investment_OS_2.0'
sys.path.insert(0, str(OS))
from domains.portal.research_watch_v3 import BOARDS

import attempts, decision_clock, issuer_review, current_windows, comparison, gap_review, historical, read_guard, risk_receipt, main_route, holding_store, freshness, personal, coverage02, filing, journal, receipt, availability, versions

ARCHIVE = ROOT / '因子历史库/研究与榜单/V3.2试排'
PINS = {
 'long': ('2026-11-30-long-9d73240b6fb5','9d73240b6fb5547a8caf5a870eed8e36e5beaded30070da9fe7dba3cca3ed79d'),
 'short': ('2026-12-15-short-6aeface4bfc1','6aeface4bfc1bab8c4ba2bd9e3f5179d862bc854a3311b4553b47360f19dd524')}
NY = ZoneInfo('America/New_York')
def digest(data):
    return hashlib.sha256(data).hexdigest()

def program_now():
    return {name:digest((HERE/name).read_bytes()) for name in ['attempts.py','portal.py','index.html','journal.py','rules.py','historical.py','universe.py','historical_risk.py','issuer_review.py','share_units.py','gap_review.py','audit_b04.py','comparison.py','demo.py','continuity.py','clocks.py','isolated_update.py','recovery_plan.py','recovery_drill.py','receipt.py','availability.py','versions.py','audit02.py','01-release-contract.md','revision.py','filing.py','risk_window.py','risk_receipt.py','read_guard.py','audit_risk02.py','coverage02.py','formula.py','freshness.py','current_windows.py','decision_clock.py','extension_review.py','session_review.py','holding_store.py','holding_review.py','main_route.py','selection_entry.js','personal.py','audit_personal.py','rules-v3.md']}

PROGRAM=program_now()

def checked(path, pin):
    if path.resolve()!=path or path.stat().st_dev!=ROOT.stat().st_dev:
        raise ValueError('路径或设备改变')
    read_guard.mark(path,path.stat())
    data=path.read_bytes()
    if digest(data)!=pin:
        raise ValueError('原件摘要改变')
    return data

def diagnostic(line, root=ARCHIVE):
    folder,pin=PINS[line]
    base=root/folder
    meta=json.loads(checked(base/'manifest.json',pin))
    def read(name):
        return list(csv.DictReader(io.StringIO(checked(base/name,meta['files'][name]).decode('utf-8-sig'))))
    inputs=read('输入明细.csv')
    keys={r['永久ID']:r['代码'] for r in inputs}
    n=meta['pool']
    if len(keys)!=n or len(inputs)!=n or meta['line']!=line or meta['grade']!='C':
        raise ValueError('快照范围不符')
    boards=[]
    for variant,title in BOARDS[line].items():
        full=read(variant+'.csv')
        top=read(variant+'-Top20.csv')
        info=meta['boards'][variant]
        scored=[r for r in full if r['名次']]
        if (len(full)!=n or {r['永久ID']:r['代码'] for r in full}!=keys
            or len(scored)!=info['scored'] or top!=scored[:20]
            or [r['代码'] for r in top]!=info['top']
            or any(r['名次']!=str(i) or r['信号日']!=meta['signal'] for i,r in enumerate(scored,1))):
            raise ValueError('名单归属或排名不符')
        boards.append(dict(name=title,scored=len(scored),missing=n-len(scored)))
    return dict(version=pin,pool=n,boards=boards,observation=meta['signal'],stage=meta['stage'],
                cutoff=datetime.fromisoformat(meta['cutoff']).astimezone(NY).isoformat(),
                status='historical_only',grade='C',current=False)

def last_contact(previous, event):
    observed=dict(previous)
    incoming=event.get('incoming',{})
    for line in incoming.get('lines',{}):
        observed[line]=dict(checked=event['checked'],batch_id=incoming['batch_id'],sha256=incoming['sha256'])
    return observed

def changes(previous, incoming):
    changes={}
    for line in PINS:
        old=previous.get('lines',{}).get(line)
        new=incoming.get('lines',{}).get(line)
        if not new:
            changes[line]='isolated' if old else 'unavailable'
        elif not old:
            changes[line]='restored' if previous else 'received'
        elif (previous.get('line_keys',{}).get(line) and previous['line_keys'][line]==incoming.get('line_keys',{}).get(line)):
            changes[line]='unchanged'
        elif previous['sha256']!=incoming['sha256']:
            changes[line]='revised'
        else:
            changes[line]='unchanged'
    return changes

class Reader:
    def __init__(self,load=diagnostic,persist=False):
        self.source_cache={}
        self.load=load
        self.history={}
        self.lock=threading.Lock()
        self.last={}
        self.persist=persist
        self.previous={}
        self.contacts={}
        if persist:
            archive_dir=versions.area()
            for event in journal.history():
                if event['trigger']!='manual' or versions.verify(event,archive_dir)!='verified':continue
                self.previous=event.get('incoming',{})
                self.contacts=last_contact(self.contacts,event)
                for line,v in event['lines'].items():
                    if v['ok']:
                        self.last[line]=v['last']
                        self.history[v['archive']['version']]=v['archive']
    def refresh(self,trigger='manual',slot=None,prior=None,request_id=None,entry=None,origin=None):
        with self.lock, receipt.shared(),read_guard.capture():
            incoming=receipt.read(review=receipt.verified)
            lines={}
            history,last=dict(self.history),dict(self.last)
            stamp=datetime.now(timezone.utc).isoformat()
            for line in PINS:
                try:
                    item=self.load(line)
                    key=item['version']
                    history.setdefault(key,item)
                    last[line]=dict(version=key,checked=stamp)
                    lines[line]=dict(ok=True,archive=item)
                except (OSError,ValueError,KeyError,IndexError,csv.Error) as e:
                    lines[line]=dict(ok=False,error='缺件或设备不可用' if isinstance(e,OSError) else '来源校验失败')
                lines[line]['last']=last.get(line)
            if incoming.get('lines') and receipt.read(review=receipt.verified)!=incoming:
                incoming=receipt.blocked('changed')
            status=['failed','partial','verified'][sum(v['ok'] for v in lines.values())]
            code=dict(PROGRAM)
            if program_now()!=code:raise OSError('已运行的版本与磁盘不一致，请重启服务')
            detail=coverage02.read(incoming,self.source_cache) if trigger=='manual' else dict(state='manual_only')
            sec,reports=filing.read() if trigger=='manual' else (dict(state='manual_only'),[])
            local_scope,local_rows=personal.read(detail,sec,self.source_cache)
            fresh=freshness.read(self.source_cache) if trigger=="manual" else dict(state="manual_only")
            if fresh.get('state')=='historical_receipt':
                fresh['windows']=current_windows.read(local_scope,fresh,self.source_cache)
            risk_status=risk_receipt.read(local_scope,self.source_cache)
            methods=comparison.read() if trigger in ('manual','offline_export') else {}
            gaps=gap_review.read(local_scope,self.source_cache) if trigger=='manual' else {}
            issuer=issuer_review.manual(self.source_cache) if trigger=='manual' else {}
            research=historical.manual() if trigger=='manual' else {}
            research_meta=historical.metadata(research)
            # Use the time after input inspection. Keep the original audit start time in checked.
            finished=datetime.now(timezone.utc).isoformat()
            planned=decision_clock.read(finished,fresh) if trigger=='manual' else {}
            task=digest(json.dumps([PINS,code,trigger,slot,incoming,sec,detail,local_scope,fresh,risk_status,research_meta,methods,gaps,issuer,planned],sort_keys=True).encode())
            if request_id:
                attempts.record_task(request_id,task)
            if (prior and trigger=='isolated_timer' and prior.get('slot')==slot
                and prior.get('task')==task and prior['status']==status=='verified'
                and incoming['state']=='diagnostic' and prior['incoming']==incoming
                and versions.verify(prior,versions.area())=='verified'
                and all(prior['lines'][k].get('archive')==lines[k].get('archive') for k in PINS)):
                read_guard.verify()
                return dict(**prior,reports=reports,reused=True,rechecked=stamp,current='unavailable',candidates=[],
                            hold='pending',versions=list(self.history))
            event=dict(issuer_digest=digest(versions.encode(issuer)),methods_digest=digest(versions.encode(methods)),gap_digest=digest(versions.encode(gaps)),research_meta=research_meta,risk_review=risk_status,freshness=fresh,personal=local_scope,coverage=detail,sec=sec,incoming=incoming,slot=slot,task=task,checked=stamp,trigger=trigger,status=status,lines=lines,code=code)
            if trigger=='manual':
                event.update(calendar_plan=planned,calendar_checked=finished)
            if request_id:event.update(request_id=request_id,entry=entry,from_request=origin)
            event['release_changes']=changes(self.previous,incoming)
            event['last_diagnostic']=last_contact(self.contacts,event)
            event['release_state']=incoming['state']
            event['availability']=availability.describe(incoming,event['last_diagnostic'])
            read_guard.verify()
            if self.persist:
                event['version_key']=versions.seal(event)
            response=dict(**event,issuer=issuer,methods=methods,gaps=gaps,research=research,reports=reports,archive_checks=local_rows,
                          current='unavailable',candidates=[],hold='pending',versions=list(history))
            if self.persist:
                if trigger=='manual':
                    event['display_digest']=response['display_digest']=versions.display_digest(response)
                journal.save(event)
            self.previous,self.contacts=incoming,event['last_diagnostic']
            self.history,self.last=history,last
            return response

def public_history():
    # Do not re-expose withdrawn payloads via the audit log.
    records=[]
    folder=versions.area()
    for event in journal.history():
        if event['trigger']!='manual':continue
        event['integrity']=versions.verify(event,folder)
        if event['integrity']=='verified':
            event['audit']=versions.metadata(event)
        if 'incoming' in event:
            event['incoming']={k:v for k,v in event['incoming'].items() if k in ('batch_id','sha256','state','review_sha256')}
        event.pop('availability',None)
        event.pop('coverage',None)
        event.pop('personal',None)
        event.pop('freshness',None)
        event.pop('risk_review',None)
        records.append(event)
    return records

reader=Reader(persist=True)
class Handler(BaseHTTPRequestHandler):
    timeout=5
    do_POST=holding_store.handle
    def log_message(self,*args): pass
    def do_GET(self):
        if self.headers.get('Host') not in ('localhost:'+str(self.server.server_port),'127.0.0.1:'+str(self.server.server_port)):
            return self.send_error(403)
        key=self.headers.get('X-MVP-Request')
        entry='selection' if self.path=='/api/portal/selection' else 'desk'
        origins=self.headers.get_all('X-MVP-From') or []
        if len(origins)>1 or (origins and not key):return self.send_error(400)
        source=attempts.Manual(reader,key,entry,self.headers.get('X-MVP-From')) if key is not None else reader
        if self.path.startswith('/request/') and self.headers.get('X-MVP')=='1':
            try:body=json.dumps(attempts.lookup(self.path[9:])).encode()
            except (OSError,ValueError,KeyError):return self.send_error(503)
            mime='application/json'
        elif self.path.startswith(('/apps/','/api/')):
            try:mime,body=main_route.dispatch(self,source)
            except (OSError,ValueError,KeyError):return self.send_error(404)
        elif self.path=='/' or re.fullmatch(r'/[?]from=[a-f0-9]{32}',self.path):
            body=(HERE/'index.html').read_bytes()
            mime='text/html'
        elif self.path=='/refresh' and self.headers.get('X-MVP')=='1':
            try:
                body=json.dumps(source.refresh()).encode()
            except (OSError,ValueError):
                return self.send_error(503)
            mime='application/json'
        elif self.path.startswith('/example/') and self.headers.get('X-MVP')=='1':
            from demo import example, RULES
            parts=self.path.split('/')
            if len(parts)!=4 or parts[2] not in RULES or parts[3] not in ('normal','risk_gap','missing','empty','withdraw','changed','expired','late','ineligible'):
                return self.send_error(404)
            body=json.dumps(example(*parts[2:])).encode()
            mime='application/json'
        elif self.path=='/history' and self.headers.get('X-MVP')=='1':
            try:
                body=json.dumps(public_history()).encode()
            except (OSError, ValueError):
                return self.send_error(503)
            mime='application/json'
        else:
            return self.send_error(404)
        self.send_response(200)
        self.send_header('Content-Type',mime+'; charset=utf-8')
        self.send_header('Content-Length',str(len(body)))
        self.send_header('Cache-Control','no-store')
        self.send_header('Content-Security-Policy',"default-src 'none'; style-src 'self' 'unsafe-inline'; script-src 'self' 'unsafe-inline'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'")
        self.end_headers()
        self.wfile.write(body)

if __name__=='__main__':
    with HTTPServer(('127.0.0.1',8769),Handler) as server:
        print('http://127.0.0.1:8769'+main_route.ROUTE,flush=True)
        server.serve_forever()
