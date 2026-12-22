"""04 only. CIK-specific SEC materials for fixed primary-horizon top-20 coverage exceptions."""
from pathlib import Path
from collections import defaultdict
from datetime import date
from zipfile import ZipFile
import argparse,csv,time,re
from center import M,sha,check,read,guard,external_output_lock,now
from normalize import connect
from trial_v32 import task_check,bind
from evidence import save_new
from sec_snapshot import PACKAGE,RECEIPT,verify
from settlement_index_check import filings
from terminal_links_v32 import REPORT as LINKS
from terminal_docs_v32 import RAW,verify_doc,fetch
from verify_endpoint_queue_v321 import AUDIT as EVENTS
CODE=Path(__file__).resolve()
BASE=EVENTS.parent/('前列原件-'+sha(CODE)[:12])
QUEUE=BASE/'定位.json'
PROOF=BASE/'取件.json'
def locate():
    task_check()
    pins={}
    for p,h in [(EVENTS,'e96df495bd0f0fab649dc5f9d53dd2b2d80fef57c3e1ce26685d60396cbe48c8'),
                 (LINKS,'c931d7ea024e6db8b7336aa8d768935beec535066c76640d96981d1cdc12bfe9')]:bind(p,h,pins)
    check(verify()=='1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0','SEC archive')
    pins[str(RECEIPT)]=sha(RECEIPT)
    pins[str(PACKAGE)]=read(RECEIPT)['digest']
    def src(p,n):return bind(p.parent/n,read(p)['files'][n],pins)
    with connect() as db:
        q=db.execute
        db.read_parquet(src(LINKS,'证券末日.parquet')).create_view('issuers')
        q("create temp table gaps as select * from read_csv_auto(?,header=true) where least(r1,r2,r3)<=20",[src(EVENTS,'逐窗事件.csv')])
        q("""create temp table focus as select sid,ticker,cik,last_d,ver,signal_day,t1,t2,first_event,last_event
            from gaps left join issuers using(sid) where ticker=ticker_hint and last_d=first_event""")
        check(q('select count(*),count(distinct sid),count(distinct cik),count(distinct(sid,signal_day)) from focus').fetchall()==[(141,104,104,133)],'mapping')
        targets=q("select distinct sid,ticker,cik,last_d from focus order by sid").fetchall()
    work=[]
    scope={}
    with ZipFile(PACKAGE) as z:
        for sid,s,cik,d in targets:
            picked=[]
            for a,form,it,day,period,accepted,doc,num in filings(z,cik,'8-K'):
                delta=(date.fromisoformat(day)-d).days
                if not -45<=delta<=21:continue
                if not ('3.01' in it or '1.03' in it or ('2.01' in it and -10<=delta) or
                        (s in ('HSNI','DOTA','MMDM','DGLT','INOW') and -3<=delta<=4)):continue
                check(re.fullmatch(r'[\w.-]+\.htm',doc) and re.fullmatch(r'\d{10}-\d\d-\d{6}',a),'primary '+doc)
                rel=str(int(cik))+'/'+a.replace('-','')+'/'+doc
                picked.append(dict(sid=sid,ticker=s,cik=cik,last=str(d),acc=a,filed=day,accepted=accepted,form=form,items=it,file_number=num,path=rel))
            work.extend(picked)
            scope[s]=dict(cik=cik,sid=sid,day=str(d),references=len(picked))
    check(len(set(r['path'] for r in work))==len(work),'duplicates')
    return dict(program=sha(CODE),pins=pins,scope=scope,filings=work,formal=False,returns_read=False,
        policy='主期限前列缺键按永久号、末日、代码、CIK 核对。末日前45至后21日的8-K系列3.01、1.03，前10至后21日的2.01。五个无对应项的发行人查前3至后4日全部8-K。限定查申报，不以申报替代时点或结算。')
def run(online):
    guard(BASE,4<<30)
    BASE.mkdir(exist_ok=True)
    doc=locate()
    h=save_new(QUEUE,doc)
    work=doc['filings']
    print(h,len(work),sum((RAW/r['path']).exists() for r in work),[k for k,v in doc['scope'].items() if not v['references']],flush=True)
    records={}
    for row in work:
        rel=row['path']
        f=RAW/rel
        if not f.exists():
            if not online:continue
            guard(f,4<<30)
            check(not f.with_suffix('.part').exists() and not f.with_suffix('.htm.json').exists(),'partial')
            try:
                time.sleep(.65)
                fetch(rel)
            except Exception as e:
                save_new(BASE/('异常-'+str(time.time_ns())+'.json'),dict(path=rel,at=now(),kind=type(e).__name__,status=getattr(e,'code',None),retry=getattr(e,'headers',{}).get('Retry-After')))
                if getattr(e,'code',None)==404:continue
                raise
            print(row['ticker'],row['filed'],flush=True)
        records[rel]=verify_doc(rel)
    if len(records)==len(work):
        print(save_new(PROOF,dict(plan=h,files=records,formal=False,returns_read=False,paid_verified=False)))
if __name__=='__main__':
    ap=argparse.ArgumentParser()
    ap.add_argument('--fetch',action='store_true')
    with external_output_lock(M/'SEC新增历史包.lock'):run(ap.parse_args().fetch)
