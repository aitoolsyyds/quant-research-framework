"""Reconcile issuer Item 2.01 leads with all historical cutoffs, independent of rank or outcome."""
from pathlib import Path
from center import M,guard,sha,read,write,check,external_output_lock
from gap_clock_v321 import PANEL,LINKS,BOUND
from trial_v32 import bind,record
from normalize import connect
import sys
from qualified_windows_v321 import BASE,H
from terminal_docs_v32 import verify_doc,RAW,fetch
from filing_history import clean
from trial_v32 import task_check
import re,time

def locate(db,pins):
    task_check()
    for path,digest in [(PANEL,BOUND[PANEL]),(LINKS,BOUND[LINKS]),(H,'193f80f99501dcde259926dbedd02b40c99823c69443327222814954c06fdab8')]:
        bind(path,digest,pins)
        check(not read(path)['returns_read'],'sealed')
    for name in ['表单核对','证券末日']:
        k=name+'.parquet'
        db.read_parquet(bind(LINKS.parent/k,read(LINKS)['files'][k],pins)).create_view(name)
    db.execute("set timezone='America/New_York'")
    for n in ['每日','月末']:
        paths=[]
        for y,h in read(H)['parts'].items():
            p=BASE/y/'核对.json'
            bind(p,h,pins)
            k=n+'诊断.parquet'
            paths.append(bind(p.parent/k,read(p)['files'][k],pins))
        db.read_parquet(paths).create_view('base'+n)
        db.read_parquet([bind(PANEL.parent/k,h,pins) for k,h in read(PANEL)['files'].items() if k.endswith(n+'.parquet')]).create_view('rank'+n)
    q=db.execute
    q("""create temp table allkeys as select freq,d,b.sid,b.ticker_hint,cutoff,asof_day,up_rank is not null scored
          from base每日 b join rank每日 using(sid,d)
          union all select freq,d,b.sid,b.ticker_hint,cutoff,asof_day,m_rank is not null or g_rank is not null
          from base月末 b join rank月末 using(sid,d)""")
    check(q('select count(*) from allkeys').fetchall()==[(7612689,)],'coverage')
    q("""create temp table pending as select f.sid,f.cik,t.ticker,f.acc,f.doc,f.accepted,f.items,f.last_d,
          count(*) n,countif(a.scored) scored,min(a.d) first_d,max(a.d) final_d
          from 表单核对 f join 证券末日 t using(sid,last_d,cik)
          join allkeys a on a.sid='SHARADAR:'||f.sid and a.ticker_hint=t.ticker and f.accepted::timestamptz<=a.cutoff
          where f.vintage='BOTH' and f.deal group by all""")
    return q('select * from pending order by acc').fetchall()

CODE=Path(__file__).resolve()
OUT=PANEL.parent/('事件截止-'+sha(CODE)[:12])
PROOF=OUT/'原件.json'


def main(db,network):
    guard(OUT,3<<30)
    pins={}
    candidates=locate(db,pins)
    check(len(candidates)==128,'index')
    OUT.mkdir(exist_ok=True)
    files={}
    for sid,cik,ticker,acc,doc,ts,items,d,n,m,start,end in candidates:
        check(re.fullmatch(r'\d{10}-\d{2}-\d{6}',acc) and re.fullmatch(r'[\w.-]+\.(htm|txt)',doc),'path')
        rel=str(int(cik))+'/'+acc.replace('-','')+'/'+doc
        f=RAW/rel
        if not f.exists() and network:
            guard(f,3<<30)
            check(not f.with_suffix('.part').exists() and not f.with_suffix(f.suffix+'.json').exists(),'unfinished')
            try:fetch(rel)
            except Exception as exc:
                failure=dict(name=rel,code=getattr(exc,'code',None),kind=type(exc).__name__,after=getattr(exc,'headers',{}).get('Retry-After'))
                write(OUT/('取件异常-'+str(time.time_ns())+'.json'),failure)
                print(failure,flush=True)
                if failure['code'] in (403,429) or failure['after']:break
                continue
        if f.exists():
            files.setdefault(acc,dict(relative=rel,**verify_doc(rel)))
            check(files[acc]['relative']==rel,'duplicate')
            files[acc].setdefault('matches',[]).append([sid,ticker,ts,start,end,n,m])
        if len(files)%10==0:print(len(files),flush=True)
    check(sum(len(v['matches']) for v in files.values())==len(candidates),'unverified')
    doc=dict(code=sha(CODE),pins=pins,filings=files,formal=False,returns_read=False,labels_released=False,
        scope='基于原有末日附近申报窗口和两版一致的申报号，检索截止前已受理的 2.01。匹配全期原池，不依赖名次和后续收益。尚未判定交易实质、有效日、时点可用或实际收款。')
    if not PROOF.exists():write(PROOF,doc)
    check(read(PROOF)==doc,'receipt')
    record('05',PROOF)
    print(PROOF,sha(PROOF),len(files))

if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'),external_output_lock(M/'SEC新增历史包.lock'),connect() as db:
        main(db,sys.argv[1:]==['--fetch'])
