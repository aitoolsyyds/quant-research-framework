"""04. Opening evidence only. No paired price outputs, labels, corrections or retrospective eligibility."""
from collections import Counter,defaultdict
from datetime import datetime
from fractions import Fraction as R
from pathlib import Path
from tempfile import TemporaryDirectory
from itertools import groupby
import hashlib
from center import M,sha,read,write,check,external_output_lock,guard
from trial_v32 import task_check,bind,record,csvfile
from normalize import connect
from verify_outcome_scope_v321 import AUDIT as REVIEW
from outcome_scope_v321 import REPORT as GRID,OUT as BASE
from research_price_scale import E,TEST,EVENTS,REPLAY,K
from research_split_events import RAW,F
from label_evidence_v32 import STOCK,TICK,EVENTS as ACTIONS
from terminal_traces_v32 import FILES
from primary_venue_v321 import REPORT as PREVIOUS
from event_history import tape
from verify_volume_venue_v321 import read_day
CODE=Path(__file__).resolve()
OUT=BASE/('开盘同日核验-'+sha(CODE)[:12])
REPORT=OUT/'差异.json'
FIXED={REVIEW:'a11d331d8b0354ec08fcb805d7371c1efab42fad7eabb4c6f6ff1a7bc6dcf675',
 GRID:'e90824581b19a4a2e4df361bcf7b50034626a494473386802ed1aba8c09c1735',
 EVENTS:'4bfbdb0ead6cad07248a9e6e0ee12033c6389d96cf1d6caecc82bad03b9217bc',
 REPLAY:'da4c224a57b95d4a46e00f90c2da7d5718d60897c26c1e52d9381e245991e5cc',
 STOCK:'f5a30a16338de64b929a8ecfc358e31718eefc1d717df9988c28c1efee884a4f',
 ACTIONS:'d4184d8abd3130fde7c8c1819a6ce83362acc8c5a90cf829c20d91cef5f52254',
 TICK:'0398de923d6f3f23c590157d9543f3a8d59e288bfd178d336db27c4df8239fd8',
 FILES/'区间.json':'7dce17909be5b07293b6ab1766b9ba027c1f7146ddb389e99cc800a9665f7bde',
 K/'规则与范围.json':'1f5b928b10f41c141b83c063aa6f4822fd1cf7bdee61ec94904b5bc6d3932d49',
 K/'raw.json':'6a25754a3e45f11454b16fd1af9b151d215c59ddce19b4c97717abff7ad34f34',
 K/'split.json':'d595d5a1054c649afd41a637aa633418594618c5099623747dfb5a0a56dcc2a2',
 F/'stocks.json':'e34077c430cad434dcd4d6de46ebc3d085691477a5daa6baa19ff54eb1d8ae38'}
def setup(db):
    task_check()
    pins={}
    for p,h in FIXED.items():bind(p,h,pins)
    check(not read(GRID)['returns_read'] and not read(REVIEW)['labels_released'],'sealed')
    def item(m,n):return bind(m.parent/n,read(m)['files'][n],pins)
    for p,n,v in [(EVENTS,'日线诊断','diag'),(EVENTS,'事件序列','ev'),(REPLAY,'事件敏感性','sens'),
                  (FILES/'区间.json','periods','periods'),(GRID,'逐股例外','src0')]:
        db.read_parquet(item(p,n+'.parquet')).create_view(v)
    for m,v in [(STOCK,'prices'),(TICK,'tick'),(ACTIONS,'actions')]:
        files=[bind(Path(k),h,pins) for k,h in read(m)['files'].items() if m!=STOCK or any('year='+str(y)+'/' in k for y in range(2015,2027))]
        db.read_parquet(files,hive_partitioning=False).create_view(v)
    db.read_csv(item(GRID,'主期限合并核对.csv')).create_view('work')
    for mode in ['raw','split']:
        db.read_parquet(bind(K/(mode+'.parquet'),read(K/(mode+'.json'))['sha256'],pins)).create_view(mode+'_ref')
    q=db.execute
    q("""create temp table days as with ref as (
select sid,ver,signal_day,horizon,reason,least(r1,r2,r3)<=20 lead20,dt,kind
from src0, lateral(values('entry',t1,p1),('exit',t2,p2)) t(kind,dt,cmp) where cmp=3)
select sid,dt,count(*) links,bool_or(lead20) any_top,bool_or(reason='IN_PERIOD' and horizon=1 and ver!='原年季混合') main,
bool_or(reason='IN_PERIOD' and horizon=1 and ver!='原年季混合' and lead20) leaders from ref group by all""")
    check(q("select count(*),count(distinct sid),sum(links),countif(any_top),countif(main),countif(leaders) from days").fetchall()==[(21165,2039,140408,2633,13436,808)],'calendar scope')
    check(not q("""select 1 from days full join (select * from work where cmp=3) w using(sid,dt)
       where coalesce(main,false) is distinct from (w.cmp is not null) or (main and leaders is distinct from w.in_top) limit 1""").fetchall(),'primary membership')
    q("""create temp table links as select x.*,s.ticker,p.symbol_hint,p.exchange_hint,p.valid_from,p.valid_to
        from days x join tick s on sid=permaticker::int and "table"='stocks' left join periods p on p.security_id='SHARADAR:'||sid
         and x.dt::varchar between valid_from and valid_to""")
    q("""create temp table keys0 as select sid,dt,ticker,links,any_top,main,leaders,count(symbol_hint) periods_n,
       string_agg(distinct symbol_hint,'|' order by symbol_hint) symbols,string_agg(distinct coalesce(nullif(exchange_hint,''),'待核'),'|' order by coalesce(nullif(exchange_hint,''),'待核')) venues
       from links group by all""")
    q("""create temp table checks as select k.*,s.open op,s.high hi,s.low lo,s.close cl,s.closeunadj orig,s.volume vol,
       a.ordinal split_row,b.ordinal raw_row,a.flags af,b.flags bf,diag.large_bits,diag.residual,diag.basis,diag.identity_hint
       from keys0 k join prices s on k.ticker=s.ticker and k.dt::varchar=s.date
       join split_ref a on a.ticker=k.ticker and a.date=s.date join raw_ref b on b.ticker=k.ticker and b.date=s.date
       left join diag on k.sid=diag.id and k.dt::varchar=diag.d and k.ticker=diag.ticker""")
    check(q("""select count(*),count(distinct (sid,dt)),countif(af&15<>0),count(large_bits),countif(periods_n>1)
     from checks""").fetchall()==[(21165,21165,0,20429,8)],'daily joins')
    check(not q("""select 1 from ev e left join actions a on e.ticker=a.ticker and e.event_day=a.date and a.action='split'
      where a.ticker is null or e.factor::decimal(35,15)<>a.value::decimal(35,15) limit 1""").fetchall(),'D007')
    return pins
def within(x,y):return abs(x-y)*100<=abs(y)
def mask(a,b):return sum(1<<i for i,(x,y) in enumerate(zip(a,b,strict=True)) if not within(x,y))
def extract(lines,n,d):
    day,*v=lines[n-1].decode('ascii').split(',')
    mm,dd,yy=day.split('/')
    check(d==f'{yy}-{int(mm):02d}-{int(dd):02d}' and len(v)==5,'day/ordinal')
    return list(map(R,v[:4]))
def analyze(db,pins,td):
    q=db.execute
    steps=defaultdict(list)
    for s,d,st,f,six in q("""select ticker,event_day,step,factor,six_days from ev join sens using(ticker,event_day,step)
         order by ticker,event_day""").fetchall():steps[s].append((d,st,R(f),six))
    check(sum(map(len,steps.values()))==13438,'events')
    catalog=read(K/'规则与范围.json')['sources']
    rows=[]
    def original(s,mode):
        p=(RAW.parent/mode/(s+'.csv')).resolve()
        h=catalog[mode][s]
        raw=p.read_bytes()
        check(p.is_relative_to((RAW.parent/mode).resolve()) and len(raw)==h['bytes'] and hashlib.sha256(raw).hexdigest()==h['sha256'],'raw file')
        pins[str(p)]=h['sha256']
        return raw.splitlines()
    targets=q('select * from checks order by ticker,dt').fetchall()
    for t,batch in groupby(targets,lambda r:r[2]):
        sp=original(t,'split')
        raw=original(t,'raw')
        for rec in batch:
            sid,day,s,n,top,primary,front,nvenues,labels,markets,*rest=rec
            op,hi,lo,cl,orig,vol,a,b,af,bf,prior,resid,basis,ident=rest
            d=str(day)
            x=list(map(R,(op,hi,lo,cl)))
            y=extract(sp,a,d)
            z=extract(raw,b,d)
            flags=mask(x,y)
            check(flags&1 and (flags==prior if d<'2026' else prior is None),'source risk bit')
            later=[r for r in steps[t] if r[0]>d]
            scale=R(1)
            nominal=R(1)
            stable=True
            complete=True
            altered=0
            for dt,step,f,six in later:
                nominal*=f
                if step=='DIFFERENT_STEP':
                    scale*=f
                    altered+=1
                complete &= step in ('SAME_STEP','DIFFERENT_STEP')
                stable &= step==six
            adjusted=mask([v*scale for v in x],y) if complete else None
            if prior is not None:
                check((basis=='INCOMPLETE_CHAIN')==(not complete) and (basis=='SPLIT_BASIS')==(complete and altered>0),'upstream events')
                check(resid==(adjusted if complete and altered else None),'prior adjustment')
            ok=not (bf&15) and all(v>0 for v in z)
            same=mask([v*nominal for v in x],z) if ok else None
            close_ok=R(orig)>0 and abs(x[3]*nominal-R(orig))<=R(1,2000)*(1+nominal)+abs(R(orig))*R(1,10**12)
            exact=ok and x[0]*nominal==z[0]
            if not complete:state='事件链未确认'
            elif altered and not (adjusted&1):state='拆股倍率可解释' if stable else '倍率相符但事件待核'
            elif flags==1:state='仅开盘价差异超限'
            else:state='多项价格差异超限'
            id_status='市场切换日' if nvenues>1 else '历史代码不同' if labels!=t else '场外或其他交易所线索' if markets not in ('NASDAQ','待核') else '仅代码一致'
            rows.append([sid,s,d,n,top,primary,front,nvenues,labels,markets,id_status,a,b,ident or '未分类',flags,adjusted,same,exact,close_ok,
                  R(vol)==0,bool(af&16),bool(bf&16),len(later),altered,complete,stable,
                  '|'.join(r[0] for r in later),state])
    columns='sid ticker dt links any_top main leaders periods_n symbols venues identity_hint split_row raw_row prior_hint differences residual raw_residual open_exact raw_close_screen primary_zero split_zero raw_zero n_events adjusted_events chain_complete six_day_agrees event_dates diagnosis'.split()
    check(len(rows)==21165 and all(len(r)==len(columns) for r in rows),'probe')
    csvfile(td/'逐日归因.csv',[columns]+rows)
    db.read_csv(str(td/'逐日归因.csv'),header=True).create_view('out0')
    check(q("select count(*),count(distinct(sid,dt)),sum(links),countif(leaders) from out0").fetchall()==[(21165,21165,140408,808)],'csv')
    q("copy (select * from out0 where leaders order by ticker,dt) to ? (format csv,header)",[str(td/'前20开盘差异.csv')])
    return {key:dict(Counter(r[-1] for r in rows if i is None or r[i])) for key,i in [('all',None),('main',5),('leaders',6)]}
def dskx(db,pins,td):
    q=db.execute
    bind(PREVIOUS,"330b18b606c3ae4de992bb6e9987f81f0283b53868d9e91aeb9a45abb6405bd7",pins)
    n="主期限前20证券日.csv"
    db.read_csv(bind(PREVIOUS.parent/n,read(PREVIOUS)["files"][n],pins)).create_view("prior0")
    check(q("""select sid,dt::varchar from work anti join prior0 on sid=永久编号 and dt=日期 where in_top and zero0 order by dt""").fetchall()==[(124217,'2016-05-02'),(124217,'2016-06-01')],'DSKX')
    rows=['代码 日期 报送设施 行数 同码记录 原件'.split()]
    for d in ['2016-05-02','2016-06-01']:
        for feed in ['FNSQ','FORF']:
            data,x=tape(d,feed,[0])
            p=Path(data['source']['path'])
            a,b=read_day(p,['DSKX'])
            check('DSKX' not in x and not b,'DSKX result')
            bind(p,a[0],pins)
            bind(p.with_suffix('.json'),a[1],pins)
            rows.append(['DSKX',d,feed,a[3],'未见，不能证明未成交',data['source']['url']])
    csvfile(td/'DSKX补充.csv',rows)
if __name__=='__main__':
    guard(OUT,4<<30)
    with external_output_lock(M/'V3.2.lock'),connect() as db,TemporaryDirectory(dir=BASE) as tmp:
        td=Path(tmp)
        pins=setup(db)
        dskx(db,pins,td)
        counts=analyze(db,pins,td)
        doc=dict(code=sha(CODE),pins=pins,files={p.name:sha(p) for p in td.iterdir()},counts=counts,formal=False,returns_read=False,labels_released=0,applied=0,
          scope='只比对同日证券的价格口径。事后公司行动仅用于解释，不能反填到决策时点。原始报价与等级未改。参照同码、请求参数、收盘复原均不证明开盘为实际成交。位掩码 1 开盘、2 高、4 低、8 收盘，阈值按参照价绝对差严格大于1%。')
        write(td/REPORT.name,doc)
        if not OUT.exists():td.rename(OUT)
        check(read(REPORT)==doc and all(sha(OUT/n)==h for n,h in doc['files'].items()),'replay')
        record('04',REPORT)
        print(REPORT,sha(REPORT),counts)
