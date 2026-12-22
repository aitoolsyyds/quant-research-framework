"""Stage 04, isolated opening evidence and dated event counters. No returns, ranks or release."""
from pathlib import Path
from decimal import Decimal
from tempfile import TemporaryDirectory
import csv,hashlib
from center import M,ROOT,read,write,check,guard,sha,external_output_lock
from normalize import connect
from trial_v32 import task_check,record,TASK
from check_label_keys_v31 import PRIOR, EVENTS,REPORT as CASE,KEYS,STOCK,TICK,LAYOUT
from label_open_checks import K,C,RAW,PRICE,QUOTES
from preregister_v31 import REPORT as PROTOCOL
from research_gp_packages import persist
SCRIPT=Path(__file__).resolve()
STORE=M/'V3.2独立收益标签'
OUT=STORE/sha(SCRIPT)[:16]
REPORT=OUT/'开盘与事件时钟.json'
YEARS=[str(y) for y in range(2015,2026)]
SCOPE={
    'basis':'仅按固定版永久号和日期核对股票行情的拆股口径开盘及日成交量、Kibot同码日期对照。无独立行情不推断对错。日量和价格不证明开盘可成交，同码不证明当时身份。',
    'events':'按 D007 主代码日期分组。末日计入、首日不计入。信号日后至进入日的事件另标记（含进入日），退出日是否开盘前生效仍须逐项查证。副代码仅作线索。不推定真实权益、币种、分红再投、结算或收益。',
    'comparison':'0 参照异常，1 完全相等，2 差异不超过参照价 1%，3 超过 1%，4 缺独立参照，空表示端点无唯一行情。差异仅用于核查。',
    'isolation':'不存价格金额，不读取收益，不反写筛选条件，跨界与回顾保持隔离。'}
EVENT_TYPES={
 'div':['dividend'],
 'split':['split','adrratiosplit'],
 'end_event':['delisted','voluntarydelisting','regulatorydelisting','bankruptcyliquidation','acquisitionby','acquisitioncash',
        'acquisitionstock','acquisitionelectstock','acquisitionelectcash','mergerto','mergerfrom','spacmerger'],
 'spin':['spinoffdividend','spinoff','spunofffrom','spacunitseparation'],
 'identity_event':['listed','tickerchangeto','tickerchangefrom','exchangeto','exchangefrom','namechangeto','namechangefrom'],
 'context_event':['relation','sicchangefrom','sicchangeto','acquisitionof']}
CATEGORIES=list(EVENT_TYPES)+['other_side']
PINS={PRIOR:'4ee27573aee5883380574bd98f1fa7e6c0b8001c07deb51011e92adc1e9994fd',
 CASE:'c2d78fb7ffa7bb827b149cfe8285ef5c4ba0e12ad49f6600baa9a4414af61e80',
 PROTOCOL:'305e48525c51379b3eaf8602ad7f687234f660627789647aeec35c4f2421e1a9',
 KEYS:'9e7bc750302169a104a4af4288db91f5af4be7bc2143ca09f5813f4fc0155c23',
 LAYOUT:'9c2f3cc8e038a0ffe2b78a2539ffae8a63b16396a5f50666cb8e6141591581e2',
 STOCK:'f5a30a16338de64b929a8ecfc358e31718eefc1d717df9988c28c1efee884a4f',
 TICK:'0398de923d6f3f23c590157d9543f3a8d59e288bfd178d336db27c4df8239fd8',
 EVENTS:'d4184d8abd3130fde7c8c1819a6ce83362acc8c5a90cf829c20d91cef5f52254',
 PRICE:'3007469656676d1cb265cf2cea49d37665d84bd469e1266e0fc5d84fe480bd36',
 C/'行情交叉范围.json':'c4e60d36623940a5ab0f266552c1254fdc6163a02f5824497bf1ecba072cd190',
 K/'核对索引.json':'7e402f1fe03de2d477cbd451b3e9c8c147964997a64a9256c83fb5c38368d1b7'}

def pin(pins,path,digest):
    p=Path(path)
    check(p.resolve().is_relative_to(ROOT) and pins.setdefault(str(p),digest)==digest and sha(p)==digest,p.name)
    return str(p)

def configure(db):
    pins={}
    for p,h in PINS.items():pin(pins,p,h)
    pin(pins,PROTOCOL.parent/'五榜验证规则.json',read(PROTOCOL)['files']['五榜验证规则.json'])
    check(not read(PROTOCOL)['authority_to_open'] and all(not read(p)['returns_read'] for p in (PROTOCOL,KEYS,PRIOR,CASE)),'scope')
    q=db.execute
    q("set timezone='UTC'")
    db.read_parquet(str(LAYOUT)).create_view('calendar0')
    check(q('select count(*),countif(opened or entry<=cutoff or endpoint<=entry) from calendar0').fetchall()==[(11592,0)],'calendar')
    for table,p in [('symbols',TICK),('acts',EVENTS),('quotes',STOCK)]:
        files=[pin(pins,k,h) for k,h in read(p)['files'].items()
             if p!=STOCK or any('/year='+y+'/' in k for y in YEARS+['2026'])]
        db.read_parquet(files,hive_partitioning=False).create_view(table)
    q("""create temp table ids as select permaticker::int sid,ticker from symbols where "table"='stocks'""")
    check(q('select count(*),count(distinct sid),count(distinct ticker) from ids').fetchall()==[(21092,)*3],'ids')
    q("create temp table types(action varchar primary key,cat varchar)")
    db.executemany("insert into types values(?,?)",[(a,k) for k,actions in EVENT_TYPES.items() for a in actions])
    check(not q("""select distinct action from acts where date between '2015-01-01' and '2026-12-11'
                   except select action from types""").fetchall(),'new action')
    q("""create temp table event_index as
      select sid,date::date d,cat,action,a.ticker,a.contraticker from acts a join ids using(ticker)
         join types using(action) where date between '2015-01-01' and '2026-12-11'
      union all select sid,date::date,'other_side',action,a.ticker,a.contraticker from acts a join ids i on i.ticker=a.contraticker
         where a.ticker<>a.contraticker and date between '2015-01-01' and '2026-12-11'""")
    return pins

def reference26(db,pins):
    q=db.execute
    src=K/'规则与范围.json'
    index=read(K/'核对索引.json')
    pin(pins,src,index['binding'])
    pin(pins,K/'split.json',index['receipts']['split'])
    ref=pin(pins,K/'split.parquet',read(K/'split.json')['sha256'])
    meta=C/'stocks-2026.json'
    pin(pins,meta,read(C/'行情交叉范围.json')['partitions'][meta.name])
    cross=pin(pins,read(meta)['file'],read(meta)['sha256'])
    check(any(h==read(meta)['input'] and '/year=2026/' in k for k,h in pins.items()),'cross version')
    db.read_parquet(ref).create_view('split_ref')
    db.read_parquet(cross).create_view('cross26')
    q("""create temp table pair26 as with need as (
      select distinct d from (select unnest([entry::date,endpoint::date]) d from calendar0) where year(d)=2026)
      select s.ticker,s.date dt,s.open as op,c.permaticker::int sid,r.ordinal,r.flags,c.primary_zero,c.identity_hint
      from quotes s join cross26 c using(ticker,date) join need n on s.date=n.d::varchar
      left join split_ref r on r.ticker=s.ticker and r.date=s.date where s.date>='2026-01-01'""")
    inputs=read(src)['sources']['split']
    seen={}
    results=[]
    previous=None
    for t,day,op,ordinal,flags in q("""select ticker,dt,op,ordinal,flags from pair26
                    where ordinal is not null order by ticker,ordinal""").fetchall():
        if previous!=t:
            p=RAW/(t+'.csv')
            check(p.resolve().is_relative_to(ROOT),'source volume')
            contents=p.read_bytes()
            seen[t]=hashlib.sha256(contents).hexdigest()
            check(seen[t]==inputs[t]['sha256'],'Kibot drift')
            lines=contents.splitlines()
            previous=t
        r=next(csv.reader([lines[ordinal-1].decode('utf-8')]))
        m,d,y=r[0].split('/')
        check(f'{y}-{int(m):02}-{int(d):02}'==day,'original row')
        code=0
        if flags&15==0:
            v=Decimal(r[1])
            check(v>0,'reference open')
            delta=abs(v-Decimal(op))
            code=1 if not delta else 3 if delta*100>v else 2
        results.append((t,day,code))
    check(results,'empty')
    q('create temp table independent26 as select unnest(?) ticker,unnest(?) dt,unnest(?) cmp',[list(x) for x in zip(*results)])
    q("""create temp table extension as select sid,dt::date d,identity_hint,primary_zero,ordinal,
              case when ordinal is null then 4 else cmp end::utinyint cmp from pair26 left join independent26 using(ticker,dt)""")
    check(q("select count(*)=count(distinct(sid,d)) and countif(cmp is null)=0 from extension").fetchall()==[(True,)],'2026')
    return dict(files=len(seen),comparisons=len(results),days=q('select count(distinct d) from extension').fetchall()[0][0])

def sources(db,y,pins):
    old=read(PRIOR)['pins']
    for f,t in [(PRIOR.parent/y/'端点存在性.parquet','ep'),(KEYS.parent/y/'观察键.parquet','pop0')]:
        db.read_parquet(pin(pins,f,old[str(f)])).create_view(t,replace=True)
    c=CASE.parent/'逐期核对.parquet'
    db.read_parquet(pin(pins,c,read(CASE)['files'][c.name])).create_view('baseline',replace=True)
    files=[]
    for (yr,) in db.execute('select distinct year(d)::varchar from ep order by 1').fetchall():
        if yr=='2026':continue
        r=QUOTES/yr/'摘要.json'
        pin(pins,r,read(PRICE)['parts'][yr])
        p=r.parent/'四价证据.parquet'
        files.append(pin(pins,p,read(r)['files'][p.name]))
    db.read_parquet(files).create_view('ref0',replace=True)
    q=db.execute
    check(q("select countif(returns_opened or eligibility_verified or year(signal_day)<>?) from pop0",[int(y)]).fetchall()==[(0,)],'universe')
    q("""create or replace temp view pop as select freq,signal_day,cutoff,
        split_part(security_id,':',2)::int sid from pop0""")

def points(db,y):
    q=db.execute
    q("""create or replace temp table refs as select id::int sid,d::date d,identity_hint,primary_zero,ordinal,
        case when ordinal is null then 4 when same_bits is null then 0 when same_bits&1>0 then 1
          when large_bits&1>0 then 3 else 2 end::utinyint cmp from ref0
        union all select * from extension where ?>=2024""",[int(y)])
    q("""create or replace temp table checks as with raw0 as (
        select sid,date::date d,try_cast(open as double) op,try_cast(low as double) lo,try_cast(high as double) hi,
        try_cast(volume as double) vol from quotes join ids using(ticker) where date between ? and ?)
        select e.sid::int sid,e.d,e.state,r.cmp,r.identity_hint,r.ordinal,r.primary_zero,
         case when p.sid is not null then not coalesce(isfinite(op) and isfinite(lo) and isfinite(hi)
            and lo>0 and op between lo and hi,false) end invalid_open,
         case when p.sid is not null then not coalesce(isfinite(vol) and vol>=0,false) end invalid_volume,
         (e.state='ONE_KEY')=(p.sid is not null) and (p.sid is null)=(r.sid is null)
           and (p.sid is null or (vol=0) is not distinct from primary_zero) paired
        from ep e left join raw0 p using(sid,d) left join refs r using(sid,d)""",[y+'-01-01',str(int(y)+2)+'-01-31'])
    check(q("""select count(*)=(select count(*) from ep) and count(*)=count(distinct(sid,d))
        and countif(paired is not true or ((state='ONE_KEY')<>(cmp is not null)))=0 from checks""").fetchall()==[(True,)],'reconcile opens')
    daily=','.join(f"count(*) filter(where cat='{k}')::int a{i}" for i,k in enumerate(CATEGORIES))
    mask='+'.join(f'if(a{i}>0,{1<<i},0)' for i in range(len(CATEGORIES)))
    totals=','.join(f'sum(a{i}) over w::int c{i}' for i in range(len(CATEGORIES)))
    q(f"""create or replace temp table points0 as with daily as (
        select sid,d,bool_or(cat is null) keep0,{daily} from (
           select sid,d,null::varchar cat from checks union all select sid,signal_day,null from pop
           union all select sid,d,cat from event_index where d between '{y}-01-01' and (select max(d) from ep))
        group by sid,d), series as (
        select sid,d,keep0,({mask})::utinyint day_mask,{totals} from daily
        window w as (partition by sid order by d rows unbounded preceding))
        select s.* exclude(keep0),c.* exclude(sid,d,paired)
        from series s left join checks c using(sid,d) where keep0""")
    return q("select count(*),count(state),countif(state='ONE_KEY') from points0").fetchall()[0]

def windows(db,y):
    diff=','.join(f'(b.c{i}-a.c{i}) as n_{k}' for i,k in enumerate(CATEGORIES))
    before='+'.join(f'(a.c{i}-s.c{i})' for i in range(len(CATEGORIES)))
    db.execute(f"""create or replace temp table panel as select p.sid,p.freq,p.signal_day,c.horizon,c.reason,c.cohort,
        c.entry::date start_d,c.endpoint::date stop_d,a.state entry_key,coalesce(b.state,'NO_CALENDAR') exit_key,
        a.cmp cmp1,b.cmp cmp2,a.day_mask mask1,b.day_mask mask2,
        a.identity_hint hint1,b.identity_hint hint2,a.primary_zero zero1,b.primary_zero zero2,
        a.invalid_open bad1,b.invalid_open bad2,a.invalid_volume vbad1,b.invalid_volume vbad2,
        {before} as n_before,{diff}
        from pop p join calendar0 c using(freq,signal_day,cutoff)
        join points0 s on p.sid=s.sid and p.signal_day=s.d
        join points0 a on p.sid=a.sid and c.entry::date=a.d
        left join points0 b on p.sid=b.sid and c.endpoint::date=b.d""")
    q=db.execute
    q("""create or replace temp view matched as select freq,signal_day,horizon,reason,entry_key,exit_key,count(*) n
       from panel group by all""")
    q(f"create or replace temp view expected0 as select * from baseline where year(signal_day)={y}")
    for a,b in [('matched','expected0'),('expected0','matched')]:
        check(not q(f'select * from {a} except all select * from {b} limit 1').fetchall(),'window denominator')
    neg=' or '.join(f'n_{k}<0' for k in CATEGORIES)
    check(q(f"""select count(*)=4*(select count(*) from pop) and countif(n_before<0 or {neg}
        or (stop_d is null)<>(exit_key='NO_CALENDAR') or entry_key is null or n_before is null or (stop_d is not null and n_div is null))=0 from panel""").fetchall()==[(True,)],'panel')

METRICS={'no_calendar':"stop_d is null",'missing':"entry_key<>'ONE_KEY' or exit_key<>'ONE_KEY'",
 'bad_open':'bad1 or bad2','bad_volume':'vbad1 or vbad2','zero_volume':'zero1 or zero2',
 'no_reference':'cmp1=4 or cmp2=4','bad_reference':'cmp1=0 or cmp2=0','large_diff':'cmp1=3 or cmp2=3',
 'two_refs':'cmp1 between 1 and 3 and cmp2 between 1 and 3','exact':'cmp1=1 and cmp2=1',
 'identity_review':"hint1 in ('REVIEW','HISTORY_DIFFERS') or hint2 in ('REVIEW','HISTORY_DIFFERS')",
 'before_or_entry':'n_before>0','entry_day':'mask1>0','exit_day':'mask2>0',
 **{'has_'+k:'n_'+k+'>0' for k in CATEGORIES}}
COUNTS=','.join(f'count(*) filter(where {v}) as {k}' for k,v in METRICS.items())

def summarize(db,y):
    windows(db,y)
    db.execute(f"""create or replace temp table stats as select freq,signal_day,horizon,reason,cohort,
        count(*) n,{COUNTS} from panel group by all""")
    return list(db.execute("select sum(n),sum(missing),sum(zero_volume),sum(large_diff),sum(has_end_event) from stats").fetchall()[0])

def run():
    with external_output_lock(M/'V3.2.lock'),connect() as db:
        task_check()
        guard(OUT,6<<30)
        OUT.mkdir(parents=True,exist_ok=True)
        pins=configure(db)
        ref=reference26(db,pins)
        parts={}
        for y in YEARS:
            guard(OUT,4<<30)
            sources(db,y,pins)
            target=OUT/y
            receipt=target/'核对.json'
            binding=dict(pins=pins,plan=sha(TASK),version=sha(SCRIPT),year=y,returns_read=False,eligible=False,reference26=ref)
            if not target.exists():
                sizes=list(points(db,y))
                totals=summarize(db,y)
                with TemporaryDirectory(dir=OUT) as td:
                    td=Path(td)
                    files=persist(db,td,[('日期证据','points0','sid,d'),('窗口核对','stats','freq,signal_day,horizon')])
                    write(td/receipt.name,dict(**binding,files=files,sizes=sizes,totals=totals))
                    td.rename(target)
            doc=read(receipt)
            check(all(doc[k]==v for k,v in binding.items()) and set(doc['files'])=={'日期证据.parquet','窗口核对.parquet'}
              and all(sha(target/f)==h for f,h in doc['files'].items()),'partition')
            parts[y]=sha(receipt)
            print(y,doc['totals'],flush=True)
        db.read_parquet([str(OUT/y/'窗口核对.parquet') for y in YEARS]).create_view('summary0')
        keys=['n']+list(METRICS)
        sums=','.join('sum('+k+')' for k in keys)
        result=[list(r) for r in db.execute(f'select freq,horizon,{sums} from summary0 group by all order by 1,2').fetchall()]
        check([[r[0],r[1],r[2],r[2]-r[4]] for r in result]==[r[:4] for r in read(PRIOR)['counts']],'pairs')
        check(db.execute('select count(*),sum(n),sum(missing) from summary0').fetchall()==[(11592,30450756,140600)],'totals')
        check(all(sha(Path(f))==v for f,v in pins.items()),'input changed')
        body=dict(version=sha(SCRIPT),plan=sha(TASK),parts=parts,reference26=ref,
          returns_read=False,authority_to_open=False,eligible=False,scope=SCOPE,mask=CATEGORIES,
          supersedes='6d3376bf09976f5a94dd9ca6d0adc102b6587cea321680ce2afcd0e84ae3d6e2',
          fix='已覆盖日无匹配事件计零。缺日历的退出事件数仍留空。',metrics=METRICS,columns=['freq','horizon']+keys,stats=result)
        if not REPORT.exists():write(REPORT,body)
        check(read(REPORT)==body,'receipt')
        record('04',REPORT)
        print(REPORT,sha(REPORT))

if __name__=='__main__':run()
