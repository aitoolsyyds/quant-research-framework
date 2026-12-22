"""Join immutable candidate keys to the isolated V3.1 calendar. No outcome or factor values."""
from pathlib import Path
from tempfile import TemporaryDirectory
from collections import Counter
from center import M, guard, check, sha, read, write, external_output_lock
from coverage_v31 import INDEX,MOM,GP,ROC,NATR
from label_inputs_check import SOURCE
from label_calendar_v31 import PLAN
from research_v31 import register,registry,TASKS
from normalize import connect
from research_gp_packages import persist

SCRIPT=Path(__file__)
BASE=M/'V3.1独立收益标签'
OUT=BASE/sha(SCRIPT)[:16]
REPORT=OUT/'逐股观察键.json'
CALENDAR=BASE/'41dda365f091c489/八种期限观察日历.json'
LAYOUT=CALENDAR.parent/'观察起止时间.parquet'
HIST=SOURCE/'观察覆盖.json'
PINS={CALENDAR:'9a802baa23d58fbb904432dc20cc2f78f6d9013d728ee3f139c2a7dc429867ab',
      HIST:'51a4f1d7165c3afbda11461b8db6591d35c542b21fa1502e15e96105b0de7156',
      INDEX:'880a08a88dde072d0f83ace3abf487b47a30a3819060a30309f02fdec4e73cc7',TASKS:PLAN}
FREQ={MOM:'long',GP:'long',ROC:'short',NATR:'short'}
YEARS=tuple(str(y) for y in range(2015,2026))


def pin(pins,p,h):
    p=Path(p)
    check(pins.setdefault(str(p),h)==h and sha(p)==h,str(p))
    return str(p)


def open_calendar(db):
    pins={}
    for path,h in PINS.items():
        pin(pins,path,h)
    doc=read(CALENDAR)
    check(not doc['returns_read'] and not doc['labels_released'] and registry()['digest']==PLAN,'label scope')
    pin(pins,LAYOUT,doc['files'][LAYOUT.name])
    db.execute("set timezone='UTC'")
    db.read_parquet(str(LAYOUT)).create_view('layout')
    check(db.execute("""select count(*),count(distinct(freq,signal_day,horizon)),countif(opened)
        from layout""").fetchall()==[(11592,11592,0)],'layout')
    return pins


def partition(db,year):
    guard(OUT,4<<30)
    q=db.execute
    pins={}
    rows=q("""select month,source,component,planned_version,research_version,keys,keys_path,keys_sha256,result,result_sha256
        from read_parquet(?) where left(month,4)=? order by 1,2""",[str(INDEX),year]).fetchall()
    check(len(rows)==48 and {(m,s) for m,s,*_ in rows}=={(f'{year}-{i:02}',s) for i in range(1,13) for s in FREQ},'batches')
    meta=[]
    for month,src,component,plan,version,n,k,kh,r,rh in rows:
        check(plan==version or src==NATR,'unexpected branch')
        meta.append((month,src,component,plan,version,n,pin(pins,k,kh),pin(pins,r,rh),FREQ[src]))
    old=SOURCE/year/'回执.json'
    pin(pins,old,read(HIST)['parts'][year])
    prev=read(old)
    check(not prev['eligible'] and prev['year']==year and prev['binding']==read(HIST)['binding'],'legacy')
    old_file=pin(pins,SOURCE/year/'输入状态.parquet',prev['digest'])
    header=dict(script=sha(SCRIPT),year=year,pins=pins,layout=sha(LAYOUT),formal=False,returns_read=False)
    folder=OUT/year
    receipt=folder/'分区.json'
    if folder.exists():
        saved=read(receipt)
        check(all(saved[k]==v for k,v in header.items()) and set(saved['files'])=={'观察键.parquet','全期分母.parquet'},'binding')
        for n,h in saved['files'].items():
            check(sha(folder/n)==h,'partition drift')
        return receipt
    q("""create or replace temp table index0(ym varchar,src varchar,part varchar,planned varchar,actual varchar,
        n bigint,keys_path varchar unique,result varchar unique,freq varchar)""")
    db.executemany('insert into index0 values (?,?,?,?,?,?,?,?,?)',meta)
    for name,col,version,j in [('expected','keys_path','planned',6),('actual0','result','actual',7)]:
        held=" and p.release_state='HELD_CLOCK'" if j==7 else ''
        q(f"""create or replace temp table {name} as select b.freq,b.src,p.security_id,
             p.observation_date::date signal_day,p.cutoff_utc::timestamptz cutoff,
             coalesce(p.source_id=b.src and p.component=b.part and p.formula_version=b.{version}
                and left(p.observation_date,7)=b.ym and regexp_full_match(p.security_id,'SHARADAR:[0-9]+')
                and p.cutoff_utc is not null {held},false) valid
             from read_parquet(?,filename=true,union_by_name=true) p left join index0 b on p.filename=b.{col}""",
             [[r[j] for r in meta]])
        check(q(f"""select count(*),count(distinct(src,security_id,signal_day)),countif(not valid)
            from {name}""").fetchall()==[(sum(r[5] for r in meta),sum(r[5] for r in meta),0)],name)
        check(not q(f"""select 1 from (select src,strftime(signal_day,'%Y-%m') ym,count(*) total from {name}
            group by all) a full join index0 using(src,ym) where total is distinct from n limit 1""").fetchall(),'monthly counts')
    check(not q("""select 1 from expected full join actual0 using(freq,src,security_id,signal_day,cutoff)
        where expected.src is null or actual0.src is null limit 1""").fetchall(),'keys vs results')
    q("""create or replace temp table cohort_keys as
        select freq,signal_day,security_id,cutoff,count(*) factors from expected group by all""")
    check(not q("select 1 from cohort_keys where factors<>2 limit 1").fetchall(),'unequal ID or cutoff')
    check(not q("""select 1 from cohort_keys c full join (select security_id,d::date signal_day,
        if(monthly,'long','short') freq from read_parquet(?)) h using(freq,security_id,signal_day)
        where c.security_id is null or h.security_id is null limit 1""",[old_file]).fetchall(),'legacy key drift')
    cnt=q('select count(*) from cohort_keys').fetchall()[0][0]
    check(q('select count(*) from read_parquet(?)',[old_file]).fetchall()==[(cnt,)],'legacy duplicates')
    q("""create or replace temp table layout0 as select * from layout where year(signal_day)=?""",[int(year)])
    q("""create or replace temp table rollup as select l.freq,l.signal_day,l.horizon,l.cohort,l.reason,
        l.cutoff,l.entry,l.endpoint,count(c.security_id) expected_n from layout0 l left join cohort_keys c using(freq,signal_day,cutoff)
        group by all""")
    check(q("select sum(expected_n),countif(expected_n=0) from rollup").fetchall()==[(4*cnt,0)],'lost keys')
    q("""create or replace temp table universe as select freq,signal_day,security_id,cutoff,
          false eligibility_verified,false returns_opened from cohort_keys""")
    with TemporaryDirectory(dir=OUT) as tmp:
        files=persist(db,Path(tmp),[('观察键','universe','freq,signal_day,security_id'),('全期分母','rollup','freq,signal_day,horizon')])
        write(Path(tmp)/receipt.name,dict(header,files=files,keys=cnt,windows=cnt*4,branches=[list(r[:6]) for r in meta if r[3]!=r[4]]))
        guard(OUT)
        Path(tmp).rename(folder)
    return receipt


def run():
    guard(OUT,4<<30)
    with external_output_lock(M/'V3.1标签.lock'),connect() as db:
        pins=open_calendar(db)
        OUT.mkdir(exist_ok=True)
        files=[]
        branches=Counter()
        for year in YEARS:
            receipt=partition(db,year)
            pins[str(receipt)]=sha(receipt)
            doc=read(receipt)
            for x in doc['branches']:
                branches[x[4]]+=1
            files.append(pin(pins,receipt.parent/'全期分母.parquet',doc['files']['全期分母.parquet']))
            print(year,doc['keys'],doc['windows'],flush=True)
        db.read_parquet(files).create_view('counts')
        q=db.execute
        check(q("""select count(*),count(distinct (freq,signal_day,horizon)),sum(expected_n)
            from counts""").fetchall()==[(11592,11592,30450756)],'total')
        data=[list(r) for r in q("""select freq,horizon,sum(expected_n),
           sum(if(reason='IN_PERIOD',expected_n,0)),sum(if(reason='CROSS_BOUNDARY',expected_n,0)),
           sum(if(reason='RETROSPECTIVE_ONLY',expected_n,0)),sum(if(reason='NO_CALENDAR',expected_n,0))
           from counts group by 1,2 order by 1,2""").fetchall()]
        result=dict(script=sha(SCRIPT),step='04',pins=pins,columns=['freq','h','total','in_period','cross','retrospective','unbounded'],
            counts=data,branch_changes=dict(branches),formal=False,applied=0,returns_read=False,files={},
            scope='按年度保存一次观察键，连接日历的频率、信号日、截止时点得到四种期限。保留原候选与旧时钟限制。未使用得分、价格或收益，未确认股票池历史资格。')
        if not REPORT.exists():
            write(REPORT,result)
        check(result==read(REPORT),'receipt drift')
    register('04','逐股观察键','PARTIAL',REPORT)
    print(REPORT,sha(REPORT),data,dict(branches))


if __name__=='__main__':
    run()
