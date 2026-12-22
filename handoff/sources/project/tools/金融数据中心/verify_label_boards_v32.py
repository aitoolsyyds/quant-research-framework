"""Match sealed diagnostics with separate date evidence. No prices, payoff fields or rank changes."""
from bisect import bisect_right
from collections import defaultdict
from tempfile import TemporaryDirectory
from pathlib import Path
from center import M,check,guard,sha,read,write,external_output_lock
from normalize import connect
from trial_v32 import task_check,record,TASK,csvfile
from research_gp_packages import persist
from verify_history_boards_v32 import BASE,OUT as HIST,NAMES
import label_evidence_v32 as a

SCRIPT=Path(__file__).resolve()
OUT=a.OUT/('独立复验-'+sha(SCRIPT)[:12])
REPORT=OUT/'历史榜单与窗口核对.json'
H=HIST/'历史排名核对.json'
PIN={H:'193f80f99501dcde259926dbedd02b40c99823c69443327222814954c06fdab8',
     a.REPORT:'b7f7bc7185f34013c94abaea19326a6f548cf3277c7a92bedf7bea304180e47e'}
FIELDS=['missing','no_calendar','bad_open','bad_volume','zero_volume','no_reference','bad_reference','two_refs',
        'exact','large_diff','before_or_entry','entry_day','exit_day']+['has_'+s for s in a.CATEGORIES]
def init(db):
    pins={}
    for p,h in PIN.items():a.pin(pins,p,h)
    check(read(a.REPORT)['version']==sha(a.SCRIPT) and not read(a.REPORT)['authority_to_open'] and
      not read(H)['formal'] and read(H)['grade']=='C' and not read(H)['returns_read'],'scope')
    pins.update(a.configure(db))
    f=HIST/'历史诊断前20.csv'
    a.pin(pins,f,read(H)['files'][f.name])
    q=db.execute
    q("""create temp table tops as select "观察日"::date signal_day,"分支" branch,"名次"::int pos,
          split_part("永久ID",':',2)::int sid from read_csv(?,header=true,all_varchar=true)""",[str(f)])
    check(q("select count(*),count(distinct(signal_day,branch,pos)) from tops").fetchall()==[(123436,123436)],'top csv')
    # Separate ordered event lists for interval checks, independent of the window counters.
    events=defaultdict(lambda:[[] for _ in a.CATEGORIES])
    for sid,d,k in q('select sid,d,cat from event_index order by d').fetchall():
        events[sid][a.CATEGORIES.index(k)].append(d)
    return pins,events

def year_inputs(db,y,pins):
    a.sources(db,y,pins)
    for folder,proof in [(BASE,H),(a.OUT,a.REPORT)]:
        p=folder/y/'核对.json'
        a.pin(pins,p,read(proof)['parts'][y])
        doc=read(p)
        check(not doc['returns_read'],'isolation')
        for f,h in doc['files'].items():a.pin(pins,p.parent/f,h)
    db.read_parquet(str(a.OUT/y/'日期证据.parquet')).create_view('points0',replace=True)
    check(not db.execute("select 1 from points0 where "+' or '.join(f'c{i} is null' for i in range(len(a.CATEGORIES)))+' limit 1').fetchall(),'empty event count')
    a.windows(db,y)
    q=db.execute
    db.read_parquet(str(a.OUT/y/'窗口核对.parquet')).create_view('reported',replace=True)
    q(f"""create or replace temp view checked0 as select freq,signal_day,horizon,reason,cohort,
       count(*) n,{a.COUNTS} from panel group by all""")
    compare(db,'reported','checked0')
    for freq,name,branches in [('long','月末诊断','m g cm cg eq'),('short','每日诊断','up down')]:
        cols=','.join(s+'_pos' for s in branches.split())
        db.read_parquet(str(BASE/y/(name+'.parquet'))).create_view('ranked0',replace=True)
        q(f"""create or replace temp table {freq}_ranks as select freq,cutoff,d::date signal_day,
            split_part(sid,':',2)::int sid,{cols} from ranked0""")
        q(f"create or replace temp view from_ranks as select freq,cutoff,signal_day,sid from {freq}_ranks")
        q(f"create or replace temp view from_keys as select freq,cutoff,signal_day,sid from pop where freq='{freq}'")
        compare(db,'from_ranks','from_keys')

def compare(db,x,y):
    for t,u in [(x,y),(y,x)]:
        check(not db.execute(f'select * from {t} except all select * from {u} limit 1').fetchall(),t)

def audit(db,y,events):
    q=db.execute
    vals=','.join(f'{a.METRICS[k]} as {k}' for k in FIELDS)
    sums=','.join(f'count(*) filter(where pos<=20 and {k}) as top_{k}' for k in FIELDS)
    variants=[]
    for freq,fields in [('long','m g cm cg eq'),('short','up down')]:
        ks=fields.split()
        branches=','.join("'"+k+"'" for k in ks)
        positions=','.join(k+'_pos' for k in ks)
        variants.append(f"""select p.*,unnest([{branches}]) branch,unnest([{positions}]) pos
           from panel p join {freq}_ranks using(freq,signal_day,sid)""")
    q('create or replace temp view branches as '+' union all '.join(variants))
    q(f"""create or replace temp table totals as with tagged as (
         select freq,signal_day,horizon,reason,cohort,branch,pos,{vals} from branches)
         select freq,signal_day,horizon,reason,cohort,branch,count(*) n_full,count(pos) n_scored,
            count(*) filter(where pos<=20) n_top,count(pos)<20 insufficient,countif(missing) n_missing,
            countif(pos is not null and missing) scored_missing,{sums}
         from tagged group by all""")
    check(not q("""select 1 from totals t left join reported r using(freq,signal_day,horizon,reason,cohort)
          where t.n_full is distinct from r.n or t.n_missing is distinct from r.missing
          or t.n_top<>least(20,t.n_scored) limit 1""").fetchall(),'coverage')
    q('create or replace temp table seats as select * from branches where pos<=20')
    q("create or replace temp view actual_top as select signal_day,branch,pos,sid from seats where horizon=1")
    q(f"create or replace temp view frozen_top as select * from tops where year(signal_day)={y}")
    compare(db,'actual_top','frozen_top')
    check(not q("""select 1 from seats group by signal_day,branch,pos,sid
              having count(distinct horizon)<>4 or count(*)<>4 limit 1""").fetchall(),'horizons')
    fields=','.join('n_'+k for k in a.CATEGORIES)
    n=0
    for sid,s,start,stop,mask1,mask2,pre,*counts in q(f"""select distinct sid,signal_day,start_d,stop_d,
           mask1,mask2,n_before,{fields} from seats""").fetchall():
        before=m1=m2=0
        for i,dates in enumerate(events[sid]):
            lo=bisect_right(dates,start)
            before+=lo-bisect_right(dates,s)
            if lo and dates[lo-1]==start:m1|=1<<i
            if stop:
                hi=bisect_right(dates,stop)
                if hi and dates[hi-1]==stop:m2|=1<<i
                check(hi-lo==counts[i],'interval')
            else:check(counts[i] is None,'no exit')
        check((before,m1,m2 if stop else None)==(pre,mask1,mask2),'boundary')
        n+=1
    return n

def run():
    with external_output_lock(M/'V3.2.lock'),connect() as db:
        task_check()
        guard(OUT,4<<30)
        pins,events=init(db)
        OUT.mkdir(parents=True,exist_ok=True)
        parts={}
        for y in a.YEARS:
            guard(OUT,3<<30)
            year_inputs(db,y,pins)
            n=audit(db,y,events)
            target=OUT/y
            proof=target/'核对.json'
            body=dict(year=y,version=sha(SCRIPT),ordered_replay=n,inputs=pins,returns_read=False,eligible=False)
            if not target.exists():
                with TemporaryDirectory(dir=OUT) as td:
                    td=Path(td)
                    files=persist(db,td,[('逐期对照','totals','signal_day,branch,horizon'),
                        ('前20核对','seats','signal_day,branch,horizon,pos')])
                    write(td/proof.name,dict(**body,files=files))
                    td.rename(target)
            doc=read(proof)
            check(all(doc[k]==v for k,v in body.items()) and set(doc['files'])=={'逐期对照.parquet','前20核对.parquet'},'inputs')
            for f,t in [('逐期对照.parquet','totals'),('前20核对.parquet','seats')]:
                check(sha(target/f)==doc['files'][f],'digest')
                db.read_parquet(str(target/f)).create_view('reopened',replace=True)
                compare(db,'reopened',t)
            parts[y]=sha(proof)
            print(y,n,flush=True)
        db.read_parquet([str(a.OUT/y/'日期证据.parquet') for y in a.YEARS]).create_view('days0')
        q=db.execute
        unique=q("""select count(distinct(sid,d)),count(distinct(sid,d,state,cmp,identity_hint,ordinal,
            primary_zero,invalid_open,invalid_volume,day_mask)) from days0 where state is not null""").fetchall()[0]
        check(unique==(7422350,7422350),'overlapping dates')
        db.read_parquet([str(OUT/y/'逐期对照.parquet') for y in a.YEARS]).create_view('coverage')
        check(q("""select count(*),count(distinct(signal_day,branch,horizon)),sum(n_top),
            countif(n_top is null or top_missing is null) from coverage""").fetchall()==[(24768,24768,493744,0)],'windows')
        cols=['n_full','n_scored','n_top','n_missing','scored_missing']+['top_'+k for k in FIELDS]
        sums=','.join('sum('+c+')' for c in cols)
        detail=q(f"""select branch,horizon,cohort,reason,count(*),{sums} from coverage group by all order by 1,2,3,4""").fetchall()
        headline=[list(r) for r in q(f"""select branch,{sums} from coverage where horizon=1
                and reason='IN_PERIOD' group by branch order by branch""").fetchall()]
        main=q(f"""select {sums} from coverage""").fetchall()[0]
        check(all(sha(Path(p))==h for p,h in pins.items()),'binding')
        csvpath=OUT/'按分支和时期对账.csv'
        with TemporaryDirectory(dir=OUT) as td:
            f=Path(td)/csvpath.name
            csvfile(f,[['branch','horizon','cohort','reason','dates']+cols]+detail)
            if not csvpath.exists():f.rename(csvpath)
            else:check(sha(f)==sha(csvpath),'CSV')
        body=dict(parts=parts,code=sha(SCRIPT),plan=sha(TASK),roots={str(p):v for p,v in PIN.items()},
           unique_dates=unique[0],columns=cols,overall=list(main),in_period_horizon1=headline,branches=NAMES,
           files={csvpath.name:sha(csvpath)},returns_read=False,formal=False,eligible=False,
           scope='仅按原 C 级历史排序核对。5 个比较分支另加 2 个长线单项。前 20 席位按观察期限重复计数，异常可重叠。事件按来源日历复算，不证明权益结算或可成交性。')
        if not REPORT.exists():write(REPORT,body)
        check(read(REPORT)==body,'report')
        record('04',REPORT)
        print(REPORT,sha(REPORT),main)

if __name__=='__main__':run()
