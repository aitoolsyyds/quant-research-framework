"""Replay the stored research coordinates using raw quote presence and no signal arithmetic."""
from collections import Counter,defaultdict
from datetime import datetime,timedelta
from pathlib import Path
import gzip,csv
from decimal import Decimal
from center import M,V,read,sha,check,guard,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from normalize import connect
from research_span import CAL,FINAL,RAW
from research_panel import config,AXIS,MASTER,RESULT,OUT as PANEL,STOCKS,VERSION,QUEUE_GP,SRC,DELTA,SCRIPT as PROGRAM
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
PROOF=OUT/'输入独立回读.json'
def verify():
    guard(OUT,4<<30)
    base=read(PANEL/'依据.json');report=read(RESULT)
    check(sha(RESULT)=='2b462a339b884218810fd600a77ac97887aa18280578a21bc96c3f6efec13262' and
        report['binding']==sha(PANEL/'依据.json') and base['program']==sha(PROGRAM) and base['axis']==sha(AXIS)
        and all(sha(Path(p))==h for data in [base['inputs'],read(AXIS)['source']] for p,h in data.items()),'来源')
    cfg,days=config();parts=read(SRC/'范围.json')['files']
    blob=(FINAL/'数值位置.bin').read_bytes()
    with gzip.open(CAL,'rt') as f:closes={r['session_date']:datetime.fromisoformat(r['close']) for r in csv.DictReader(f)}
    order={d:i for i,d in enumerate(days)}
    ends=list({d[:7]:i for i,d in enumerate(days)}.values())
    windows={x:ends[k-12:k] for k,x in enumerate(ends) if k>=12}
    cut={d:(closes[d]+timedelta(seconds=1)).isoformat() for d in days+['2026-01-02']}
    price={sid:(blob[j*len(days):(j+1)*len(days)].translate(bytes(int(bool(v&2)) for v in range(256))),new)
           for j,(sid,_,new) in enumerate(cfg['mapping'])}
    paths=[];delta=[]
    for y,h in report['parts'].items():
        p=PANEL/y/'摘要.json';item=read(p);f=p.parent/'输入状态.parquet'
        check(sha(p)==h and item['binding']==report['binding'] and item['file']==sha(f),'年份 '+y)
        paths.append(str(f));delta.append(str(DELTA/y/'复验.parquet'))
    qset={(int(s.split(':')[1]),d):m for s,d,_,_,_,m in read(QUEUE_GP)['rows']}
    tests=Counter();groups={};zero=defaultdict(set)
    with connect() as db:
        q=db.execute
        db.read_parquet(paths,hive_partitioning=False).create_view('panel')
        db.read_parquet(delta,hive_partitioning=False).create_view('diff')
        vint={p:v for p,v in read(STOCKS)['files'].items() if p in read(AXIS)['source']}
        symbols={t:sid for sid,old,t in cfg['mapping'] if t}
        db.read_parquet(list(vint),hive_partitioning=False).create_view('stocks')
        # A fixed decimal scale rounds some split-adjusted positive volumes to zero.
        check(q("select countif(volume is null or not regexp_full_match(volume,'[+]?[0-9]+([.][0-9]+)?([eE][+-]?[0-9]+)?')) from stocks").fetchone()[0]==0,'原始交易量格式')
        tiny=Counter();exact=0
        for t,d,v,rounded in q("""select ticker,date,volume,cast(volume as decimal(38,9))=0 from stocks
               where cast(volume as decimal(38,9))=0 or not regexp_matches(split_part(lower(volume),'e',1),'[1-9]')""").fetchall():
            if Decimal(v).is_zero():
                exact+=1
                if t in symbols:zero[symbols[t]].add(order[d])
            elif rounded:tiny[t]+=1
        check(exact==read(AXIS)['stats']['zero_volume'] and sum(tiny.values())==2272,'精度反例')
        seeds=(0,order['2018-01-02'])
        for s,items in price.items():
            arr,t=items
            for j,stop in [(0,seeds[1]),(seeds[1],len(days))]:
                first=arr.find(b'\x00',j,stop)
                groups[s,j]=(first if first>=0 else stop,min((z for z in zero[s] if j<=z<stop),default=stop))
        for lane,m in [('price77',False),('month56',True)]:
            files=[v['scope']['path'] for v in parts.values() if v['lane']==lane]
            mismatch=q("""select count(*) from
              (select split_part(security_id,':',2)::int id,observation_date d,cutoff_utc from read_parquet(?,hive_partitioning=false)) orig
              full join (select id,d,cutoff_utc from panel where monthly=?) obs using(id,d,cutoff_utc)
              where orig.id is null or obs.id is null""",[files,m]).fetchone()[0]
            check(not mismatch,'缺失键')
        for p,col,m in [('ROC10','a_change',False),('NATR14','b_change',False),('MOM12_1','a_change',True)]:
            check(not q(f"""select 1 from (select id,d,{col} val from panel where monthly=? and {col}>0) x
                full join (select id,d,mask from diff where purpose=?) y using(id,d) where val is distinct from mask limit 1""",[m,p]).fetchall(),'增量 '+p)
        gp=[r['output']['path'] for r in parts.values() if r['lane']=='fiscal']
        check(not q("""select 1 from (select * from panel where monthly) x full join read_parquet(?,hive_partitioning=false) y
             on x.id=split_part(y.security_id,':',2)::int and x.d=y.observation_date
             where b_state is distinct from numerical_state or x.reason is distinct from y.reason limit 1""",[gp]).fetchall(),'财报原状态')
        q('select id,d,monthly,asof_day,cutoff_utc,a_state,b_state,b_change,a_zero,b_zero from panel')
        while rows:=db.fetchmany(50000):
            for s,d,m,when,c,a,b,mc,za,zb in rows:
                i=order[d];arr,t=price[s];zs=zero[s]
                expect=d if m else '2026-01-02' if i==len(days)-1 else days[i+1]
                if expect!=when or c!=cut[when]:raise ValueError('时钟')
                if m:
                    slots=windows[i]
                    if len(slots)!=12 or mc!=qset.get((s,d),0) or zb is not None:raise ValueError('月末绑定')
                    az=any(x in zs for x in slots);present=all(arr[x] for x in slots)
                else:
                    seed=seeds[int(i>=seeds[1])]
                    gap,z=groups[s,seed]
                    prefix='NO_MASTER' if not t else ('SEED_BEFORE_FIRST' if gap==seed else 'BROKEN') if gap<=i else 'WARMUP' if i-seed<14 else 'PRESENT'
                    if b!=prefix or zb!=(z<=i):raise ValueError(str(('起算或零量',s,d,i,seed,b,prefix,zb,z,gap)))
                    az=i in zs or i-10 in zs;present=arr[i] and arr[i-10]
                target='NO_MASTER' if not t else 'PRESENT' if present else 'PRIOR_TO_FIRST'
                if a!=target or az!=za:raise ValueError('端点 '+str((s,d)))
                tests['month' if m else 'daily']+=1
        check(tests=={'daily':7265747,'month':346942},'分母')
        totals={}
        for group in ['identity_hint','a_state','b_state','reason']:
            totals[group]=[list(x) for x in q(f"""select monthly,{group},count(*),count(distinct id),countif(a_change>0),
                 countif(b_change>0),countif(a_zero),countif(b_zero) from panel group by all order by 1,2""").fetchall()]
        check(q("select count(known_from),countif(a_change>0)+countif(b_change>0) from panel").fetchone()==(0,127906),'时点及触发')
    OUT.mkdir(parents=True,exist_ok=True)
    doc=dict(program=sha(SCRIPT),version=RULE,snapshot=V,plan=sha(PLAN),manual=VERSION,axis=sha(AXIS),panel=sha(RESULT),
        columns=['monthly','condition','keys','securities','a_recheck','b_recheck','a_zero','b_zero'],counts=totals,observations=dict(tests),
        positive_rounded_to_zero_at_9dp=dict(tiny),zero_exact=exact,not_proven=['known_from','historical eligibility','use permission','settlement'],eligible=False,applied=0)
    print(PROOF,save_new(PROOF,doc),tests,totals['b_state'])
if __name__=='__main__':
    with external_output_lock(M/'金融中心研究范围.lock'):verify()
