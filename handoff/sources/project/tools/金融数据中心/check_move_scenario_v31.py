"""Replay individual disclosure windows with direct CSV lines and a separate rank counter."""
from collections import defaultdict, Counter
from datetime import datetime
from fractions import Fraction
from study_v31 import M, Path, PINS, study, check, pin, read
from diagnostic_v31 import source
from research_price_reference import RAW,K
from coverage_v31 import INDEX,ROC
from check_price_v31 import CAT
import csv

REC=M/'V3.1研究输入/9fb12b20df81552f/公告比例与双源席位重算.json'
PINS[REC]='e01ccd0bab3686675c1f86e76105b12ddb13d5610b5b33dea9b9833ce37c0204'
KNOWN={'NDRA':{'2024-08-20':50}, 'EKSO':{'2025-06-02':15}, 'LUCY':{'2024-07-18':20},
       'TCRT':{'2024-02-01':15},'ALLR':{'2024-04-09':20,'2024-09-11':30},
       'TNXP':{'2018-11-28':10,'2023-05-10':'6.25','2025-02-05':100},
       'ENSC':{'2023-03-31':12,'2024-12-06':15}, 'VTGN':{'2023-06-07':30}}


def prepare(db):
    q=db.execute
    source(db,REC,'窗口反事实与前20','audit')
    bound=read(REC)['pins']
    for p in [CAT,INDEX,K/'split.parquet']:
        pin(p,bound[str(p)])
    wanted=defaultdict(list)
    tape={}
    for sym, in q('select distinct ticker from audit').fetchall():
        path=RAW.parent/'raw'/(sym+'.csv')
        pin(path,bound[str(path)])
        with path.open(encoding='utf-8-sig') as f:
            for n,r in enumerate(csv.reader(f),1):
                tape[sym,n]=datetime.strptime(r[0],'%m/%d/%Y').date(),Fraction(r[4])
    counts=Counter()
    for sid,sym,day,label,dt,left,right,t0,n,rev in q("""select id,ticker,t1,candidate,dt,l0,l1,t0,denom,revised
            from audit where variant='trend'""").fetchall():
        k=Fraction(KNOWN[label][str(dt)])
        first,x=tape[sym,left]
        last,y=tape[sym,right]
        value=(y/(x*k)-1)*100
        check((first,last)==(t0,day) and t0<dt<=day and Fraction(n)==k and abs(float(value)-rev)<1e-9,'source')
        counts[label,str(dt)]+=1
        wanted[day].append((sid,float(value)))
    check(counts==Counter({(t,d):10 for t in KNOWN for d in KNOWN[t]}),'coverage')
    man=Path(read(CAT)['price']['path'])
    pin(man,bound[str(man)])
    paths=[pin(Path(r['path']),bound[r['path']]) for r in read(man)['partitions']]
    q("""create temp table leg as select p.source_row_id rid,p.ticker,p.date dt,k.ref_close::double v
       from read_parquet(?) p join read_parquet(?) k on p.ticker=k.ticker and k.date=p.date::varchar
       where p.date in (select t0 from audit union select t1 from audit) and k.ordinal is not null
       and k.flags&15=0 and k.ref_close>0""",[paths,str(K/'split.parquet')])
    rows=[]
    for month in sorted(set(str(d)[:7] for d in wanted)):
        [file]=q("select result from read_parquet(?) where source=? and month=?",[str(INDEX),ROC,month]).fetchall()
        path=pin(Path(file[0]),bound[file[0]])
        pools=defaultdict(dict)
        for dt,sid,value,px0,px1 in q("""select y.dt,r.security_id,r.modeled_roc_pct,x.v,y.v from read_parquet(?) r
            join leg x on x.rid=r.lag_source_row_id join leg y on y.rid=r.current_source_row_id and x.ticker=y.ticker
            where r.modeled_roc_pct is not null and y.dt in (select t1 from audit)""",[path]).fetchall():
            check(sid not in pools[dt],'duplicate')
            pools[dt][sid]=(value,(px1/px0-1)*100)
        for dt,pool in pools.items():
            replacements=dict(wanted[dt])
            for sid,revised in replacements.items():
                a,b=pool[sid]
                for line,sign in [('trend',-1),('reversal',1)]:
                    ranks=[1,1,1]
                    for other,(x,y) in pool.items():
                        for j,(z,v) in enumerate(((x,a),(y,b),(replacements.get(other,y),revised))):
                            ranks[j]+=int((sign*z,other)<(sign*v,sid))
                    rows.append((dt,sid,line,*ranks,(a>0)!=(b>0),(a>0)!=(revised>0)))
    q('create temp table replay(t1 date,id varchar,variant varchar,i int,j int,k int,opposite boolean,after_opposite boolean,primary key(t1,id,variant))')
    db.executemany('insert into replay values (?,?,?,?,?,?,?,?)',rows)
    check(q("""select count(*),countif(i is distinct from original_rank or j is distinct from reference_rank
       or k is distinct from event_rank) from replay full join audit using(t1,id,variant)""").fetchone()==(240,0),'rank')
    results=q("""select count(*),countif(opposite),countif(after_opposite),countif(abs(v-alt)>1),countif(abs(v-revised)>1)
       from replay join audit using(t1,id,variant) where variant='trend'""").fetchone()
    return dict(window_columns=['total','opposite','after_opposite','gt_1pp','after_gt_1pp'],windows=list(results),
        movements=[list(r) for r in q("""select variant,countif((i<=20)<>(j<=20)),countif((i<=20)<>(k<=20))
          from replay group by 1 order by 1""").fetchall()]),[('逐窗口独立排名','replay','variant,t1,id')]


if __name__=='__main__':
    study(__file__,'合股窗口逐行独验','按独立录入的12个事件及原始行号，用分数复算增长率。逐证券比较，不复用窗口排序。只验证这120个窗口在共同样本中的位置。',prepare,'03')
