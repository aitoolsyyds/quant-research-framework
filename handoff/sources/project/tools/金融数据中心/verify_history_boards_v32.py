"""Check frozen coverage and every historical rank independently without opening returns."""
from pathlib import Path
from itertools import groupby
from decimal import Decimal, localcontext
from collections import Counter
from tempfile import TemporaryDirectory
import csv, math
from center import M, sha, read, write, guard, check, external_output_lock
from trial_v32 import TARGET, task_check, record, csvfile
from normalize import connect
from history_boards_v32 import BASE, SCRIPT, KEYS, PROTOCOL, EXCEPTIONS

HERE=Path(__file__).resolve()
OUT=BASE/('独立复核-'+sha(HERE)[:12])
NAMES={'m':'动量（单项）','g':'毛利资产比（单项）','cm':'同池动量','cg':'同池毛利资产比','eq':'同池等权','up':'ROC追涨','down':'ROC反转'}

def compare(a,b):
    x=a[0]*b[1]
    y=b[0]*a[1]
    return int(x>y)-int(x<y)

def bounds(values,ordered,reverse=False):
    # Verify adjacent rational cross-products, and reconstruct each midpoint from the tie boundaries.
    prev=None
    start=0
    n=len(ordered)
    result={}
    for i,sid in enumerate(ordered):
        if prev is not None:
            c=compare(values[prev],values[sid])
            check(c<=0 if reverse else c>=0,'inversion')
            if not c:check(prev<sid,'tie order')
            else:
                result.update(dict.fromkeys(ordered[start:i],2*n-start-i+1))
                start=i
        prev=sid
    result.update(dict.fromkeys(ordered[start:],n-start+1))
    return result

def per_day(day,items,long,summary,top):
    base={}
    price={}
    gp={}
    for s,hint,x,y,price_gap,exact,gp_gap,scope,grade,raw,ratio,version,*saved in items:
        check(s not in base and grade in ('C','D'),'duplicate or grade')
        if scope or grade=='D':
            check(price_gap and (not long or gp_gap),'quarantine')
        if not price_gap:
            check(x and y and raw is not None and math.isclose((y/x-1)*(1 if long else 100),raw,
                    abs_tol=1e-10,rel_tol=1e-10),'price')
            price[s]=(Decimal(str(y)),Decimal(str(x)))
        if long and not gp_gap:
            a,_,b=exact.partition('/')
            gp[s]=(int(a),int(b or 1))
            check(gp[s][1]>0 and gp[s][0]/gp[s][1]==ratio,'ratio')
        base[s]=(saved,hint,raw,ratio,version)
    joint=price.keys()&gp.keys()
    summary.append([day,'月末' if long else '每日',len(base),len(price),len(gp) if long else None,
                    len(joint) if long else len(price),sum(r[8]=='D' for r in items)])
    comparisons={}
    for i,key in enumerate(['m','g','cm','cg','eq'] if long else ['up','down']):
        if key in ('m','up','down'):values=price
        if key=='g':values=gp
        if key=='cm':values={s:price[s] for s in joint}
        if key=='cg':values={s:gp[s] for s in joint}
        if key=='eq':values={s:(comparisons['cm'][s]+comparisons['cg'][s],2) for s in joint}
        ordered=[None]*len(values)
        for s,(saved,*_) in base.items():
            pos,score=saved[2*i:2*i+2]
            if s not in values:
                check(pos is None and score is None,'scored withheld')
            else:
                check(pos and 1<=pos<=len(values) and ordered[pos-1] is None,'rank range')
                ordered[pos-1]=s
        metric=bounds(values,ordered,key=='down')
        if key in ('cm','cg'):comparisons[key]=metric
        for j,s in enumerate(ordered,1):
            saved,hint,raw,g,version=base[s]
            expected=50*(values[s][0]/2 if key=='eq' else metric[s])/len(values)
            check(abs(saved[2*i+1]-expected)<1e-10,'score')
            if j<=20:
                top.append([day,key,j,s,hint,round(expected,9),raw if key!='g' and key!='cg' else None,
                        g if key in ('g','cg','eq') else None,len(values),len(base),version])
    return len(base)

def check_year(db,year,summary,top):
    p=BASE/year
    doc=read(p/'核对.json')
    check(not doc['returns_read'] and not doc['usable'] and not doc['formal'] and doc['version']==sha(SCRIPT),'scope')
    check(all(sha(Path(k))==v for k,v in doc['pins'].items()) and
          all(sha(p/k)==v for k,v in doc['files'].items()),'digest')
    q=db.execute
    path=KEYS.parent/year/'观察键.parquet'
    q("""create or replace temp table expected as select freq,signal_day,security_id,cutoff from read_parquet(?)
        where not returns_opened and not eligibility_verified""",[str(path)])
    for long,freq,name,fields in [(True,'long','月末诊断','m g cm cg eq'),(False,'short','每日诊断','up down')]:
        db.read_parquet(str(p/(name+'.parquet'))).create_view('b',replace=True)
        check(not q("""select 1 from (select * from expected where freq=?) e full join b
             on signal_day=d::date and security_id=sid and e.cutoff=b.cutoff and e.freq=b.freq
             where sid is null or security_id is null or
             (sid='SHARADAR:193197') is distinct from (diagnostic_grade='D') limit 1""",[freq]).fetchall(),'frozen key sets')
        if long:
            check(not q("""select 1 from b where gp_gap is null and (received_ok is not true or last_receipt>cutoff or
               amount_review is distinct from 'WINDOW_AMOUNT_CHECKED' or notice_review or phase!='FINITE') limit 1""").fetchall(),'filing')
        else:
            check(not q("""select 1 from b where seed_date is distinct from
                if(d<'2018-01-02','2014-01-02','2018-01-02') limit 1""").fetchall(),'risk start')
        gaps='mom_gap,exact,gp_gap' if long else 'roc_gap,null,null'
        data='momentum_raw,gp_raw,route' if long else 'roc_raw,null,seed_date'
        tail=','.join(k+'_pos,'+k+'_score' for k in fields.split())
        query=q(f'select d,sid,ticker_hint,x,y,{gaps},pool_gap,diagnostic_grade,{data},{tail} from b order by d,sid')
        def stream():
            while rows:=query.fetchmany(25000):yield from rows
        for day,chunk in groupby(stream(),key=lambda r:r[0]):
            per_day(day,[r[1:] for r in chunk],long,summary,top)
    print(year,len(summary),len(top),flush=True)
    return sha(p/'核对.json')

def run():
    with external_output_lock(M/'V3.2.lock'),localcontext() as ctx,connect() as db:
        ctx.prec=72
        task_check()
        guard(OUT,3<<30)
        check(BASE.name=='51c484295f7d9f7b' and not read(PROTOCOL)['authority_to_open'],'version')
        db.execute("set timezone='UTC'")
        summary,top=[],[]
        hashes={str(y):check_year(db,str(y),summary,top) for y in range(2015,2026)}
        a=[r for r in summary if r[1]=='月末']
        b=[r for r in summary if r[1]=='每日']
        check(len(a)==132 and len(b)==2766 and sum(r[2] for r in a)==346942 and
              sum(r[2] for r in b)==7265747 and all(r[6]==1 for r in summary),'full history')
        check(len(top)==sum(min(20,r[3])+min(20,r[4])+3*min(20,r[5]) for r in a)+40*len(b),'top counts')
        counts=Counter(r[1] for r in top)
        metrics=dict(mom=sum(r[3] for r in a),gp=sum(r[4] for r in a),joint=sum(r[5] for r in a),
             roc=sum(r[5] for r in b),below20=sum(r[5]<20 for r in a),gp_below20=sum(r[4]<20 for r in a),
             short_below20=sum(r[5]<20 for r in b),top=dict(counts),total_top=len(top))
        with TemporaryDirectory(dir=BASE) as td:
            stage=Path(td)/'report'
            stage.mkdir()
            csvfile(stage/'逐期诊断覆盖.csv',[['观察日','频率','原观察数','单项动量或ROC','单项毛利','同池可评分','D隔离']]+summary)
            csvfile(stage/'历史诊断前20.csv',[['观察日','分支','名次','永久ID','主档代码线索','百分位分数','动量小数或ROC百分数',
                    '毛利资产比小数','评分数','原观察数','财报分支或风险起算日']]+top)
            exceptions=EXCEPTIONS.parent/'限定用途资格修正.parquet'
            disputed=db.execute("""select signal_day,freq,security_id,issue,disposition from read_parquet(?)
                 where not in_frozen_roster order by all""",[str(exceptions)]).fetchall()
            check(len(disputed)==1919,'outside roster')
            csvfile(stage/'池外待核.csv',[['信号日','频率','永久ID','原因','状态']]+disputed)
            meta=dict(script=sha(HERE),source=sha(SCRIPT),parts=hashes,protocol=sha(PROTOCOL),formal=False,
                returns_read=False,grade='C',applied=0,variants=NAMES,stats=metrics,outside=len(disputed),
                scope='按观察键核对，使用十进制交叉相乘、相邻排序和并列边界独立核对分数。只验证诊断层计算，不证明资格、原始行情或预测价值。',
                files={p.name:sha(p) for p in sorted(stage.iterdir())})
            receipt='历史排名核对.json'
            write(stage/receipt,meta)
            if not OUT.exists():stage.rename(OUT)
            check(read(OUT/receipt)==meta and all(sha(OUT/k)==h for k,h in meta['files'].items()),'receipt')
            record('05',OUT/receipt)
            print(OUT,sha(OUT/receipt),metrics)

if __name__=='__main__':run()
