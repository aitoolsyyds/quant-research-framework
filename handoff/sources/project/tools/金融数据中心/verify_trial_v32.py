"""Replay exact ratios and midranks independently. No outcome data or order interface."""
import csv,hashlib,sqlite3
from bisect import bisect_left,bisect_right
from fractions import Fraction as F
from pathlib import Path
from contextlib import closing
from trial_v32 import TARGET,TRIAL,TASK,DB,HERE,record,SRC,PINS,read,sha,check,write,guard,M,clock
from normalize import connect

def rows(p):
    with p.open(encoding='utf-8-sig',newline='') as f:
        return list(csv.DictReader(f))


def scores(values):
    seq=sorted(values.values())
    return {k:50*(bisect_left(seq,x)+bisect_right(seq,x)+1) for k,x in values.items()}


def audit(folder,info):
    line=info['line']
    source=SRC/(line+'.json')
    check(sha(source)==PINS[line] and info['schema']==TRIAL and info['formal'] is False
          and info['grade']=='C' and info['plan']==sha(TASK) and info['code']==sha(HERE),'identity')
    for f,h in info['files'].items():
        check(sha(folder/f)==h,'output '+f)
    snap=read(source)
    check(max(map(clock,info['received'].values()))<=clock(info['cutoff']) and not snap['meta']['outcomes_read'],'time')
    full={x['symbol']:x for x in snap['rows']}
    union=rows(folder/'联合清单.csv')
    check(len(union)==len(full)==info['union'] and
       {x['代码']:x['初筛状态'] for x in union}=={k:r['decision'] for k,r in full.items()},'union')
    base={r['security_id']:r['symbol'] for r in full.values() if r['decision']=='ELIGIBLE_OBSERVED'}
    inputs=rows(folder/'输入明细.csv')
    check(len(inputs)==info['pool']==len(base) and {r['永久ID']:r['代码'] for r in inputs}==base,'inputs')
    files={Path(p).name:Path(p) for p in snap['sources']}
    dates=info['days']
    long=line=='long'
    endpoints=dates if long else [dates[0],dates[-1]]
    with connect() as db:
        if long:
            data=db.execute("""select ticker,date,closeadj,volume from read_parquet(?)
                 where date in (select unnest(?))""",[str(files['stocks.parquet']),dates]).fetchall()
            numbers=db.execute("""select ticker,reportperiod,date,gp,assets from read_parquet(?)
                  where dimension='ARY' and reportperiod between '2025-05-01' and '2026-06-30'""",
                  [str(files['fundamentals.parquet'])]).fetchall()
            facts=set(numbers)
        else:
            data=[(x['ticker'],d,x['close'],x['volume']) for d in endpoints for x in rows(files[d+'.csv'])]
    raw={(t,d):(v,q) for t,d,v,q in data}
    price={}
    gross={}
    for r in inputs:
        for amount in ('毛利USD','总资产USD'):
            if r[amount].startswith("'-"):
                r[amount]=r[amount][1:]
                check(F(r[amount])<=0,'escaped negative')
        sid,t=r['永久ID'],r['代码']
        flags=set(filter(None,r['待核事项'].split()))
        if t=='GM' or flags-{'split'} or full[t]['vendor_first_price_date']>dates[-1]:
            continue
        if not flags and all((t,d) in raw and F(raw[t,d][1])>0 for d in endpoints):
            check(all(raw[t,d][0]==r[d] for d in endpoints),'raw prices')
            a,b=F(r[dates[0]]),F(r[dates[-1]])
            price[sid]=100*(b-a)/a
        if long and r['资产核对']==r['毛利核对']=='EQUAL' and r['报告期']>=full[t]['vendor_first_price_date']:
            check((t,r['报告期'],r['申报日期'],r['毛利USD'],r['总资产USD']) in facts,'raw amounts')
            gross[sid]=100*F(r['毛利USD'])/F(r['总资产USD'])
    out={}
    for variant,summary in info['boards'].items():
        board=rows(folder/(variant+'.csv'))
        top=rows(folder/(variant+'-Top20.csv'))
        if variant=='equal_weight':
            common=price.keys() & gross.keys()
            sets=[{s:x[s] for s in common} for x in (price,gross)]
        elif variant=='gross_profit_assets':sets=[gross]
        elif variant=='roc10_reversal':sets=[{k:-v for k,v in price.items()}]
        else:sets=[price]
        n=len(sets[0])
        parts=[scores(x) for x in sets]
        totals={s:sum(p[s] for p in parts) for s in sets[0]}
        ids=sorted(totals,key=lambda s:(-totals[s],s))
        check(len(board)==len(base) and {r['永久ID']:r['代码'] for r in board}==base and
              n==summary['scored'] and top==board[:min(20,n)] and [x['代码'] for x in top]==summary['top'],'membership')
        for j,r in enumerate(board):
            s=r['永久ID']
            if j>=n:
                check(not r['名次'] and not r['百分位得分'] and r['入榜依据或未评分原因'],'gap')
                continue
            check(s==ids[j] and j+1==int(r['名次']) and
                abs(F(r['百分位得分'])-F(totals[s],n*len(parts)))<=F(1,10**8),'order')
            for value,field in [(price.get(s),'动量%' if long else 'ROC10%'),(gross.get(s),'毛利资产比%')]:
                if value is not None:check(abs(value-F(r[field]))<=F(1,10**8),'value')
            for p,field in zip(parts,['第一项百分位','第二项百分位']):
                check(abs(F(p[s],n)-F(r[field]))<=F(1,10**8),'percentile')
        out[variant]=dict(checked=len(board),scored=n,top=len(top),risk_flags=sum(r['风险']!='NATR14 未核实' for r in top))
    return out


def verify():
    check(scores({'a':1,'b':1,'c':3})=={'a':150,'b':150,'c':300},'tie')
    with closing(sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True)) as db:
        registered=db.execute("select receipt,digest from evidence where receipt like '%/manifest.json' order by receipt").fetchall()
    for path,digest in registered:
        p=Path(path)
        check(sha(p)==digest and p.parent.parent==TARGET,'manifest')
        info=read(p)
        if info['code']!=sha(HERE):continue
        findings=audit(p.parent,info)
        proof=dict(verifier=sha(Path(__file__)),manifest=digest,findings=findings,formal=False,
           scope='在冻结初筛样本内复查价格、年报直接金额、评分集合、百分位、并列、缺口、名次和前20。未独立确认市场资格、供应商品质或预测价值。')
        dest=p.parent/('复算-'+proof['verifier'][:12]+'.json')
        if not dest.exists():write(dest,proof)
        check(read(dest)==proof,'verification receipt')
        record('07T.'+info['line'],dest)
        print(p.parent.name,findings,flush=True)
