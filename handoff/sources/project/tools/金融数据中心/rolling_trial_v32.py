"""C-grade daily turnover replay from locked historical inputs, never opens returns."""
import argparse
import csv
import gzip
from collections import Counter
from decimal import Decimal, localcontext
from itertools import groupby
from pathlib import Path
from tempfile import TemporaryDirectory

from center import M, sha, read, check, guard, write, external_output_lock
from normalize import connect
from trial_risk_v32 import CAL
from trial_v32 import TARGET, bind, csvfile, record, task_check

HIST = TARGET.parent/'V3.2历史诊断/51c484295f7d9f7b'
SOURCE = HIST/'独立复核-223fe04b6a7c/历史排名核对.json'
CODE = Path(__file__).resolve()
COLUMNS = ['交易日','起点','池内','新进','退出','代码变化','可评分','因缺口留空','十日连续复用','起算预热','重新取点',
           '追涨换入','反转换入','并列涉及','追涨前20永久ID','反转前20永久ID']


def pinned():
    task_check()
    pins = {}
    bind(CAL,'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14',pins)
    bind(SOURCE,'193f80f99501dcde259926dbedd02b40c99823c69443327222814954c06fdab8',pins)
    report = read(SOURCE)
    check(not report['formal'] and not report['returns_read'],'sealed')
    parts = {}
    for year in range(2015,2026):
        receipt = HIST/str(year)/'核对.json'
        bind(receipt,report['parts'][str(year)],pins)
        name = '每日诊断.parquet'
        parts[year] = bind(receipt.parent/name,read(receipt)['files'][name],pins)
    with gzip.open(CAL,'rt') as f:
        dates = [r['session_date'] for r in csv.DictReader(f)]
    check(dates==sorted(set(dates)),'duplicate calendar')
    lookup = {d:dates[i-10] for i,d in enumerate(dates) if '2015'<=d[:4]<='2025'}
    check(len(lookup)==2766,'calendar coverage')
    return pins, parts, lookup


def rebuild(values, reference, reverse):
    # Sort permanent IDs first so both directions keep the same stable tie order.
    ordered = sorted(sorted(values),key=values.get,reverse=reverse)
    n = len(ordered)
    ties = 0
    i = 0
    for _,group in groupby(ordered,values.get):
        ids = list(group)
        size = len(ids)
        if size>1:
            ties += size
        expected = 50*(2*n-2*i-size+1)
        for j,s in enumerate(ids,i+1):
            pos,score = reference[s][:2] if reverse else reference[s][2:]
            check(pos==j and abs(score-expected/n)<1e-9,'rank mismatch')
        i += size
    return ordered[:20],ties


def roll(state, day, lag, entries):
    history = state['days']
    prior = history[-1][1] if history else {}
    if len(history)==10:
        check(history[0][0]==lag,'calendar lag')
    current, values, reference = {},{},{}
    count = Counter()
    events = []
    for d,s,t,origin,x,y,gap,grade,raw,up,up_score,down,down_score in entries:
        check(d==day and origin==lag and s and s not in current and grade in ('C','D'),'key or date')
        same = s in prior and prior[s][0]==t
        if s not in prior and history:
            count['in']+=1
            events.append([day,s,'进入初筛池','',t])
        if s in prior and not same:
            count['rename']+=1
            events.append([day,s,'代码变化',prior[s][0],t])
        streak = min(prior[s][2]+1,11) if same else 1
        current[s] = [t,y,streak]
        if gap is not None:
            check(up is None and down is None and up_score is None and down_score is None,'gap leaked')
            continue
        check(grade=='C' and x and y and min(x,y)>0,'invalid price')
        if streak==11 and t:
            cached = history[0][1][s]
            check(cached[0]==t and cached[1]==x,'same ID price mismatch')
            x = cached[1]
            count['cache']+=1
        elif len(history)<10:
            count['warm']+=1
        else:
            count['refresh']+=1
            events.append([day,s,'窗口不连续，按冻结起点重取',lag,t])
        ratio = Decimal(str(y))/Decimal(str(x))
        check(abs(float((ratio-1)*100)-raw)<=max(1e-9,abs(raw)*1e-10),'ROC mismatch')
        values[s] = ratio
        reference[s] = up,up_score,down,down_score
    removed = sorted(prior.keys()-current.keys())
    events.extend([day,s,'退出初筛池',prior[s][0],''] for s in removed)
    up,ties = rebuild(values,reference,True)
    down,_ = rebuild(values,reference,False)
    changes = [len(set(ids)-set(state[name])) if history else None for name,ids in [('up',up),('down',down)]]
    state.update(days=(history+[[day,current]])[-10:],up=up,down=down)
    summary = [day,lag,len(current),count['in'],len(removed),count['rename'],len(values),len(current)-len(values),
               count['cache'],count['warm'],count['refresh'],*changes,ties,' '.join(up),' '.join(down)]
    return summary,events


def stream(db,path):
    source=db.execute("""select d,sid,ticker_hint,lag_day,x,y,roc_gap,diagnostic_grade,roc_raw,
        up_pos,up_score,down_pos,down_score from read_parquet(?) order by d,sid""",[path])
    while batch:=source.fetchmany(32000):
        yield from batch


def run(resume):
    pins,parts,lookup = pinned()
    code = sha(CODE)
    root = HIST/('跨日换池-'+code[:12])
    guard(root,1<<30)
    root.mkdir(exist_ok=True)
    state={'days':[],'up':[],'down':[]}
    totals=Counter()
    prior=sha(SOURCE)
    year_hashes={}
    with connect() as db,localcontext() as ctx:
        ctx.prec=52
        for year,path in parts.items():
            dest=root/str(year)
            receipt=dest/'换池核对.json'
            expected=[d for d in lookup if d.startswith(str(year))]
            if not resume or not receipt.exists():
                summaries,events=[],[]
                for d,batch in groupby(stream(db,path),lambda r:r[0]):
                    check(d==expected[len(summaries)],'calendar sequence')
                    row,detail=roll(state,d,lookup[d],batch)
                    summaries.append(row)
                    events.extend(detail)
                check(len(summaries)==len(expected),'session loss')
                sums={k:sum(r[i] or 0 for r in summaries) for i,k in enumerate(COLUMNS) if 2<=i<14}
                with TemporaryDirectory(dir=root) as scratch:
                    tmp=Path(scratch)/'period'
                    tmp.mkdir()
                    csvfile(tmp/'每日换池.csv',[COLUMNS]+summaries)
                    csvfile(tmp/'变化及重取.csv',[['日期','永久ID','处理','原代码或起点','现代码']]+events)
                    write(tmp/'检查点.json',state)
                    proof=dict(code=code,prior=prior,year=year,input=pins[path],days=len(expected),sums=sums,
                               files={f.name:sha(f) for f in sorted(tmp.iterdir())})
                    write(tmp/receipt.name,proof)
                    guard(dest)
                    if not dest.exists():
                        tmp.rename(dest)
                    check(read(receipt)==proof,'rerun drift')
            proof=read(receipt)
            check(proof['code']==code and proof['prior']==prior and proof['input']==pins[path] and
                  proof['year']==year and proof['days']==len(expected) and
                  set(proof['files'])=={'每日换池.csv','变化及重取.csv','检查点.json'} and
                  all(sha(dest/n)==h for n,h in proof['files'].items()),'year mismatch')
            state=read(dest/'检查点.json')
            check([d for d,v in state['days']]==expected[-10:],'tail dates')
            prior=sha(receipt)
            year_hashes[str(year)]=prior
            totals.update(proof['sums'])
            print(year,proof['sums']['可评分'],proof['sums']['重新取点'],flush=True)
    check(totals['池内']==7265747 and totals['可评分']==5140275 and
          totals['十日连续复用']+totals['起算预热']+totals['重新取点']==totals['可评分'],'totals')
    check(sha(CODE)==code and all(sha(Path(p))==v for p,v in pins.items()),'source drift')
    doc=dict(code=code,inputs=pins,years=year_hashes,totals=dict(totals),sessions=len(lookup),transitions=len(lookup)-1,
             grade='C',formal=False,returns_read=False,scope='沿用历史诊断池、缺口及冻结行情端点，按交易日日历滚动验证短线双榜。仅核实程序及覆盖，非当时实际到达或真实每日更新。')
    out=root/'跨日核对.json'
    if not out.exists():
        write(out,doc)
    check(read(out)==doc,'summary drift')
    record('05',out)
    print(out,sha(out),dict(totals))


if __name__=='__main__':
    cli=argparse.ArgumentParser()
    cli.add_argument('--resume',action='store_true')
    args=cli.parse_args()
    with external_output_lock(M/'V3.2.lock'):
        run(args.resume)

