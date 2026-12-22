"""Compare each diagnostic tied to a later acceptance with the preceding ART, without changing inputs."""
import bisect
from collections import Counter,defaultdict
from fractions import Fraction
from pathlib import Path
from datetime import date,datetime
import hashlib
from zoneinfo import ZoneInfo

from center import M,V,guard,external_output_lock,sha,read,check
from evidence import save_new,acquisition
from governance import PLAN,RULE,WORK
from daily_late import OUT as LATE, POLICY as PRIOR
from daily_exposure import OUT as BASE
from daily_rebuild import OUT as MAIN,RAW,FIELDS,by_year,STATUS
from normalize import connect

SCRIPT=Path(__file__)
OUT=WORK/'每日疑似提前引用'/sha(SCRIPT)[:16]
POLICY=dict(PRIOR,目标='区分同一数值可能来自前季、当季或均不能解释，量化真正需要追查的逐日字段。',
    范围='所有 AFTER_DAY 调查键。对七项全部比较，不通过删除缺价、异常金额、不同版本或单日观察来缩小范围。',
    输入='同一冻结 D003、D005、D006，按 ART 的登记顺序取当前诊断和严格前一份。附两版候选的 SEC 时间线索。',
    输出='按逐日键保留前后两份时点、期间、全部字段状态、交叉分类、研究区间和受影响股数。',
    判断规则='同一价格，使用两份财报分别以有理数重建。仅双方可比且一方小于半格、另一方大于半格时记单边解释。半格单列。',
    核验依据='原每日核对全精度基线。两份均无法解释时不选较近值。旧版可匹配不能代替时点与连续性的核实。',
    修复边界='每日表可能使用其他来源，不假定候选报告是其实际输入，不用数值相似选择版本或改数。',
    业务边界='仅候选引用诊断。前一份指登记顺序，未必为当时可用版本。禁止把关联键、诊断一致或无变化当作当时已公开。',
    容差='严格以有理数比较绝对差和 1/20。价格与股数保持原精度。无中途舍入。',
    独立验收='逐日从规范分区重新计算，双向核对 6z.3 的逐项状态与 6z.6 的全部键。回查临界值、负分母和无前版。',
    完成条件='全部登记受影响键有两路对照。未证实到达、独立价格、主体等，保持限制。')
NY=ZoneInfo('America/New_York')

def compute(price,obs,data):
    def status(i):
        if not obs[i]:
            return 4
        if not price:
            return 5
        if Fraction(price)<=0:
            return 11
        if data is None:
            return 6
        shares,factor,debt,cash,*rest=[Fraction(v) if v else None for v in data]
        if not shares or shares<=0 or not factor or factor<=0:
            return 7
        top=Fraction(price)*shares*factor
        if i in (1,5,6):
            if debt is None or cash is None:
                return 8
            top+=debt-cash
        base=1000000 if i<=1 else rest[i-2]
        if base is None:
            return 9
        if base==0:
            return 10
        gap=abs(Fraction(obs[i])-top/base)
        return 0 if not gap else 1 if gap<Fraction(1,20) else 2 if gap==Fraction(1,20) else 3
    return [status(i) for i in range(7)]

def label(a,b):
    if max(a,b)>3:
        return 'MISSING'
    if 2 in (a,b):
        return 'TIE'
    if a==b==3:
        return 'NEITHER'
    if a==3:
        return 'PREVIOUS_ONLY'
    if b==3:
        return 'CURRENT_ONLY'
    return 'BOTH'

def checks():
    base=['1000000','1','0','0','-1000000','0','','1000000','1000000']
    values=['1','1','-1.1','0','0','1.05','']
    check(compute('1.05',values,base)==[2,2,2,10,9,0,4] and compute('1',values,None)==[6]*6+[4],'ratio controls')
    check(label(2,0)=='TIE' and label(9,1)=='MISSING' and label(0,3)=='CURRENT_ONLY' and label(3,1)=='PREVIOUS_ONLY','classes')

def population():
    cfg=read(MAIN/'范围.json')
    base=BASE/'时间和依赖证据.json'
    idx=read(base)
    todo=read(LATE/'范围.json')
    check(sha(base)==todo['prior'] and sha(PLAN)==idx['plan']==cfg['plan']==todo['plan'] and
          idx['reports']==sha(BASE/'报表关联.parquet') and cfg['codes']==STATUS and cfg['fields']==FIELDS,'lineage')
    wanted={}
    for j in todo['jobs']:
        for day in j['observations']:
            key=(j['ticker'],day)
            check(key not in wanted,'repeated key')
            wanted[key]=j
    check(len(wanted)==idx['time']['AFTER_DAY'],'denominator')
    proof=acquisition()['tables']
    inputs={}
    for t in ('daily','stocks','fundamentals'):
        files=cfg['inputs'][t]
        manifest=read(Path(next(iter(files))).parents[3]/'manifest.json')
        check(files==manifest['files'] and manifest['sha256']==proof[t]['sha256'],'file authority')
        years={day[:4] for _,day in wanted}
        inputs[t]={p:h for p,h in files.items() if t=='fundamentals' or any('/year='+y+'/' in p for y in years)}
        check(all(sha(Path(p))==h for p,h in inputs[t].items()),'input hash')
    refs=[base,MAIN/'范围.json',LATE/'范围.json']
    verify=[]
    exposure=[]
    for y,tag in idx['parts'].items():
        f=BASE/y/'回读.json'
        loc=f.parent/'暴露.parquet'
        check(sha(f)==tag and read(f)['file']==sha(loc),'exposure')
        exposure.append(str(loc))
        if y in years:
            primary=MAIN/y/'回读.json'
            baseline=primary.parent/'每日核对.parquet'
            check(read(primary)['binding']==sha(MAIN/'范围.json') and sha(baseline)==read(primary)['sha256'],'baseline')
            refs.append(primary)
            verify.append(str(baseline))
    return wanted,dict(version=RULE,plan=sha(PLAN),snapshot=V,program=sha(SCRIPT),policy=POLICY,inputs=inputs,
        references={str(p):sha(p) for p in refs},exposure=exposure,baseline=verify,values=RAW,fields=FIELDS,codes=STATUS)

def measure(d,wanted,cfg):
    d.execute("create temp table targets(sym varchar,day varchar,primary key(sym,day))")
    d.executemany('insert into targets values (?,?)',list(wanted))
    for name,paths in cfg['inputs'].items():
        d.read_parquet(list(paths),hive_partitioning=False).create_view(name)
    d.read_parquet(cfg['exposure'],hive_partitioning=False).create_view('x')
    d.read_parquet(cfg['baseline'],hive_partitioning=False).create_view('b')
    d.read_parquet(str(BASE/'报表关联.parquet')).create_view('reg')
    observed=d.execute("""select ticker,trade_day::varchar,filed::varchar,period::varchar from x where timing='AFTER_DAY'""").fetchall()
    check(Counter(observed)==Counter((t,day,j['day_key'],j['period_end']) for (t,day),j in wanted.items()),'exposure identity')
    hist=defaultdict(list)
    dates=defaultdict(list)
    for t,date_,period,cik,sec,acc,stamp,reason,*facts in d.execute(f"""
        select f.ticker,f.date,f.reportperiod,r.cik,r.security_id,r.possible_id,r.accepted_utc,r.clock_source,
               {','.join('f.'+v for v in RAW)}
        from fundamentals f join reg r on r.ticker=f.ticker and f.date=r.filed::varchar and f.reportperiod=r.period::varchar
        where f.dimension='ART' and f.ticker in (select sym from targets) order by 1,2""").fetchall():
        check(not dates[t] or dates[t][-1]<date_,'nonunique ART')
        hist[t].append((dict(filed=date_,period=period,cik=cik,security_id=sec,acc=acc,accepted=stamp,source=reason),facts))
        dates[t].append(date_)
    check(d.execute("""select count(*) from fundamentals where dimension='ART' and ticker in (select sym from targets)""").fetchone()[0]
          ==sum(map(len,hist.values())),'ART population')
    raw=d.execute(f"""select t.sym,t.day,p.close,b.filed::varchar,b.period::varchar,
          {','.join('s.'+k for k in FIELDS)},{','.join('b.'+k for k in FIELDS)}
          from targets t join daily s on s.ticker=t.sym and s.date=t.day
          left join stocks p on p.ticker=t.sym and p.date=t.day
          join b on b.ticker=t.sym and b.trade_day::varchar=t.day order by 1,2""").fetchall()
    check(Counter((r[0],r[1]) for r in raw)==Counter(wanted.keys()),'key conservation')
    for t,day,price,cur_day,cur_end,*vals in raw:
        j=wanted[t,day]
        idx=bisect.bisect_right(dates[t],day)-1
        check(idx>=0,'no ART')
        cur,facts=hist[t][idx]
        prev,older=hist[t][idx-1] if idx else (None,None)
        check((cur_day,cur_end,cur['acc'],cur['cik'],cur['accepted'])==
              (cur['filed'],cur['period'],j['acc'],j['cik'],j['accepted_utc']),'filing binding')
        a=compute(price,vals[:7],facts)
        b=compute(price,vals[:7],older)
        check(a==vals[7:],'diagnostic mismatch')
        labels=[label(x,y) for x,y in zip(a,b)]
        sides={v for v in labels if v.endswith('_ONLY')}
        choice='MIXED' if len(sides)==2 else next(iter(sides),'UNRESOLVED')
        time='NO_PREVIOUS'
        if prev:
            time='UNKNOWN'
            if prev['accepted']:
                actual=datetime.fromisoformat(prev['accepted']).astimezone(NY)
                if actual.time().isoformat()!='00:00:00':
                    time='EARLIER_DAY' if actual.date().isoformat()<day else 'SAME_OR_LATER'
        yield dict(ticker=t,day=day,report=cur,prior=prev,prior_time=time,current_code=a,prior_code=b,
                   results=labels,direction=choice,research='2015-01-01'<=day<='2025-12-31',eligible=False)

def run():
    guard(OUT,4<<30)
    checks()
    wanted,cfg=population()
    OUT.mkdir(exist_ok=True,parents=True)
    rule=save_new(OUT/'范围.json',cfg)
    with connect() as d:
        rows=list(measure(d,wanted,cfg))
    check(sha(SCRIPT)==cfg['program'] and len(rows)==len(wanted),'coverage')
    digest=save_new(OUT/'逐键对照.json',dict(binding=rule,rows=rows))
    profiles={}
    for name,group in [('all',rows),('research',[r for r in rows if r['research']]),
                       ('oct2005',[r for r in rows if r['report']['filed']=='2005-10-09'])]:
        profiles[name]=dict(rows=len(group),reports=len({r['report']['acc'] for r in group}),
           prior=dict(Counter(r['prior_time'] for r in group)),signals=dict(Counter(r['direction'] for r in group)),
           fields={k:dict(Counter(r['results'][i] for r in group)) for i,k in enumerate(FIELDS)})
    check(all(sum(v.values())==p['rows'] for p in profiles.values() for v in p['fields'].values()),'fields')
    print(save_new(OUT/'影响汇总.json',dict(binding=rule,keys=digest,profiles=profiles,eligible=False)),
           {k:(v['rows'],v['reports'],v['signals'],v['prior']) for k,v in profiles.items()})

if __name__=='__main__':
    with external_output_lock(M/'提前引用复核.lock'):
        run()
