"""Replay the daily diagnostic on the separately rebuilt data via report intervals and exact integer bounds."""
import argparse
from collections import Counter
from pathlib import Path
import tempfile
from center import M,V,guard,read,sha,check,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from normalize import connect
from daily_rebuild import OUT as FIRST, POLICY as PRIOR, source

SCRIPT=Path(__file__)
OUT=WORK/'每日基本面区间复核'/sha(SCRIPT)[:16]
COLUMNS='marketcap ev pb ps pe evebit evebitda'.split()
POLICY=dict(PRIOR,目标='从断网重建的三张表独立核刚性数值规则与所有时间关联，查清市值显示取整对企业价值的解释范围。',
 核验依据='复核离线 ZIP 重建与原始分区双向比对证据，使用有结束日的报告区间替代逐日追溯。数值上改用有符号的左右区间边界。',
 判断规则='独立核全部七项。另按复算市值先取最近十万美元，再加净债务。中点、输入不足分别单列。先取整与原式均保留，不按单行结果选择公式。',
 输出='每年原分区、重建分区和原校验文件摘要，原式状态与二次取整的交叉表和逐键记录。保留差异归属。',
 独立验收='完整主键双向对账，核所有数值及报告日期、期间、回退、同日标记。独立反例覆盖负分母、空值、半格、极值和舍入先后。',
 完成条件='原始复算程序与独立区间实现全数一致也仅为内部口径诊断。时点、标识及原始金额均未因此获准。')
ALTERNATE=['INSIDE','TIE','OUTSIDE','MC_TIE','INCOMPLETE']
SCALE=10**18

def sources():
    original=source()
    scope=FIRST/'范围.json'
    check(read(scope)==original and original['fields']==COLUMNS,'formula scope')
    evidence=max(FIRST.glob('逐年汇总-*.json'),key=lambda p:len(read(p)['parts']))
    report=read(evidence)
    check(report['binding']==sha(scope) and not report['missing'] and report['stats']['rows']==original['expected'],'first stage')
    proof=WORK/'覆盖边界/Q01下载完整性.json'
    refs=read(proof)['inputs']
    file,=[Path(p) for p in refs if p.endswith('/离线数据比对.json')]
    summary=read(file)
    base=file.parent.parent
    built=base/'重建清单.json'
    check(sha(file)==refs[str(file)] and summary['plan']==sha(PLAN) and summary['build']==sha(built)
      and summary['network']=='DENIED' and not summary['source_only'] and not summary['recovered_only'],'offline build')
    paths={}
    for t in ['daily','stocks','fundamentals']:
        inputs=base/t/'rebuild.json'
        check(sha(inputs)==read(built)['tables'][t],'source manifest')
        paths[t]={}
        for name,rec in read(inputs)['parts'].items():
            test=file.parent/(t+'-'+name+'.json')
            p=inputs.parent/rec['file']
            values=read(test)
            check(sha(test)==summary['files'][test.name] and values['binding']['build']==sha(built) and
                  values['binding']['original'] in original['inputs'][t].values() and values['binding']['recovered']==rec['sha256']==sha(p)
                  and values['metrics']['rows']==rec['rows'] and not values['metrics']['reference_only'] and
                  not values['metrics']['recovered_only'],'raw replay')
            paths[t][name.removeprefix('year=')]=str(p)
    check(set(report['parts'])==set(paths['daily']),'intervals')
    return dict(policy=POLICY,plan=sha(PLAN),version=RULE,snapshot=V,program=sha(SCRIPT),formula=sha(scope),
          first=str(evidence),receipt=sha(evidence),offline=str(file),basis=sha(file),paths=paths,alternate=ALTERNATE)

def compare(field,amount,den):
    val='o_'+field
    lhs=f"if({den}<0,-20::hugeint,20::hugeint)*{amount}"
    rhs=f"abs({den})"
    return f"""(case when {val} is null then 4 when px is null then 5 when px<=0 then 11
       when start_day is null then 6 when qty is null or qty<=0 then 7
       {'when debt_balance is null then 8' if amount=='enterprise' else ''}
       when {den} is null then 9 when {den}=0 then 10
       when {lhs}=2::hugeint*{val}*{rhs} then 0
       when {lhs}<(2::hugeint*{val}-1)*{rhs} or {lhs}>(2::hugeint*{val}+1)*{rhs} then 3
       when {lhs}=(2::hugeint*{val}-1)*{rhs} or {lhs}=(2::hugeint*{val}+1)*{rhs} then 2
       else 1 end)::utinyint"""

def alternative():
    # One tick is USD 100,000. Preserve the half-tick instead of guessing a tie breaker.
    return """case when o_ev is null or px is null or px<=0 or qty is null or qty<=0 or debt_balance is null then 4
       when mc%100000000000000000=50000000000000000 then 3
       when abs(o_ev*100000::hugeint-debt_balance-((mc+50000000000000000)//100000000000000000)*100000)<50000 then 0
       when abs(o_ev*100000::hugeint-debt_balance-((mc+50000000000000000)//100000000000000000)*100000)=50000 then 1
       else 2 end"""

def controls(d):
    trial=d.execute(f"""select {compare('pe','mc','den')} from
       (select 1 px,1 start_day,1 qty,* from (values (0,0,2),(NULL,4,3),(3,4,0),(-10,2,-2),
          (10,21,20),(10,19,20),(10,106,100),(10,102,100),(10,2,NULL)) z(o_pe,mc,den))""").fetchall()
    check([r[0] for r in trial]==[0,4,10,0,2,2,3,1,9],'independent intervals')
    check(d.execute("""select replace(cast(cast('1493.472' as decimal(28,8)) as varchar),'.','')::bigint,
        replace(cast(cast('3.42e-06' as decimal(28,8)) as varchar),'.','')::bigint,
        replace(cast(cast('5.207328000208293e+15' as decimal(32,4)) as varchar),'.','')::hugeint""").fetchone()==
        (149347200000,342,52073280002082930000),'large and exponent')
    trial=d.execute(f"""select {alternative()} from (select 1 px,1 qty,10 o_ev, * from
        (values (1040000000000000000::hugeint,10001),(1050000000000000000,10),(1000000000000000000,50000),
        (999999999999999999,51000),(1,NULL)) v(mc,debt_balance))""").fetchall()
    check([r[0] for r in trial]==[0,3,1,2,4],'order controls')

def prepare(d,cfg):
    d.read_parquet(list(cfg['paths']['fundamentals'].values()),hive_partitioning=False).create_view('fin')
    income='equityusd revenueusd netinccmnusd ebitusd ebitdausd'.split()
    factors=','.join(f"nullif({k},'')::hugeint*1000000000000 as f{i}" for i,k in enumerate(income))
    d.execute(f"""create temp table spans as select ticker,date start_day,reportperiod as end_period,
        lead(date,1,'9999-12-31') over(partition by ticker order by date) stop_day,
        lag(running) over(partition by ticker order by date)>reportperiod as backward,
        if(nullif(sharesbas,'')::hugeint>0 and sharefactor::decimal(28,8)>0,
        nullif(sharesbas,'')::hugeint*replace(sharefactor::decimal(28,8)::varchar,'.','')::hugeint,null) qty,
        (nullif(debtusd,'')::hugeint-nullif(cashnequsd,'')::hugeint) debt_balance,{factors}
        from (select *,max(reportperiod) over(partition by ticker order by date) running from fin where dimension='ART')""")
    check(not d.execute("select 1 from spans where stop_day<=start_day or end_period>start_day limit 1").fetchone(),'span bounds')

def audit(d,year,folder,cfg,first):
    for table in ['stocks','daily']:
        d.read_parquet(cfg['paths'][table][year],hive_partitioning=False).create_view(table,replace=True)
    d.read_parquet(str(FIRST/year/'每日核对.parquet'),hive_partitioning=False).create_view('prior',replace=True)
    cols=','.join(f"(nullif(b.{k},'')::decimal(19,1)*10)::bigint as o_{k}" for k in COLUMNS)
    terms=[compare(k,('mc' if i in (0,2,3,4) else 'enterprise'),('million' if i<2 else f'f{i-2}'))+' as c'+str(i)
           for i,k in enumerate(COLUMNS)]
    d.execute(f"""create or replace temp table replay as
        with dated as (select b.ticker,b.date as obsdate,start_day,end_period,backward,qty,debt_balance,f0,f1,f2,f3,f4,
        replace(q.close::decimal(32,4)::varchar,'.','')::hugeint as px, {cols}
        from daily b left join stocks q using(ticker,date)
        left join (select * from spans where start_day<='{year}-12-31' and stop_day>'{year}-01-01') f
        on b.ticker=f.ticker and b.date>=f.start_day and b.date<f.stop_day),
        amounts as (select *,{SCALE}::hugeint as million,qty*px as mc,
           qty*px+debt_balance*1000000000000 as enterprise from dated)
        select ticker,obsdate::date trade_day,start_day::date filed,end_period::date as period,
           if(start_day is null,NULL,coalesce(backward,false)) as regressed,
           coalesce(start_day=obsdate,false) same_day,px is null as no_price,
           {','.join(terms)},({alternative()})::utinyint as snapped from amounts""")
    cols='ticker,trade_day,filed,period,regressed,same_day,no_price,'+','.join(COLUMNS)
    for left,right in [('select * exclude(snapped) from replay','select '+cols+' from prior'),
                       ('select '+cols+' from prior','select * exclude(snapped) from replay')]:
        diff=d.execute(left+' except all '+right+' limit 1').fetchone()
        check(diff is None,'difference '+str(diff))
    out=folder/'企业价值顺序.parquet'
    d.execute(f"""copy (select ticker,trade_day,snapped from replay order by ticker,trade_day) to '{out}'
            (format parquet, compression zstd)""")
    d.read_parquet(str(out),hive_partitioning=False).create_view('saved',replace=True)
    check(d.execute('select count(*) from saved').fetchone()[0]==first['stats']['rows'] and
       not d.execute('select ticker,trade_day,snapped from replay except all select * from saved limit 1').fetchone(),'alternate result')
    groups=[list(r) for r in d.execute("""select c0,c1,snapped,same_day,count(*) from replay group by all order by 1,2,3,4""").fetchall()]
    check(sum(v[-1] for v in groups)==first['stats']['rows'],'cross table')
    return groups,sha(out)

def run(years):
    guard(OUT,9<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    cfg=sources()
    binding=save_new(OUT/'规则.json',cfg)
    report=read(Path(cfg['first']))
    check(set(years)<=set(report['parts']),'years')
    parts={}
    joint=Counter()
    with connect() as d:
        controls(d)
        prepare(d,cfg)
        for year,h in report['parts'].items():
            target=OUT/year
            if years and year not in years and not target.exists():
                continue
            prior=FIRST/year/'回读.json'
            data=read(prior)
            check(sha(prior)==h and data['binding']==cfg['formula'] and data['sha256']==sha(prior.parent/'每日核对.parquet'),'stage')
            receipt=target/'原式复核.json'
            if not target.exists():
                guard(target,8<<30)
                with tempfile.TemporaryDirectory(dir=OUT) as td:
                    records,digest=audit(d,year,Path(td),cfg,data)
                    check(sha(SCRIPT)==cfg['program'],'code change')
                    save_new(Path(td)/receipt.name,dict(rule=binding,prior=h,groups=records,rows=data['stats']['rows'],
                             file=digest,difference=0,eligible=False))
                    Path(td).rename(target)
                    print(year,data['stats']['rows'],flush=True)
            content=read(receipt)
            check(content['rule']==binding and content['prior']==h and content['file']==sha(target/'企业价值顺序.parquet')
                   and content['difference']==0 and not content['eligible'],'evidence')
            for m,e,a,s,n in content['groups']:
                joint[(m,e,a,s)]+=n
            parts[year]=sha(receipt)
    total=sum(joint.values())
    full=len(parts)==len(report['parts'])
    if full:
        check(total==report['stats']['rows'],'all daily rows')
    ref='全期复核' if full else '复核-'+'-'.join(sorted(parts))
    report_path=OUT/(ref+'.json')
    print(report_path,save_new(report_path,dict(binding=binding,parts=parts,rows=total,fields=total*7,
       groups=[[*key,n] for key,n in sorted(joint.items())],complete_scope=full,eligible=False)),total,
        sum(n for (m,e,a,s),n in joint.items() if e==3 and a==0),
        sum(n for (m,e,a,s),n in joint.items() if e<2 and a==2))

if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('year',nargs='*')
    with external_output_lock(M/'每日基本面区间复核.lock'):
        run(p.parse_args().year)
