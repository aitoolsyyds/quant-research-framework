"""Retain all pre-merger keys and all candidate pairings. No retroactive identity joins or valuation approvals."""
from pathlib import Path
from collections import Counter,defaultdict
from datetime import date
import re
from center import M,V,guard,check,sha,read,external_output_lock
from governance import PLAN,WORK,RULE
from evidence import save_new
from normalize import connect
from fiscal_amounts import OUT as AM
from merger_quarter_screen import REPORT as SCREEN,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'合并前披露与年度对账'/sha(SCRIPT)[:16]
REPORT=OUT/'逐期.json'
POLICY=dict(BASE,目标='逐个复查合并前会计期间及跨期金额。将原报和重述版本分开，检测四季合计与年报不一致。',
 范围='冻结快照中831个合并代码、涉及的全部合并前财报六维度。逐条归并重述键与所有原报对应关系，未匹配和没有季度记录的代码不丢弃。',
 输入='7j 原始筛查、67个源分区、已有37个财务资产对照分区和逐年回执。',
 判断规则='以原表四列主键定位。按同一代码和财政年度将MRQ与MRY对应。要求Q1到Q4及FY各唯一，期末严格递增，Q4与FY同日，前后季差75至105天。缺失不填零。收入、成本、毛利分别计算差额。重述值日期不得当作披露时间。',
 业务边界='财季长度只作常规口径匹配，过渡期、跨主体、币种、合并日、到达时点仍需证明。差额不等同错误。AR列按原报时点分别保留，不选择最近版本拼成历史。',
 输出='六维度原始键金额和资产证据，年度检查、合并日期前后报告分布、原重述配对集合及未配对键。只读，全部未授予用途资格。',
 独立验收='对照源包，独立用 SQL 核验财期和金额，按原始行号及合并事件核对。对重复期、缺失、错位、零值和历史案例做反向断言。')
FLOW=('revenue','cor','gp')
def annual(group):
    by=defaultdict(list)
    for x in group:by[x['fiscalperiod'][-2:]].append(x)
    labels=['Q1','Q2','Q3','Q4','FY']
    result=dict(keys=sorted(x['key'] for x in group),missing=[l for l in labels if not by[l]],multi=[l for l in labels if len(by[l])>1])
    if result['multi']:return dict(result,state='MULTIPLE')
    if result['missing']:return dict(result,state='INCOMPLETE')
    periods=[by[l][0] for l in labels]
    days=[date.fromisoformat(x['key'][3]) for x in periods]
    if days[3]!=days[4] or any(not 75<=(b-a).days<=105 for a,b in zip(days,days[1:4])):
        return dict(result,state='IRREGULAR')
    gaps={}
    for name in FLOW:
        vals=[p[name] for p in periods]
        gaps[name]=None if not all(v!='' for v in vals) else sum(map(int,vals[:4]))-int(vals[4])
    if any(v not in (0,None) for v in gaps.values()):state='DIFFERENCE'
    elif None in gaps.values():state='FIELD_GAP'
    else:state='ARITHMETIC_MATCH'
    return dict(result,state=state,difference=gaps)
def tests():
    q=[dict(key=['S','MRQ' if i<5 else 'MRY',s,s],fiscalperiod='2025-'+('Q'+str(i) if i<5 else 'FY'),
      revenue='0',cor='0',gp='0') for i,s in enumerate(['2025-03-31','2025-06-30','2025-09-30','2025-12-31','2025-12-31'],1)]
    check(annual(q)['state']=='ARITHMETIC_MATCH' and annual(q+q[:1])['state']=='MULTIPLE' and annual(q[:-1])['state']=='INCOMPLETE','完整性')
    check(annual(q[:-1]+[dict(q[-1],gp='')])['state']=='FIELD_GAP' and annual(q[:-1]+[dict(q[-1],gp='-1')])['difference']['gp']==1,'字段')
    check(annual(q[:-1]+[dict(q[-1],key=q[-2]['key'][:3]+['2026-01-01'])])['state']=='IRREGULAR','日期')
def load(z):
    cfg=read(AM/'范围.json')
    roll=read(AM/'逐键汇总.json')
    funds={f:h for f,h in z['partitions'].items() if '/fundamentals/' in f}
    check(cfg['plan']==sha(PLAN) and cfg['files']==funds and roll['binding']==sha(AM/'范围.json'),'财务分区')
    parts={}
    for k,h in roll['parts'].items():
        r=AM/k/'回读.json'
        f=r.parent/'金额.parquet'
        check(sha(r)==h and read(r)['binding']==roll['binding'] and sha(f)==read(r)['values'],'年度资产分区')
        parts[str(f)]=read(r)['values']
    check(len(parts)==len(funds)==37 and all(sha(Path(f))==h for f,h in z['partitions'].items()),'原件')
    with connect() as db:
        db.read_parquet(list(funds),hive_partitioning=False).create_view('f')
        db.read_parquet(list(parts),hive_partitioning=False).create_view('a')
        db.execute("create temp table events as select x[1] t,x[2] dt from unnest(?::varchar[][]) items(x)",(list(map(list,z['events'].items())),))
        db.execute("""create temp table target as select f.*,dt from f join events on f.ticker=events.t where reportperiod<dt""")
        n=db.execute('select count(*) from target').fetchone()[0]
        cur=db.execute("""select f.ticker,f.dimension,f.date,f.reportperiod,f.fiscalperiod,f.calendardate,f.lastupdated,
                f.assets,f.revenue,f.cor,f.gp,f.fxusd,a.cik,a.cik_size,a.link_state,a.security_id,a.currency,
                a.possible_id,a.form,a.unit,cast(a.amount as varchar) as amount,a.result,a.original
            from target f join a using(ticker,dimension,date,reportperiod)
            where a.field='assets' order by 1,2,3,4""")
        names=[y[0] for y in cur.description]
        records={}
        for row in cur.fetchall():
            key=row[:4]
            x=dict(zip(names[4:],row[4:]))
            original=x.pop('original')
            check(key not in records and (original or '')==x['assets'] and
               re.fullmatch(r'\d{4}-(Q[1-4]|FY)',x['fiscalperiod']),'金额或财期')
            records[key]=dict(key=list(key),**x)
        check(len(records)==n,'财务记录丢失')
    return records,parts
def run():
    guard(OUT,3<<30)
    tests()
    check(sha(SCREEN)=='b273f6cb269e5e5c2ac77629b25e9690bff035672916159c69d964616ab3ae5f','冻结范围')
    z=read(SCREEN)
    records,parts=load(z)
    dim=Counter();timing=Counter();states=Counter()
    groups=defaultdict(list)
    for k,x in records.items():
        t,d,day,period=k
        dim[d]+=1
        if d.startswith('AR'):
            timing[d+('_AFTER' if day>z['events'][t] else '_ON' if day==z['events'][t] else '_BEFORE')]+=1
        if d in ('MRQ','MRY'):
            check(x['fiscalperiod'].endswith('FY')==(d=='MRY'),'期间标签')
            groups[t,x['fiscalperiod'][:4]].append(x)
    check(dim['MRQ']==8032 and dim['ARQ']==7940 and len(records)==36661,'期数')
    years={}
    for (ticker,fy),group in sorted(groups.items()):
        result=annual(group)
        states[result['state']]+=1
        years.setdefault(ticker,{})[fy]=result
    pairs=defaultdict(list)
    checks=Counter()
    for t,d,day,period,asset,gp,md,mp,ma,mgp,days in z['signals']:
        ar=(t,d,day,period);mr=(t,'MRQ',md,mp)
        a=records[ar];m=records[mr]
        check((a['assets'],a['gp'],m['assets'],m['gp'])==(asset,gp,ma,mgp) and a['cik']==m['cik'],'筛查金额')
        pairs[mr].append(list(ar))
        checks[a['result']]+=1
    unpaired={tuple(k) for k in z['unmatched']}
    check(unpaired<=records.keys() and not unpaired.intersection(pairs) and not any(tuple(a) in unpaired for arr in pairs.values() for a in arr),'遗漏候选')
    check(len(pairs)==1092 and sum(checks.values())==1139 and len(unpaired)==1557,'对账')
    check(years['EVRL']['2025']['difference']==dict(gp=535000,revenue=8546000,cor=8011000),'半年重复对照')
    doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,program=sha(SCRIPT),policy=POLICY,screen=sha(SCREEN),
      amount_summary=sha(AM/'逐键汇总.json'),parts=parts,records=list(records.values()),dimensions=dict(dim),timing=dict(timing),
      annual=years,states=dict(states),pairs=[dict(mrq=list(k),arq=v) for k,v in sorted(pairs.items())],asset_checks=dict(checks),
      unmatched=z['unmatched'],no_quarters=z['no_quarters'],corrected=0,eligible=False)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(REPORT,doc),states,checks,timing)
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
