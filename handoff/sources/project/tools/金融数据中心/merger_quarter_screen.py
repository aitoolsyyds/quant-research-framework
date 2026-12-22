"""Locate pre-merger cross-issuer risk by paired quarterly assets and gross profit, without conferring identity."""
from pathlib import Path
from datetime import date
from collections import Counter,defaultdict
from decimal import Decimal
import csv,zipfile
from center import guard,check,M,V,read,sha,external_output_lock
from governance import RULE,WORK,PLAN,SNAP
from normalize import connect
from evidence import save_new
from merger_independent import PROOF,POLICY as BASE
from symbol_sources import archives
from version_alias_impact import scope
SCRIPT=Path(__file__)
OUT=WORK/'合并前季度余额及毛利排查'/sha(SCRIPT)[:16]
REPORT=OUT/'全部合并事项.json'
POLICY=dict(BASE,目标='查找与两条已知风险相似的合并前历史季度对。代码仅作检索，不能确认证券或会计主体。',
 范围='当前快照全部spacmerger，每个代码的全部ARQ、MRQ，分别列合并前报告期。含缺失表、缺字段与不匹配情况。按日历日前后31日检索，防止跨期末漏掉五月至六月等差异。',
 判断规则='仅当两期均早于合并日、资产相同且为正、ARQ毛利为明确零、MRQ毛利为非零时提示。保留两个原始键及金额。依次统计合并、季度、匹配对和触发数量。',
 业务边界='不涉及其他合并类型和其他维度。日期窗口只用于本项特征筛查。字段值相同或为零不能证明主体一致或真实为零。未触发也不能给出正确性结论。',
 独立验收='DuckDB读取67个真实分区后，Python独立按两个原 ZIP 重建每对和未匹配键。正反日期差、闭区间、缺失、资产非正、重复期和两个已知例做对照。')
def recent(a,b):
    if not all([a[4],b[4],a[5],b[5]]):return False
    return Decimal(a[4])==Decimal(b[4])>0 and Decimal(a[5])==0 and Decimal(b[5])!=0
def scan(rows,actions):
    q=defaultdict(lambda:defaultdict(list))
    for x in rows:
        if x[3]<actions[x[0]]:q[x[0]][x[1]].append(x)
    candidates=[];keys=set();pairs=0
    for t,group in q.items():
        for a in group['ARQ']:
            for b in group['MRQ']:
                days=(date.fromisoformat(b[3])-date.fromisoformat(a[3])).days
                if abs(days)>31:continue
                pairs+=1
                keys.update([a[:4],b[:4]])
                if recent(a,b):candidates.append(a+b[2:]+(days,))
    return pairs,keys,sorted(candidates)
def regress():
    dt='2001-04-01'
    a=('T','ARQ',dt,dt,'1','0')
    for day,inside in [('2001-02-28',False),('2001-03-01',True),('2001-05-02',True),('2001-05-03',False)]:
        b=('T','MRQ',day,day,'1','-3')
        check(bool(scan([a,b],{'T':'2001-06-01'})[2])==inside,'日期窗口')
        check(not scan([a,b],{'T':day})[2],'合并日')
    for asset,gp in [('1',''),('0','1'),('','1'),('2','1'),('1','0')]:
        check(not recent(a,('T','MRQ',dt,dt,asset,gp)),'反例')
    check(len(scan([a,a[:2]+('2001-04-02',)+a[3:],('T','MRQ',dt,dt,'1','1')],{'T':'2001-06-01'})[2])==2,'版本')
def raw(table,tickers=None):
    ref=archives(table)['snapshot']
    check(sha(Path(ref['path']))==ref['digest'],'原件')
    with zipfile.ZipFile(ref['path']) as f,f.open(table+'.csv') as stream:
        if table=='actions':
            import io
            data=csv.DictReader(io.TextIOWrapper(stream,encoding='utf-8-sig',newline=''))
            check(data.fieldnames==read(SNAP)[table]['fields'],'公司行动列')
            return sorted((r['ticker'],r['date']) for r in data if r['action']=='spacmerger')
        fields=next(csv.reader([stream.readline().decode('utf-8-sig')]))
        check(fields==read(SNAP)[table]['fields'] and fields[0]=='ticker','财报列')
        allowed={t.encode() for t in tickers}
        result=[]
        for line in stream:
            if line.partition(b',')[0].strip(b'"') not in allowed:continue
            vals=next(csv.reader([line.decode()]))
            check(len(fields)==len(vals),'财报行')
            d=dict(zip(fields,vals))
            if d['dimension'] in ('ARQ','MRQ'):result.append(tuple(d[k] for k in ['ticker','dimension','date','reportperiod','assets','gp']))
        return sorted(result)
def run():
    guard(OUT,3<<30)
    regress()
    check(sha(PROOF)=='a57e2c24e771d2bfe7506b82fd36c1e72637209c4734dbd26b039a445200e57d','原件复核')
    meta,_=scope()
    files={}
    with connect() as db:
        for t in ('actions','fundamentals'):
            for path in meta['current'][t]:
                files[path]=sha(Path(path))
                check(files[path]==meta['paths'][path],'分区')
            db.read_parquet(meta['current'][t],hive_partitioning=False).create_view(t)
        events=db.execute("select ticker,date from actions where action='spacmerger' order by 1,2").fetchall()
        actions=dict(events)
        check(len(actions)==len(events)==831 and len(files)==67 and events==raw('actions'),'事件')
        db.execute("""create temp table q as select f.ticker,f.dimension,f.date,f.reportperiod,f.assets,f.gp,e.date as merger
                 from fundamentals f join actions e using(ticker) where e.action='spacmerger' and f.dimension in ('ARQ','MRQ')""")
        rows=db.execute('select * exclude(merger) from q order by 1,2,3,4,5,6').fetchall()
        db.execute("""create temp table pairs as
           select a.ticker,a.dimension,a.date,a.reportperiod,a.assets,a.gp,b.date as mdate,b.reportperiod as mperiod,
           b.assets as massets,b.gp as mgp, datediff('day',a.reportperiod::date,b.reportperiod::date) as days
           from q a join q b on a.ticker=b.ticker where a.dimension='ARQ' and b.dimension='MRQ' and
             a.reportperiod<a.merger and b.reportperiod<b.merger and abs(datediff('day',a.reportperiod::date,b.reportperiod::date))<=31""")
        n=db.execute('select count(*) from pairs').fetchone()[0]
        keys=set(db.execute("select ticker,dimension,date,reportperiod from pairs union select ticker,'MRQ',mdate,mperiod from pairs").fetchall())
        found=sorted(db.execute("""select * from pairs where nullif(assets,'')::bigint=nullif(massets,'')::bigint and nullif(assets,'')::bigint>0
            and nullif(gp,'')::bigint=0 and nullif(mgp,'')::bigint<>0""").fetchall())
    print(len(rows),n,len(found),flush=True)
    physical=raw('fundamentals',actions)
    check(physical==rows and len(set(x[:4] for x in rows))==len(rows),'季度表与原始数据')
    check((n,keys,found)==scan(physical,actions),'匹配对核验')
    check({('EVRL',0),('VESI',30)}<={(x[0],x[-1]) for x in found if x[7]=='2025-06-30'},'已知风险')
    counts={t:Counter() for t in actions}
    unmatched=[]
    for x in rows:
        t,dim,_,day,asset,gp=x
        c=counts[t]
        c[dim]+=1
        if day>=actions[t]:continue
        c[dim+'_before']+=1
        if not asset or not gp:c[dim+'_missing_input']+=1
        if x[:4] not in keys:unmatched.append(list(x[:4]));c[dim+'_unmatched']+=1
    for x in found:counts[x[0]]['signals']+=1
    totals=sum(counts.values(),Counter())
    report=dict(version=RULE,snapshot=V,program=sha(SCRIPT),plan=sha(PLAN),source=sha(PROOF),policy=POLICY,partitions=files,
        raw={k:archives(k)['snapshot']['digest'] for k in ['actions','fundamentals']},events=actions,totals=dict(totals),
        by_symbol={t:dict(c) for t,c in counts.items()},no_quarters=[t for t,c in counts.items() if not c],pairs=n,paired_keys=len(keys),
        unmatched=unmatched,signal_tickers=len({x[0] for x in found}),same_day=sum(x[-1]==0 for x in found),
        fields=['ticker','dimension','date','reportperiod','assets','gp','mrq_date','mrq_period','mrq_assets','mrq_gp','days'],
        signals=[list(x) for x in found],eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(REPORT,report),totals,report['signal_tickers'],report['same_day'])
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
