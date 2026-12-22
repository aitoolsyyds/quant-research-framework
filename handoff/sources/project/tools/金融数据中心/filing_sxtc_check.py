"""Independently count the SXTC raw CSV and read unsegmented consolidated XBRL, without using the visible cell extractor."""
from pathlib import Path
import csv,zipfile,io
from collections import Counter,defaultdict
from decimal import Decimal
from center import M,V,read,sha,check,guard,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from normalize import connect
from filing_revision_replay import parse
from filing_sxtc import META,REPORT,POLICY
SCRIPT=Path(__file__)
OUT=WORK/'关联方与合并金额复验'/sha(SCRIPT)[:16]
PROOF=OUT/'原包与申报复验.json'
MANUAL=[
 (6799871,212155,-2400491,4611535),(4831838,330430,-2458566,2703702),
 (3892583,884990,-1938023,2839550),(2263155,339126,-1350638,1251643),
 (1938058,33621,-1545408,426271),(1900737,27760,-1374526,553971),
 (1736606,4301,-1373480,367427),(1138011,41,-889350,248702)]
def run():
    guard(OUT,4<<30)
    check(sha(REPORT)=='8ebd33b2d8b561a7696e412af92b72fabedd65817a03969857d11aaec03b300e','受验件')
    x=read(REPORT);check(sha(META)==x['meta'],'源')
    meta=read(META);z=Path(read(M/'冻结任务.json')['fundamentals']['path'])
    check(sha(z)==meta['sha256'],'ZIP')
    with zipfile.ZipFile(z) as archive,archive.open('fundamentals.csv') as f:
        r=csv.reader(io.TextIOWrapper(f,encoding='utf-8',newline=''))
        names=next(r);i=names.index('ticker');raw=[];lines=[]
        check(names==meta['fields'] and len(set(names))==len(names),'表头')
        for n,row in enumerate(r,1):
            if row[i]=='SXTC':
                check(len(row)==len(names),'字段数')
                raw.append(tuple(row));lines.append(n+1)
        check(n==meta['rows']==3245355 and len(raw)==92,'原始分母')
    with connect() as db:
        db.read_parquet(list(meta['files']),hive_partitioning=False).create_view('r')
        rows=db.execute("select * from r where ticker='SXTC'").fetchall()
    check(Counter(raw)==Counter(rows),'ZIP 与 Parquet')
    keys=tuple(x['records'][0]['row'])
    check(Counter(tuple(r[names.index(k)] for k in keys) for r in raw)==Counter(tuple(s['row'][k] for k in keys) for s in x['records']),'源记录')
    docs={};seen=set()
    tags={'Revenues':'revenue','RevenueFromContractWithCustomerIncludingAssessedTax':'revenue','RevenueFromContractWithCustomerExcludingAssessedTax':'revenue','CostOfRevenue':'cor','GrossProfit':'gp'}
    for v in x['records']:
        row=v['row'];y=int(row['reportperiod'][:4])
        check(not v['eligible'],'隔离')
        if row['dimension']!='ARY' or y<2019:
            check(v['proposal'] is None,'范围');continue
        check(y not in seen,'重复');seen.add(y)
        third,part,cost,profit=MANUAL[y-2019]
        want=dict(revenue=profit-cost,cor=-cost,gp=profit)
        check(want['revenue']==third+part and [want['revenue'],third,part,cost,profit]==x['amounts'][row['reportperiod']],'手录')
        check([int(row[k]) for k in ('revenue','cor','gp')]==[part,cost,part-cost],'原件')
        acc=v['proposal']['acc'];d=x['documents'][acc];ref=d['ref'];p=Path(ref['path'])
        check(sha(p)==ref['digest'] and acc in p.name and d['key'][2]==row['date'],'申报')
        seq,digest,cx,units,obs,head,total=parse(p.read_bytes(),tags)
        facts=defaultdict(list)
        for pos,ns,tag,a,s in obs:
            c=cx[a['contextRef']]
            if (not c.get('dim') and c.get('identifier')=='0001723980' and c.get('startDate')==f'{y-1}-04-01'
              and c.get('endDate')==f'{y}-03-31' and units.get(a.get('unitRef'))==['USD'] and ns.startswith('http://fasb.org/us-gaap/')):
                facts[tags[tag]].append([pos,ns,tag,a,s])
        check(set(facts)==set(want) and all({Decimal(a[-1]) for a in facts[k]}=={m} and v['proposal'][k]==m for k,m in want.items()),'申报金额')
        check(not v['proposal']['applied'] and want['revenue']+cost==profit and want['revenue']-cost!=profit and part-cost!=profit,'方向反例')
        docs[acc]=dict(year=y,sha=ref['digest'],xml=digest,facts=dict(facts),expected=want)
    check(seen==set(range(2019,2027)) and len(docs)==8,'年度')
    result=dict(snapshot=V,version=RULE,plan=sha(PLAN),program=sha(SCRIPT),policy=POLICY,source=sha(REPORT),zip=str(z),
      digest=meta['sha256'],rows=n,lines=lines,identical=len(raw),fields=len(names),documents=docs,eligible=False,applied=0)
    OUT.mkdir(parents=True,exist_ok=True)
    print(save_new(PROOF,result),len(raw),len(names),len(docs));check(read(PROOF)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
