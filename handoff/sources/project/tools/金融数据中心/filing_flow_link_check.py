"""Independently verify original flow gaps, historical use edges and SEC period coverage."""
import json,zipfile
from collections import defaultdict,Counter
from concurrent.futures import ProcessPoolExecutor
from decimal import Decimal
from pathlib import Path
from governance import WORK,PLAN,RULE
from center import M,V,read,sha,check,guard,external_output_lock
from evidence import save_new
from normalize import connect
from filing_flow_links import REPORT,INDEX,USES,SCOPE,source,BOUND,POLICY as BASE
from filing_flow_sources import ROWS,INPUT
from filing_flow_delta import REPORT as PRIOR,PROOF as OVERLAY,DATA
SCRIPT=Path(__file__)
OUT=WORK/'原报差额位置与引用复核'/sha(SCRIPT)[:16]
PROOF=OUT/'核对.json'
POLICY=dict(BASE,独立验收='从 37 个初始分区及增量按原键重算分母和正负、数量级，遍历 660964 条引用，再逐个回查 Companyfacts 成员全部数组。外币、时间、重复标签及零值不省略。')
def audit_part(arg):
    p,bind,keys=arg
    pack=p.with_name('金额.parquet');meta=read(p)
    check(sha(pack)==meta['data'] and meta['binding']==bind,'分区')
    with connect() as db:
        by=defaultdict(dict)
        for c,ns,t,u,j,b,e,a,d,f,x in db.execute('select * from read_parquet(?)',[str(pack)]).fetchall():
            key=ns,t,u,int(j)
            check(key not in by[c],'定位重复')
            by[c][key]=(b,e,a,d,f,Decimal(x))
    check(by.keys()==keys.keys()==meta['sizes'].keys(),'成员')
    n=0
    with zipfile.ZipFile(source) as z:
        for c,targets in keys.items():
            company=json.loads(z.read('CIK'+c+'.json'),parse_float=Decimal)
            check(str(company['cik']).zfill(10)==c and len(by[c])==meta['sizes'][c],'身份')
            lookup=defaultdict(set)
            for ns,t,u,b,e,a in targets:lookup[ns,u,e].add((a,t,b))
            for ns,tags in company['facts'].items():
                if ns not in ('ifrs-full','us-gaap'):continue
                for t,body in tags.items():
                    for u,vs in body['units'].items():
                        for j,v in enumerate(vs):
                            b=v.get('start')
                            if not b:continue
                            e=v['end'];a=v['accn']
                            need=any((a==access and (b==start or (tag==t and b<start))) or (tag==t and b==start)
                                for access,tag,start in lookup.get((ns,u,e),()))
                            if need:
                                check(by[c].pop((ns,t,u,j))==(b,e,a,v['filed'],v['form'],v['val']),'内容')
                                n+=1
            check(not by[c],'多记位置')
    return str(pack),sha(pack),n
def priority(x,y):
    if x==-y:return 'SIGN'
    if not x or not y:return None
    for scale,name in [(1000,'1K'),(1000000,'1M')]:
        if abs(x)==abs(y)*scale:return 'AR_'+name
        if abs(y)==abs(x)*scale:return 'SEC_'+name
def run():
    guard(OUT,6<<30)
    cfg=read(SCOPE);report=read(REPORT);overlay=read(OVERLAY)
    check(sha(REPORT)=='7611684d9724bb6fbc84c476c8aef9c8f69f983c6dfb4fe127faa03888ddbbe4' and report['binding']==sha(SCOPE) and
      sha(INDEX)==cfg['index'] and sha(USES)==cfg['uses'] and sha(BOUND)==cfg['source'] and sha(source)==cfg['archive'] and
      sha(INPUT)==read(BOUND)['history'] and sha(ROWS)==read(INPUT)['rows'] and sha(OVERLAY)==read(BOUND)['source']
      and sha(DATA)==overlay['data'] and sha(PRIOR)==overlay['base'],'来源')
    keys=defaultdict(set);active={};prio=Counter()
    with connect() as db:
        q=db.execute
        db.read_parquet(str(INDEX)).create_view('i')
        db.read_parquet(str(DATA)).create_view('d')
        dup=q("select count(distinct(ticker,dimension,date,reportperiod,item)),count(*) from i").fetchall()[0]
        check(dup==(28153,28153),'主键')
        db.read_parquet(list(read(PRIOR)['files']),hive_partitioning=False).create_view('w')
        check(all(sha(Path(k))==v for k,v in read(PRIOR)['files'].items()),'原比对')
        check(q("""select count(*),countif(i.ticker is null or w.cik<>i.cik or w.acc<>i.acc or w.security_id<>i.security_id or
           w.original_form<>i.original_form or w.currency<>i.currency or w.ar<>i.ar or w.mr is distinct from i.mr or
           (d.tag is not null)<>i.added or coalesce(d.tag,w.tag)<>i.tag or coalesce(d.pos,w.pos)<>i.pos
           or coalesce(d.ns,w.ns)<>i.ns or coalesce(d.begin_day,w.begin_day)<>i.begin_day or coalesce(d.raw_value,w.raw_value)<>i.raw_value)
           from w left join d using(ticker,dimension,date,reportperiod,item) left join i using(ticker,dimension,date,reportperiod,item)
           where coalesce(d.n,w.n)=1 and w.ar is not null and w.ar<>coalesce(d.raw_value,w.raw_value)::decimal(38,8)""").fetchall()==[(28153,0)],'双向差异')
        for row in q("""select ticker,dimension,date,reportperiod,item,security_id,cik,acc,ar,ns,tag,currency,begin_day,amount,raw_value,
                priority,mr,status from i""").fetchall():
            c,a,x,ns,t,u,b,y,v,h,m,status=row[6:]
            keys[c].add((ns,t,u,b,row[3],a));active[row[:5]]=row[5:9]
            check(x!=y and y==Decimal(v) and h==priority(x,y) and status==('MR_ONLY' if m==y else 'OTHER'),'精确比较')
            if h:prio[h]+=1
        plan=read(BOUND)['rows']
        check(len(plan)==sum(prio.values())==315 and Counter(t['priority'] for t in plan)==prio,'优先项')
        want={(r['ticker'],r['dimension'],r['date'],r['reportperiod'],r['item'],r['priority'],r['acc'],r['pos']) for r in plan}
        check(want==set(q('select ticker,dimension,date,reportperiod,item,priority,acc,pos from i where priority is not null').fetchall()),'优先清单')
        edges=Counter(q("""select ticker,dimension,date,reportperiod,item,security_id,cik,acc,ar,ordinal,observation_date,dependency
                         from read_parquet(?)""",[str(USES)]).fetchall())
        n=0;hits=0
        cur=q("""select code,dimension,date,reportperiod,security_id,cik,acc,reads_gp,reads_revenue_cor,gp,revenue,cor,ordinal,observation_date,dependency
              from read_parquet(?)""",[str(ROWS)])
        while chunk:=cur.fetchmany(10000):
            for r in chunk:
                n+=1
                for item,v,used in [('gp',r[9],r[7]),('revenue',r[10],r[8]),('cor',r[11],r[8])]:
                    k=(*r[:4],item)
                    if not used or k not in active:continue
                    ref=(*r[4:7],int(v))
                    check(ref==active[k] and edges.pop((*k,*ref,*r[12:]),0)==1,'引用链')
                    hits+=1
        check(not edges and n==660964 and hits==30200,'历史分母')
    tasks=[]
    for f,h in report['parts'].items():
        p=Path(f);check(sha(p)==h,'收据')
        tasks.append((p,sha(SCOPE),{c:keys.pop(c) for c in read(p)['sizes']}))
    check(not keys,'未覆盖')
    parts={};total=0
    with ProcessPoolExecutor(max_workers=3) as pool:
        for name,h,size in pool.map(audit_part,tasks):
            parts[name]=h;total+=size
            if len(parts)%4==0:print(len(parts),total,flush=True)
    check(len(parts)==16 and total==report['total'],'分母')
    OUT.mkdir(exist_ok=True,parents=True)
    result=dict(snapshot=V,plan=sha(PLAN),version=RULE,policy=POLICY,program=sha(SCRIPT),source=sha(REPORT),
       priority=dict(prio),usage=hits,fields=len(active),parts=parts,total=total,eligible=False,corrected=0)
    print(save_new(PROOF,result),prio)
    check(read(PROOF)==result,'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
