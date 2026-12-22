"""Reconstruct disclosure schedules from both archives, independently compare every historical cutoff in SQL."""
import json,hashlib,zipfile
from collections import Counter,defaultdict
from pathlib import Path
from decimal import Decimal
from center import M,V,guard,check,sha,read,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from normalize import connect
from filing_cross_denominator import CONCEPTS
from filing_usage_periods import SCOPE,LEDGER,NOTES,source,PACKAGE,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'历史使用日独立复核'/sha(SCRIPT)[:16]
PROOF=OUT/'归档双查.json'
POLICY=dict(BASE,目标='独立读取归档明细、索引分卷与历史使用凭据，对每一使用日复现此前可见披露。',独立验收='先从所有原始归档位置查回金额，按实际接收时间与封面申报日期在纽约跨日比较。并列时全部保留，排除已知错误年度。',完成条件='每个使用日、位置、顺序、概念、金额、申报号、不可比较项和边界一致。')
def rebuild(cfg):
    anchors=cfg['anchors'];index=defaultdict(lambda:defaultdict(list))
    for j,a in enumerate(anchors):
        check(a['rid']==j and a['tag'] in CONCEPTS[a['item']],'概念')
        for tag in CONCEPTS[a['item']]:
            index[a['cik']][tag,a['begin_day'],a['reportperiod']].append(j)
    sources={};needed=defaultdict(set);all_rows={};sub={}
    with zipfile.ZipFile(source) as z:
        for cik,targets in index.items():
            name='CIK'+cik+'.json';b=z.read(name);sources['facts/'+name]=hashlib.sha256(b).hexdigest()
            raw=json.loads(b,parse_float=Decimal)
            check(int(raw['cik'])==int(cik),'财报主体')
            for ns,concepts in raw['facts'].items():
                for tag,series in concepts.items():
                    if tag not in set.union(*CONCEPTS.values()):continue
                    for unit,values in series['units'].items():
                        for pos,v in enumerate(values):
                            for j in targets.get((tag,v.get('start'),v.get('end')),()):
                                key=(j,ns,tag,unit,pos)
                                check(key not in all_rows,'定位')
                                all_rows[key]=v;needed[cik].add(v['accn'])
    with zipfile.ZipFile(PACKAGE) as z:
        for cik,nums in needed.items():
            root='CIK'+cik+'.json';obj=json.loads(z.read(root))
            check(int(obj['cik'])==int(cik),'申报主体')
            for m in [root]+[f['name'] for f in obj['filings']['files']]:
                b=z.read(m);sources['index/'+m]=hashlib.sha256(b).hexdigest()
                data=obj['filings']['recent'] if m==root else json.loads(b)
                for pos,k in enumerate(data['accessionNumber']):
                    if k not in nums:continue
                    t=cfg['tasks'][k]
                    check(k not in sub and (cik,m,pos)==(t['cik'],t['member'],t['ordinal']) and all(t[c]==data[c][pos] for c in
                        ('accessionNumber','filingDate','reportDate','acceptanceDateTime','form','size','primaryDocument','items','fileNumber')),'申报位置')
                    sub[k]=data['acceptanceDateTime'][pos]
    check(sub.keys()==cfg['tasks'].keys(),'范围')
    records=[]
    for i,e in enumerate(cfg['events']):
        j=e['rid'];a=anchors[j];v=all_rows.pop((j,e['ns'],e['tag'],e['unit'],e['pos']))
        check((v['accn'],v['filed'],v['form'],v['start'],v['end'],str(v['val']),sub[v['accn']])==
          tuple(e[k] for k in ('acc','filed','form','start_day','end_day','raw_value','stamp')),'原值')
        exact=(a['ns'],a['tag'],a['currency'])==(e['ns'],e['tag'],e['unit'])
        expected='ALTERNATE' if not exact else 'EQUAL' if Decimal(a['raw_value'])==Decimal(v['val']) else 'DIFFERENT'
        check(exact==(e['scope']=='EXACT') and expected==e['comparison'],'口径')
        check(Decimal(v['val']).as_tuple().exponent>=-6,'精度')
        records.append((i,j,v['accn'],v['filed'],sub[v['accn']],str(v['val']),exact))
    check(not all_rows,'缺位置')
    return sources,records
def run():
    guard(OUT,3<<30);cfg=read(SCOPE);ledger=read(LEDGER)
    check(sha(SCOPE)=='2cf362f346246c0b64c8bd3afd70dcde0dea76731a2c3a071d46004cdc64a8f0' and
        cfg['ledger']==sha(LEDGER) and cfg['plan']==sha(PLAN) and cfg['source']==sha(source) and cfg['archive']==sha(PACKAGE) and
        cfg['notes']==sha(NOTES) and read(NOTES)['lgnd'][1]=='0000886163-14-000119','绑定')
    sources,records=rebuild(cfg);anchors=cfg['anchors'];uses=cfg['uses']
    refs=[];idx={tuple(a[k] for k in ('cik','acc','ns','tag','currency','pos')):a['rid'] for a in anchors}
    for n,(x,y) in enumerate(zip(ledger['details'],uses,strict=True)):
        a=x['read'];j=idx[tuple(a[k] for k in ('cik','acc','ns','tag','currency','pos'))]
        check(y['key']==x['key'] and j==y['rid'] and y['earlier_group']==x['before_after'] and all(a[k]==anchors[j][k] for k in
            ('raw_value','raw_time','reportperiod','begin_day','item')),'使用位置')
        refs.append((n,j,x['key'][2],a['raw_value'],a['ar']))
    with connect() as db:
        db.execute('create temp table f(i int,j int,k varchar,filed date,stamp timestamptz,amount decimal(38,6),exact boolean)')
        db.executemany('insert into f values(?,?,?,?,?,?,?)',records)
        db.execute('create temp table u(n int,j int,obs date,original decimal(38,6),ar decimal(38,6))')
        db.executemany('insert into u values(?,?,?,?,?)',refs)
        db.execute("""create temp view linked as select *, greatest(filed,cast(timezone('America/New_York',stamp) as date)) released,
            exact and k!='0000886163-14-000119' and released<obs admissible from f join u using(j)""")
        spans=db.execute("""select n,i,case when released<obs then 'BEFORE' when released>obs then 'AFTER' else 'AT' end,admissible
            from linked order by n,i""").fetchall()
        result=db.execute("""with chosen as (select * from linked where admissible qualify dense_rank() over(partition by n order by stamp desc)=1)
            select n,list(i order by i),case when count(distinct amount)>1 then 'AMBIGUOUS' when bool_and(amount=original) then 'SAME' else 'CHANGE' end,
              case when count(distinct amount)=1 then bool_and(amount=ar) end from chosen group by n order by n""").fetchall()
    check([(n,i,t,i not in u['excluded']) for n,u in enumerate(uses) for i,t in u['positions']]==spans and len(result)==len(uses),'历史日期')
    check(result==[(n,u['latest'],u['state'],u['agrees_ar']) for n,u in enumerate(uses)],'金额比较')
    changed=[n for n,u in enumerate(uses) if u['state']=='CHANGE']
    keys={uses[n]['rid'] for n in changed};late={cfg['events'][i]['acc'] for n in changed for i in uses[n]['latest']}
    counts=Counter(u['earlier_group'] for u in uses if u['state']=='CHANGE')
    report=dict(program=sha(SCRIPT),source=sha(SCOPE),policy=POLICY,version=RULE,plan=sha(PLAN),snapshot=V,members=sources,
      events=len(records),links=len(spans),observations=len(uses),changed=changed,affected_keys=sorted(keys),later=sorted(late),
      previous=dict(counts),agrees_ar=sum(uses[n]['agrees_ar'] for n in changed),eligible=False,applied=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(PROOF,report),len(records),len(spans),len(changed),len(keys),len(late),counts,report['agrees_ar'])
    check(read(PROOF)==report,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
