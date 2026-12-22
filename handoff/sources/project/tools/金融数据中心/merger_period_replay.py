"""Recover yearly sums with SQL and independently scan source archives for all pre-merger observations."""
import csv,json,zipfile,io
from collections import Counter,defaultdict
from decimal import Decimal
from pathlib import Path
from datetime import datetime
from center import guard,M,V,check,sha,read,external_output_lock
from evidence import save_new
from governance import PLAN,WORK,RULE,SNAP
from normalize import connect
from vintages import source
from symbol_sources import archives
from merger_disclosures import REPORT as F,R,POLICY as BASE
from merger_periods import SCREEN
SCRIPT=Path(__file__)
OUT=WORK/'合并前会计期间独立复验'/sha(SCRIPT)[:16]
PROOF=OUT/'双路核验.json'
POLICY=dict(BASE,独立验收='独立遍历原始发行人事件及财务 CSV，恢复36,661行原值。按SQL分组重建各财年，核对SEC行标识集合与每个引用，重建同件、异件以及期间差。')
def originals(z,items):
    sources={k:archives(k)['snapshot'] for k in ['actions','fundamentals']}
    for k,v in sources.items():check(sha(Path(v['path']))==z['raw'][k]==v['digest'],'ZIP')
    with zipfile.ZipFile(sources['actions']['path']) as a,a.open('actions.csv') as stream:
        event=[(x['ticker'],x['date']) for x in csv.DictReader(io.TextIOWrapper(stream,encoding='utf-8-sig',newline='')) if x['action']=='spacmerger']
        check(sorted(event)==sorted(z['events'].items()),'合并事件')
    limit=dict(event);lines={}
    fields=read(SNAP)['fundamentals']['fields']
    with zipfile.ZipFile(sources['fundamentals']['path']) as a,a.open('fundamentals.csv') as stream:
        data=csv.reader(io.TextIOWrapper(stream,encoding='utf-8-sig',newline=''),strict=True)
        check(next(data)==fields and fields[:5]==['ticker','dimension','calendardate','date','reportperiod'],'表头')
        for n,row in enumerate(data,2):
            if row[0] not in limit or row[4]>=limit[row[0]]:continue
            key=(row[0],row[1],row[3],row[4])
            x=items[key]
            v=dict(zip(fields,row))
            check(key not in lines and all(v[c]==x[c] for c in ('fiscalperiod','calendardate','lastupdated','assets','gp','cor','revenue','fxusd')),'源列')
            lines[key]=n
    check(n==3245356 and lines.keys()==items.keys(),'源行')
    return [lines[k] for k in items]
def yearly(db,d):
    db.execute("""create temp table amounts as select r.key[1] as symbol,r.key[2] as dim,r.key[3] as day_in,r.key[4]::date as e,
      left(r.fiscalperiod,4) fy,right(r.fiscalperiod,2) prd,nullif(r.revenue,'')::hugeint as rev,
      nullif(r.cor,'')::hugeint as cost,nullif(r.gp,'')::hugeint as gross from read_json(?,format='unstructured',
      maximum_object_size=100000000,columns={records:'STRUCT(key VARCHAR[], fiscalperiod VARCHAR, revenue VARCHAR, cor VARCHAR, gp VARCHAR)[]'}),
      unnest(records) as a(r) where r.key[2] in ('MRQ','MRY')""",[str(R)])
    result=db.execute("""with grouped as (select symbol,fy,count(*) n,count(distinct prd) u,
       max(e) filter(prd='FY') as ye,max(e) filter(prd='Q1') as q1,max(e) filter(prd='Q2') as q2,
       max(e) filter(prd='Q3') as q3,max(e) filter(prd='Q4') as q4,
       case when count(rev)=5 then sum(if(dim='MRY',-rev,rev)) end r,
       case when count(cost)=5 then sum(if(dim='MRY',-cost,cost)) end c,
       case when count(gross)=5 then sum(if(dim='MRY',-gross,gross)) end g
       from amounts group by 1,2)
       select symbol,fy,case when n<>u then 'MULTIPLE' when u<>5 then 'INCOMPLETE'
       when ye<>q4 or least(q4-q3,q3-q2,q2-q1)<75 or greatest(q4-q3,q3-q2,q2-q1)>105 then 'IRREGULAR'
       when r<>0 or c<>0 or g<>0 then 'DIFFERENCE' when r is null or c is null or g is null then 'FIELD_GAP'
       else 'ARITHMETIC_MATCH' end,r,c,g from grouped""").fetchall()
    check(len(result)==sum(len(y) for y in d['annual'].values()),'财年')
    for ticker,fy,state,a,b,c in result:
        row=d['annual'][ticker][fy]
        check(row['state']==state and (state in ('INCOMPLETE','IRREGULAR','MULTIPLE') or
           row['difference']==dict(revenue=a,cor=b,gp=c)),'独立金额')
    check(Counter(v[2] for v in result)==d['states'],'分组数')
    return len(result)
def recover(r,items):
    required=defaultdict(set)
    for k,x in items.items():required[x['cik']].add(k[-1])
    check(required.keys()==r['members'].keys() and sha(source)==r['archive'],'成员身份')
    expect={(f['cik'],f['ns'],f['tag'],f['unit'],f['ordinal']):f['raw'] for f in r['facts']}
    check(len(expect)==len(r['facts']),'重复引用')
    with zipfile.ZipFile(source) as z:
        for cik,ends in required.items():
            name='CIK'+cik+'.json';m=r['members'][cik]
            if not m:
                check(name not in z.namelist(),'缺失公司')
                continue
            doc=json.loads(z.read(name),parse_float=Decimal)
            check(m==[name,z.getinfo(name).CRC,doc.get('entityName')] and int(doc['cik'])==int(cik),'身份')
            for tax,concepts in doc['facts'].items():
                if tax not in ('us-gaap','ifrs-full'):continue
                for label in concepts.keys()&{'Assets','GrossProfit'}:
                    for unit,seq in concepts[label]['units'].items():
                        for i,row in enumerate(seq):
                            if row['end'] not in ends:continue
                            val=expect.pop((cik,tax,label,unit,i))
                            check(row.keys()==val.keys() and all(str(row[v])==str(val[v]) for v in val),'SEC原文')
    check(not expect,'未覆盖原文')
def verify(d,r,z,items):
    indexed=defaultdict(set)
    for j,f in enumerate(r['facts']):indexed[f['cik'],f['raw']['end']].add(j)
    by_mr=defaultdict(set)
    for t,dim,day,period,_,_,md,mp,*_ in z['signals']:by_mr[t,'MRQ',md,mp].add((t,dim,day,period))
    check(by_mr=={tuple(x['mrq']):set(map(tuple,x['arq'])) for x in d['pairs']},'原报变体')
    records={tuple(x['key']):x for x in r['results']}
    check(records.keys()==items.keys() and len(records)==len(r['results']),'查漏')
    states=Counter();cases=Counter()
    for key,x in items.items():
        rec=records[key]
        t,dim,day,period=key
        raw=indexed[x['cik'],period]
        check(sorted(raw)==rec['end_matches'],'日期覆盖')
        cols={c:[] for c in ('assets','gp','longer','other','ar_current','asset_before','gp_after')}
        for j in sorted(raw):
            f=r['facts'][j];v=f['raw'];unit=f['unit'];field='assets' if f['tag']=='Assets' else 'gp'
            if unit!=x['currency'] or not x[field] or Decimal(x[field])!=Decimal(v['val']):continue
            if field=='assets' and not v.get('start'):
                cols[field].append(j)
                if dim[0]=='A' and v['accn']==x['possible_id'] and v['filed']==day:cols['ar_current'].append(j)
                if z['events'][t]>v['filed']:cols['asset_before'].append(j)
            if field=='gp' and v.get('start'):
                diff=(datetime.strptime(period,'%Y-%m-%d')-datetime.strptime(v['start'],'%Y-%m-%d')).days
                low,high=(74,104) if dim[-1]=='Q' else (349,379)
                if diff>high:cols['longer'].append(j)
                if diff not in range(low,high+1):cols['other'].append(j)
                else:
                    cols[field].append(j)
                    if z['events'][t]<v['filed']:cols['gp_after'].append(j)
        check(all(rec[c]==v for c,v in cols.items()),'候选证据范围')
        acc=lambda field:{r['facts'][i]['raw']['accn'] for i in cols[field]}
        a=acc('assets');b=acc('gp')
        check(sorted(a&b)==rec['shared'],'同件关系')
        status={(False,False):'NO_DIRECT_MATCH',(True,False):'ASSET_ONLY',(False,True):'GP_ONLY',(True,True):'SEPARATE_ACCESSIONS'}[bool(a),bool(b)]
        if a&b:status='SHARED_ACCESSION'
        if '' in (x['assets'],x['gp']):status='FIELD_GAP'
        if not r['members'][x['cik']]:status='NO_CIK_MEMBER'
        check(status==rec['state'],'分类')
        states[status]+=1
        if key in by_mr:cases[status]+=1
    check(cases==r['candidates'] and states==r['all_states'],'字段统计')
    priority={k for k,v in by_mr.items() if any(records[x]['ar_current'] for x in v) and records[k]['gp_after'] and not records[k]['shared']}
    check(priority=={tuple(p['key']) for p in r['priority']},'时点')
    return dict(counts=dict(states),cases=dict(cases),multiple=sum(len(v)>1 for v in by_mr.values()),
        late=len(priority),pre_and_post=sum(bool(records[k]['asset_before']) for k in priority))
def run():
    guard(OUT,3<<30)
    check(sha(F)=='054a1c36f56379f156b5d266fc64ee808f1503cc9fd9aa67b240bff74e0e1ab2','来源')
    d=read(R);r=read(F);z=read(SCREEN)
    check(r['source']==sha(R) and d['screen']==sha(SCREEN) and r['plan']==d['plan']==sha(PLAN),'版本')
    items={tuple(x['key']):x for x in d['records']}
    check(len(items)==len(d['records'])==36661,'主键')
    with connect() as db:years=yearly(db,d)
    print('财年',years,flush=True)
    limits=verify(d,r,z,items)
    recover(r,items)
    print('披露',limits,flush=True)
    lines=originals(z,items)
    proof=dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,policy=POLICY,source=sha(F),prior=sha(R),
       years=years,limits=limits,original_lines=lines,eligible=False,corrected=0)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(PROOF,proof),len(lines))
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
