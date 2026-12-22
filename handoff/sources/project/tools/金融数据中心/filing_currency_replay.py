"""Independent archive/key checks for the stock currency and statement currency comparison."""
import csv,io,zipfile
from pathlib import Path
from collections import Counter,defaultdict
from decimal import Decimal
from center import guard,M,V,read,sha,check,external_output_lock
from governance import PLAN,RULE,WORK
from evidence import save_new
from normalize import connect
from symbol_sources import archives
from filing_currency_trace import REPORT,LK,AM,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'财报币种原始复验'/sha(SCRIPT)[:16]
PROOF=OUT/'原件复查.json'
POLICY=dict(BASE,独立验收='直接读取历史主档CSV、当前tickers和fundamentals两个ZIP，逐月解析旧输入序号、重新去重证券月并核对历史单位标记。')
def run():
    guard(OUT,3<<30)
    check(sha(REPORT)=='3d540f9c02bd72745e47584ce71af7795b1a7ac9de291feb5c3106b4cea4c363','范围')
    r=read(REPORT);cfg=read(LK/'依据.json')
    check(r['plan']==sha(PLAN) and all(sha(Path(f))==h for f,h in r['files'].items()),'历史证据')
    src=next(k for k in r['files'] if k.endswith('security_master_native.csv'))
    with open(src,encoding='utf-8-sig',newline='') as f:
        original={}
        for row in csv.DictReader(f):
            q=row['security_id'],row['ticker']
            check(row['table']=='stocks' and q not in original and row['security_id']=='SHARADAR:'+row['permaticker'],'原始证券')
            original[q]=row['currency']
    packages={t:archives(t)['snapshot'] for t in ['tickers','fundamentals']}
    for t,v in packages.items():check(sha(Path(v['path']))==v['digest'],'压缩包')
    currencies={}
    with zipfile.ZipFile(packages['tickers']['path']) as a,a.open('tickers.csv') as f:
        for row in csv.DictReader(io.TextIOWrapper(f,encoding='utf-8-sig',newline='')):
            if row['table'] not in ('stocks','fundamentals'):continue
            k=row['table'],'SHARADAR:'+row['permaticker'],row['ticker']
            check(k not in currencies,'当前主档重复')
            currencies[k]=row['currency']
    records={};hits=set();pairs=set();units=set();checks=Counter();extra={}
    with connect() as db:
        for i,s,t,d,day,end,ccy in db.execute('select ordinal,security_id,ticker,dimension,date,reportperiod,currency from read_parquet(?)',[cfg['fact']['path']]).fetchall():
            key=t,d,day,end
            check(ccy==original[s,t] and key not in records,'旧版主档')
            records[key]=(i,s,ccy)
        check(len(records)==327788,'历史记录')
        for f in sorted(AM.glob('*/金额.parquet')):
            check(str(f) in r['files'],'资产输入')
            for t,d,day,end,s,u,amount,acc,result in db.execute("""select ticker,dimension,date,reportperiod,security_id,unit,amount,possible_id,result
                    from read_parquet(?) where field='assets' and dimension in ('ARQ','ARY')""",[str(f)]).fetchall():
                if (t,d,day,end) not in records:continue
                i,sid,_=records[t,d,day,end]
                if s!=sid:continue
                if u and u!=currencies['fundamentals',s,t]:
                    if result!='DIFFERENT_UNIT':
                        check(result=='PERIOD_REVIEW' and t=='DTEAF' and u=='CAD' and i not in extra,'并发项')
                        extra[i]=dict(ordinal=i,security_id=s,ticker=t,dimension=d,date=day,reportperiod=end,price_ccy=original[s,t],
                            directory_ccy=currencies['fundamentals',s,t],statement_unit=u,result=result,sec_amount=str(amount),possible_id=acc)
                        continue
                    row=r['entries'][str(i)]
                    check(u==row['statement_unit'] and acc==row['possible_id'] and Decimal(str(amount))==Decimal(row['sec_amount']),'报表')
                    units.add(i)
    with zipfile.ZipFile(packages['fundamentals']['path']) as a,a.open('fundamentals.csv') as f:
        reader=csv.reader(io.TextIOWrapper(f,encoding='utf-8-sig',newline=''),strict=True)
        fields=next(reader)
        check(fields[:5]==['ticker','dimension','calendardate','date','reportperiod'],'原始位置')
        for line in reader:
            k=line[0],line[1],line[3],line[4]
            if k not in records:continue
            i,s,ccy=records[k]
            if ('fundamentals',s,k[0]) not in currencies:continue
            check(i not in hits and ccy==currencies['stocks',s,k[0]],'重叠')
            hits.add(i)
            current=currencies['fundamentals',s,k[0]]
            if ccy!=current:pairs.add(i)
            if ccy!=current or i in units:
                row=r['entries'][str(i)]
                check([row[x] for x in ['ticker','dimension','date','reportperiod']]==list(k)
                   and (row['snapshot_assets'] or '')==line[fields.index('assets')] and (row['price_ccy'],row['directory_ccy'])==(ccy,current),'源字段')
                checks[row['reason']]+=1
    absent={v[0] for v in records.values()}-hits
    groups=dict(unmatched=absent,directory=pairs,unit=units,overlap=pairs&units,distinct=pairs|units)
    check(set(map(int,r['entries']))==absent|units|pairs and checks==Counter(BOTH=74,DIRECTORY=1268,FILING=120),'交集')
    picks=defaultdict(set);current=defaultdict(set);nz=defaultdict(set);seen=defaultdict(set)
    check(len(extra)==20 and not (set(extra)&set(map(int,r['entries']))),'增量范围')
    groups.update(unit_inclusive=units|set(extra),distinct_inclusive=pairs|units|set(extra))
    trace=[];extra_refs=[]
    with connect() as db:
        for name in cfg['months']:
            for sid,dt,code,period,value,aq,qq in db.execute('select security_id,observation_date,route,reportperiod,exact,annual_ordinals,quarter_ordinals from read_parquet(?)',[name]).fetchall():
                for i in (aq or [])+(qq or []):
                    x=r['entries'].get(str(i))
                    if not x:x=extra.get(i)
                    if not x:continue
                    check(sid==x['security_id'],'序号')
                    use='NO_VALUE' if value is None else 'OTHER_BRANCH' if x['dimension']!=code else 'SAME_PERIOD' if x['reportperiod']==period else 'WINDOW'
                    (extra_refs if i in extra else trace).append([i,dt,use,None if value is None else value=='0'])
                    for group,ids in groups.items():
                        if i not in ids:continue
                        seen[group].add((sid,dt))
                        if use in ('SAME_PERIOD','WINDOW'):picks[group].add((sid,dt))
                        if use=='SAME_PERIOD':
                            current[group].add((sid,dt))
                            if value!='0':nz[group].add((sid,dt))
    check(sorted(trace)==r['refs'],'逐键引用')
    for g,ids in groups.items():
        if g.endswith('_inclusive'):continue
        y=r['totals'][g]
        check((len(ids),len(seen[g]),len(picks[g]),len(current[g]),len(nz[g]))==tuple(y[c] for c in ('keys','observations','selected','same','nonzero_same')),'合计')
    OUT.mkdir(exist_ok=True,parents=True)
    doc=dict(program=sha(SCRIPT),policy=POLICY,version=RULE,snapshot=V,plan=sha(PLAN),source=sha(REPORT),
        simultaneous=list(extra.values()),additional_refs=sorted(extra_refs),additional_note='报告期差异与单位不同并存，未证实口径一致。含并发项的实际分母按inclusive项读取。',
        usage={k:dict(observations=len(seen[k]),selected=len(picks[k]),same=len(current[k]),nonzero_same=len(nz[k])) for k in groups},
        packages=packages,rows=len(hits),references=len(trace),groups={k:len(v) for k,v in groups.items()},eligible=False,corrected=0)
    print(save_new(PROOF,doc),len(hits),len(trace),doc['groups'])
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
