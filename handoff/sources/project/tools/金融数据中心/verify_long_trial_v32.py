"""Read back the locked long trial and rederive event multipliers and annual bridges independently."""
from collections import defaultdict
from decimal import Decimal as D
from fractions import Fraction as F
from pathlib import Path
from zipfile import ZipFile
from datetime import date
import json
from center import M,sha,read,write,check,external_output_lock
from trial_v32 import TARGET,task_check,record
from verify_trial_v32 import rows,audit
from normalize import connect

PRICE=TARGET/'长线复权对照-895d2b8cb181'
ANNUAL=TARGET/'年报补证-805db1dda818'


def validate(folder,name,digest):
    p=folder/name
    check(sha(p)==digest,'receipt')
    info=read(p)
    check(not info['formal'] and info['grade']=='C' and not info['returns_read'],'scope')
    check(all(sha(Path(k))==v for k,v in info['inputs'].items()) and
          all(sha(folder/k)==v for k,v in info['files'].items()),'drift')
    return info


def prices(db,inputs,folder,months):
    # Multiplication at event dates only. Direct ratio per interval, no one-day recurrence.
    scored={r['代码']:r['永久ID'] for r in rows(folder/'momentum_12_1.csv') if r['名次']}
    entries=rows(PRICE/'月间价格核对.csv')
    intervals={(r['代码'],r['结束月末']):r for r in entries if r['代码'] in scored}
    check(len(intervals)==11*len(scored),'interval coverage')
    q=db.execute
    bars=q("""select ticker,date,closeunadj,closeadj from read_parquet(?)
        where date between ? and ? and ticker in (select unnest(?))""",
        [inputs['stocks.parquet'],months[0],months[-1],list(scored)]).fetchall()
    by_date={(t,d):(p,a) for t,d,p,a in bars}
    check(len(bars)==len(by_date)==232*len(scored),'ticker dates')
    distributions=defaultdict(list)
    for t,d,k,amt in q("""select ticker,date,action,value from read_parquet(?)
         where action in ('dividend','split') and date>? and date<=? and ticker in (select unnest(?))""",
         [inputs['actions.parquet'],months[0],months[-1],list(scored)]).fetchall():
        check(k=='dividend' and F(amt)>=0,'unexpected split or distribution')
        distributions[t].append((d,F(amt)))
    n=len(distributions)
    ratios={}
    for t,s in scored.items():
        wealth=F(1)
        for a,b in zip(months,months[1:]):
            pa,aa=map(F,by_date[t,a])
            pb,ab=map(F,by_date[t,b])
            change=pb/pa
            for dt,cash in distributions.get(t,[]):
                if a<dt<=b:
                    change*=1+cash/F(by_date[t,dt][0])
            r=intervals[t,b]
            check(r['永久ID']==s and r['开始月末']==a and
                  abs(change-F(r['区间财富倍数']))<F(1,10**36),'event ratio')
            check((ab-F(1,2000))/(aa+F(1,2000))<=change<=(ab+F(1,2000))/(aa-F(1,2000)),
                  'sensitivity bound')
            wealth*=change
        ratios[s]=wealth
    ranks=rows(PRICE/'名次敏感性.csv')
    check(len(ranks)==len(ratios),'rank count')
    order=sorted(ratios,key=lambda s:(-ratios[s],s))
    updated=[r['永久ID'] for r in sorted(ranks,key=lambda r:int(r['动量对照名次']))]
    check(updated==order,'updated order')
    changes=[int(r['动量原名次']) for r in ranks if r['动量原名次']!=r['动量对照名次']]
    eligible=[r for r in ranks if r['等权原名次']]
    check(len(eligible)==668 and all(r['等权原名次']==r['等权对照名次'] for r in eligible),'equal weight')
    gp={r['永久ID']:F(r['毛利USD'].lstrip("'"))/F(r['总资产USD'])
         for r in rows(folder/'输入明细.csv') if r['永久ID'] in {e['永久ID'] for e in eligible}}
    from verify_trial_v32 import scores
    a=scores({s:ratios[s] for s in gp})
    b=scores(gp)
    joint=sorted(gp,key=lambda s:(-a[s]-b[s],s))
    check(all(joint[int(r['等权对照名次'])-1]==r['永久ID'] for r in eligible),'joint order')
    return dict(scored=len(ratios),intervals=len(intervals),with_dividends=n,actions=sum(map(len,distributions.values())),
                moved=len(changes),first_change=min(changes),joint=len(joint))


def fiscal(db,files,folder,policy):
    data=rows(ANNUAL/'逐股年报核对.csv')
    gp={r['永久ID']:r for r in rows(folder/'gross_profit_assets.csv')}
    mom={r['永久ID'] for r in rows(folder/'momentum_12_1.csv') if r['名次']}
    check(len(gp)==len(data) and set(gp)=={r['永久ID'] for r in data},'gp denominator')
    subjects=[]
    for r in data:
        old=gp[r['永久ID']]
        check(old['代码']==r['代码'] and old['名次']==r['原名次']
              and bool(int(r['动量有值']))==(r['永久ID'] in mom),'old scores')
        if r['核对用推导毛利']:
            check(not old['名次'] and old['入榜依据或未评分原因']=='年报直接金额未对齐','unranked')
            subjects.append(r)
    master,=[Path(f) for f in read(folder/'manifest.json')['pins'] if f.endswith('/tickers.parquet')]
    check(sha(master)==read(folder/'manifest.json')['pins'][str(master)],'master')
    ids=db.execute("""select ticker,'SHARADAR:'||permaticker,regexp_extract(secfilings,'CIK=([0-9]+)',1)
        from read_parquet(?) where "table"='stocks' and currency='USD'""",[str(master)]).fetchall()
    usd={(t,s,int(c)) for t,s,c in ids if c}
    check(all((r['代码'],r['永久ID'],int(r['CIK'])) in usd and r['币种']=='USD' for r in subjects),'currency or issuer')
    cols='ticker,reportperiod,date,fiscalperiod,gp,assets,revenue,cor'
    actual=db.execute(f"""select {cols} from read_parquet(?) where dimension='ARY'
         and ticker in (select unnest(?)) and reportperiod>='2024-01-01'""",
         [files['fundamentals.parquet'],[s['代码'] for s in subjects]]).fetchall()
    lookup=defaultdict(list)
    for t,end,filing,year,*args in actual:
        lookup[t,end,filing].append((year[:4],args))
    positive=negative=zero=0
    with ZipFile(files['companyfacts.zip']) as archive:
        for r in subjects:
            t,end,day=r['代码'],r['截止期间'],r['申报日']
            [(year,values)]=lookup[t,end,day]
            gross,asset,rev,cost=map(F,values)
            check(asset>0 and cost>0 and gross==rev-cost==F(r['核对用推导毛利'].lstrip("'")),'vendor math')
            issuer=json.loads(archive.read('CIK'+r['CIK'].zfill(10)+'.json'),parse_float=D)
            check(int(issuer['cik'])==int(r['CIK']),'cik')
            seen=defaultdict(set)
            for tag,node in issuer['facts']['us-gaap'].items():
                group='assets' if tag=='Assets' else 'direct' if tag=='GrossProfit' else next(
                    (k for k,tags in policy.items() if tag in tags),None)
                if group is None:
                    continue
                for item in node['units'].get('USD',[]):
                    if (item['form'],item['accn'],item['end'],item['filed'],str(item.get('fy')),item.get('fp'))!=(
                          '10-K',r['申报编号'],end,day,year,'FY'):
                        continue
                    start=item.get('start')
                    if group=='assets' and not start:
                        seen[group].add(F(item['val']))
                    elif start and 349<=(date.fromisoformat(end)-date.fromisoformat(start)).days<=379:
                        seen[group].add((start,F(item['val'])))
            check(not seen['direct'] and seen['assets']=={asset},'no overrides')
            [(start,value)]=seen['revenue']
            check(seen['cost']=={(start,cost)} and value==rev,'co-period')
            positive+=gross>0
            negative+=gross<0
            zero+=gross==0
    return dict(records=len(subjects),paired=sum(r['永久ID'] in mom for r in subjects),
        positive=positive,negative=negative,zero=zero,added_to_original=0)


def run():
    task_check()
    px=validate(PRICE,'复权回放.json','40fbe5c325be210000351d38f915c4ee28a87f04ff242b82bf5301ac49972f71')
    annual=validate(ANNUAL,'年报补证.json','b51de568d1d2fc04d7cd09d67ea7bd01418be654f7e6bb8e324073d7f3058e73')
    files={Path(f).name:f for f in px['inputs']|annual['inputs']}
    folder=Path(files['manifest.json']).parent
    original=audit(folder,read(folder/'manifest.json'))
    with connect() as db:
        result=prices(db,files,folder,px['dates'])
        supplement=fiscal(db,files,folder,annual['policy'])
    doc=dict(grade='C',formal=False,returns_read=False,code=sha(Path(__file__)),price=sha(PRICE/'复权回放.json'),
         fiscal=sha(ANNUAL/'年报补证.json'),original=original,rank_check=result,derived=supplement,
         scope='重查原榜全体、已评分动量全部月间区间及全部推导候选。未确认拆股待核、外部行情、四季版本或正式资格。')
    out=ANNUAL/('长线复核-'+doc['code'][:12]+'.json')
    if not out.exists():
        write(out,doc)
    check(read(out)==doc,'readback')
    record('03',out)
    print(out,sha(out),result,supplement)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):
        run()

