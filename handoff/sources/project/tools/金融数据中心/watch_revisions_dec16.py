"""Compare deliveries by date and stable identity. Do not synthesize or back-fill price data."""
from collections import Counter, defaultdict
import csv
from decimal import Decimal
from pathlib import Path
from io import TextIOWrapper
from zipfile import ZipFile
from center import M,O,V,sha,guard,check,external_output_lock,write,read
from normalize import connect
from check_watch_inputs_dec16 import SRC,ROOT,DAYS,PINS

FIELDS=['low','high','close','volume','closeadj']
BASE=O/'02_标准化数据'
CODE=sha(Path(__file__))


def compare():
    inputs={}
    def pinned(p,h):
        check(sha(p)==h,p)
        inputs[str(p)]=h
        return p
    p=pinned(SRC/'short.json',PINS['short'])
    data=read(p)
    source={Path(k).name:pinned(Path(k),h) for k,h in data['sources'].items()}
    with ZipFile(source['tickers.zip']) as z:
        with z.open(z.namelist()[0]) as f:
            table=[r for r in csv.DictReader(TextIOWrapper(f,encoding='utf-8-sig')) if r['table']=='stocks']
    new_id={r['ticker']:r['permaticker'] for r in table}
    check(len(new_id)==len(table),'ticker ambiguity')
    days=DAYS['short']
    with connect() as db:
        paths={}
        for t in ['stocks','tickers']:
            m=BASE/t/V/'manifest.json'
            meta=read(pinned(m,sha(m)))
            paths[t]=[str(pinned(Path(f),h)) for f,h in meta['files'].items() if t=='tickers' or 'year=2026/' in f]
        old=db.execute("""select ticker,permaticker from read_parquet(?,hive_partitioning=false)
                         where "table"='stocks'""",[paths['tickers']]).fetchall()
        old_id=dict(old)
        check(len(old_id)==len(old),'old ticker ambiguity')
        original=db.execute("""select date,ticker,low,high,close,volume,closeadj
           from read_parquet(?,hive_partitioning=false) where date=any(?)""",[paths['stocks'],days]).fetchall()
    early={(d,t):v for d,t,*v in original}
    check(len(early)==len(original),'duplicate old')
    prior_days={d for d,_ in early}
    check(prior_days==set(days[:-2]),'intersection changed')
    later={}
    for d in days:
        with source[d+'.csv'].open(encoding='utf-8-sig') as stream:
            for r in csv.DictReader(stream):
                key=(d,r['ticker'])
                check(key not in later and r['date']==d,'duplicate new')
                later[key]=[r[k] for k in FIELDS]
    summary=defaultdict(Counter); changes=[]
    for key in sorted(set(early)|set(later)):
        day,t=key
        if day not in prior_days:continue
        fields=[]
        if key not in later:state='gone'
        elif key not in early:state='added_zero' if Decimal(later[key][3])==0 else 'added_positive'
        elif not old_id.get(t) or old_id[t]!=new_id.get(t):state='identity_review'
        else:
            fields=[f for f,a,b in zip(FIELDS,early[key],later[key],strict=True)
                    if (Decimal(a) if a else None)!=(Decimal(b) if b else None)]
            state='same' if not fields else 'changed'
        summary[day][state]+=1
        if state!='same':changes.append(dict(day=day,ticker=t,old_id=old_id.get(t),new_id=new_id.get(t),state=state,fields=fields))
    for d in prior_days:
        check(sum(summary[d].values())-summary[d]['gone']==sum(k[0]==d for k in later),'later')
        check(sum(summary[d].values())-summary[d]['added_positive']-summary[d]['added_zero']==sum(k[0]==d for k in early),'earlier')
    issues={}
    for row in data['rows']:
        if row['decision']!='ELIGIBLE_OBSERVED' or row['price_present']:continue
        reasons=[]
        for d in [days[0],days[-1]]:
            rec=later.get((d,row['symbol']))
            if rec is None:
                if row['vendor_first_price_date']>d:msg='prior_to_first_price'
                elif row['vendor_last_price_date']<d:msg='later_than_master_last'
                else:msg='missing_inside_range'
            elif Decimal(rec[3])==0:msg='zero_volume'
            elif not (0<Decimal(rec[0])<=Decimal(rec[2])<=Decimal(rec[1])):msg='price_shape'
            else:continue
            reasons.append(d+'_'+msg)
        check(reasons,'missing reason')
        issues[row['security_id']]=reasons
    check(len(issues)==data['meta']['decision_counts']['ELIGIBLE_OBSERVED']-data['meta']['prices_present'],'pool')
    return dict(code=CODE,sources=inputs,by_day=dict(summary),changes=changes,
                endpoint_issues=issues,reason_counts=dict(Counter(i for v in issues.values() for i in v)),
                totals=dict(sum(summary.values(),Counter())),formal=False,
                scope='核对两次交付的五个行情字段，不推算收益。新增零成交行不是新成交，不得向前回填。主档范围不等于停牌证据。')


if __name__=='__main__':
    guard(ROOT)
    with external_output_lock(M/'V3.0当期输入.lock'):
        result=compare()
        dest=ROOT/('行情版本对账-'+CODE[:16]+'.json')
        if not dest.exists():write(dest,result)
        check(read(dest)==result,'output')
        print(dest,sha(dest),result['totals'],result['reason_counts'])
