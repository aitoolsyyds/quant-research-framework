"""Check endpoint states with SQL, replay later identities from raw bytes, no scoring."""
from collections import Counter
from pathlib import Path
from zipfile import ZipFile
from center import M, O, V, check, external_output_lock, guard, read, sha, write
from check_watch_inputs_dec16 import SRC, ROOT, PINS
from normalize import connect
from watch_actions_dec16 import records

REPORT = ROOT/'月末证券与短线端点-6718f9755869d78f.json'
PIN = 'b60e469a8d8f0d7b2c2118c4d333604612bfd37b7f689f78d04d6796be4f09e2'


def verify_short(result):
    short = read(SRC/'short.json')
    paths = [p for p in short['sources'] if p.endswith(('2026-12-01.csv','2026-12-15.csv'))]
    check(len(paths)==2,'two dates')
    with connect() as db:
        db.execute("create temp table u(ticker varchar primary key, id varchar unique)")
        db.executemany("insert into u values (?,?)",[(x['symbol'], x['security_id']) for x in short['rows']
                         if x['decision']=='ELIGIBLE_OBSERVED'])
        states = db.execute("""
            with q as (select ticker,date,try_cast(close as double) as c,try_cast(volume as double) as v
                from read_csv(?,header=true,all_varchar=true)),
            endpoints as (select ticker,id,count(distinct date) n,count(c) filter(where c>0 and isfinite(c)) good,
                count(v) filter(where v>=0 and isfinite(v)) vol,count(*) filter(where v=0) z
                from u left join q using(ticker) group by ticker,id)
            select ticker,id,case when n<2 or good<2 then 'incomplete' when vol<2 then 'volume_review'
                when z>0 then 'zero_with_both_prices' else 'positive_both' end from endpoints""",[paths]).fetchall()
    check({s:(i,k) for s,i,k in states}=={s:(r['id'],r['state']) for s,r in result['rows'].items()},'short')
    gaps = Counter()
    for r in result['rows'].values():
        if r['state']=='incomplete':
            absent = [d for d,state in zip(result['days'],r['days']) if state=='missing_row']
            check(set(absent)==set(r['before_first']+r['after_last']),'unexplained missing')
            gaps['both' if len(absent)==2 else absent[0]]+=1
    return dict(verified=len(states),states=dict(Counter(k for s,i,k in states)),missing_exclusive=dict(gaps))


def verify_long(result):
    raw = O/'01_原始数据源/Sharadar'
    names = {}
    for table,sub in [('stocks','02_股票行情'),('tickers','01_证券基础信息')]:
        f=raw/sub/table/V/(table+'.zip')
        meta=read(f.with_suffix('.json'))
        check(sha(f)==meta['sha256']==read(O/'02_标准化数据'/table/V/'manifest.json')['sha256'],'raw')
        names[table]=f
    selected = {}
    with ZipFile(names['stocks']) as z, z.open('stocks.csv') as fp:
        check(fp.readline().startswith(b'ticker,date,'),'layout')
        for i,line in enumerate(fp,2):
            if b',2026-11-30,' in line:
                ticker,date,_=line.split(b',',2)
                check(date==b'2026-11-30' and ticker.decode() not in selected,'day')
                selected[ticker.decode()]=i
    late={}
    for x in records(names['tickers']):
        if (x['table']=='stocks' and x['ticker'] in selected and x['exchange']=='NASDAQ'
                and x['category'] in ('Domestic Common Stock','Domestic Common Stock Primary Class')):
            key='SHARADAR:'+x['permaticker']
            check(key not in late,'collision')
            late[key]=x['ticker']
    early={x['security_id']:x['symbol'] for x in read(SRC/'long.json')['rows']
           if x['decision']=='ELIGIBLE_OBSERVED'}
    changes={(sid,early.get(sid),late.get(sid)) for sid in early.keys()|late.keys() if early.get(sid)!=late.get(sid)}
    check(changes=={(x['id'],x['original'],x['later']) for x in result['differences']},'raw delta')
    check((len(early),len(late),len(early.keys()&late.keys()))==(result['matched'],result['late_count'],result['both_ids']),'total')
    review=[]
    for x in result['differences']:
        if x['reason']!='later_symbol_change':
            continue
        a=[r['date'] for r in x['actions'] if r['action']=='tickerchangefrom' and r['contraticker']==x['original']]
        b=[r[2] for r in x['events'] if r[3]==x['later'] and r[5]=='Name/Symbol Changes']
        review.append(dict(id=x['id'],ticker=x['later'],vendor=a,exchange=b,
                           status='no_matching_exchange_type' if not b else 'date_agrees' if a==b else 'date_review'))
    return dict(original_count=len(early),later_count=len(late),common=len(set(early)&set(late)),
                raw_records={t:selected[t] for t in late.values()},late_dates=review,
                raw={str(p):sha(p) for p in names.values()})


if __name__=='__main__':
    guard(ROOT)
    with external_output_lock(M/'V3.0当期输入.lock'):
        check(sha(REPORT)==PIN,'report')
        data=read(REPORT)
        check(all(sha(Path(p))==v for p,v in data['sources'].items()),'source drift')
        check(all(sha(SRC/(k+'.json'))==h for k,h in PINS.items()),'census drift')
        s=verify_short(data['short'])
        l=verify_long(data['long'])
        record=dict(code=sha(Path(__file__)),report=PIN,short=s,long=l,formal=False,
                    scope='端点状态及事后身份差异复验，不证明历史资格或可交易性。')
        out=ROOT/('端点及月末原档复核-'+record['code'][:16]+'.json')
        guard(out)
        if not out.exists():
            write(out,record)
        check(read(out)==record,'readback')
        print(out,sha(out),s,l['late_dates'])
