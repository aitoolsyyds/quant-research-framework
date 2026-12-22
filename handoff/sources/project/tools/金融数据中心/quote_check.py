"""Compare raw decimal classifications with independent SQL for every quote key."""
import csv
import sys
from pathlib import Path
from center import V, M, O, guard, check, sha, read, external_output_lock
from governance import RULE, WORK, PLAN, QUEUE, QDIR
from evidence import acquisition, save_new, commit
from normalize import connect

RAW = Path(__file__).with_name('quote_decimal.py')
BITS = dict(non_numeric=1, nonpositive_price=2, negative_volume=4, invalid_range=8,
            zero_volume=16, nonflat=32, different_open_close=64, subunit_volume=128,
            fractional_volume=256)
VALUES = ['open','high','low','close','volume','closeadj','closeunadj']
CLASS = """case when not coalesce({finite},false) then 1 else
    if(least(low,high,open,close,closeadj,closeunadj)<=0,2,0)
    + if(volume<0,4,0)
    + if(low>least(open,close) or high<greatest(open,close) or low>high,8,0)
    + if(volume=0,16,0)
    + if(high>low,32,0)
    + if(open<>close,64,0)
    + if(volume>0 and volume<1,128,0)
    + if(volume>0 and floor(volume)<>volume,256,0) end""".format(
        finite=' and '.join(f'isfinite({name})' for name in VALUES))


def regression(db):
    fixtures = [
        (['1','1','1','1','0','1','1'],16),
        (['1','2','1','2','0','1','1'],112),
        (['1','2','1','1','0','1','1'],48),
        (['1','1','1','1','1.19e-17','1','1'],384),
        (['1','1','1','1','3.125','1','1'],256),
        (['1','3','1','2','100','1','1'],96),
        (['2','2','2','1','-1','1','1'],76),
        (['1','1','1','1','1','1','0'],2),
        (['1','1','1','1','0','','1'],1),
        (['1','1','1','NaN','1','1','1'],1),
        (['1','1','1','1','inf','1','1'],1),
    ]
    columns = ','.join('try_cast(? as double) as '+v for v in VALUES)
    for values,expected in fixtures:
        check(db.execute(f'select {CLASS} from (select {columns})',values).fetchall()==[(expected,)],'fixture')
    return len(fixtures)


def checked_manifest(t,proof):
    m = O/'02_标准化数据'/t/V/'manifest.json'
    check(sha(m)==proof[t]['manifest'], 'manifest '+t)
    files = read(m)['files']
    check(files and all(sha(Path(p))==digest for p,digest in files.items()), 'partitions '+t)
    return files


def raw_origin(t,proof):
    folder = WORK/'行情数值'/t/('原包-'+sha(RAW)[:16])
    receipt = folder/'十进制重放.json'
    audit = read(receipt)
    rule = folder/'规则与范围.json'
    cfg = read(rule)
    check(sha(rule)==audit['binding'] and audit['program']==sha(RAW)==cfg['program']
          and cfg['plan']==sha(PLAN) and cfg['archive']==proof[t] and cfg['bits']==BITS
          and audit['source']==proof[t]['sha256'] and audit['rows']==proof[t]['rows'], 'raw evidence')
    raw = {y:folder/(y+'.parquet') for y in audit['groups']}
    check(all(sha(p)==audit['groups'][y]['sha256'] for y,p in raw.items()),'raw index')
    return receipt, raw, audit, cfg


def run(t):
    proof = acquisition()['tables']
    files = checked_manifest(t,proof)
    tickers = checked_manifest('tickers',proof)
    receipt,raw,audit,cfg = raw_origin(t,proof)
    prior = QDIR/'逐条检查'/(t+'.json')
    old = read(prior)
    check(old['binding']['manifest']==proof[t]['manifest'] and sha(Path(old['file']))==old['sha256'],'prior flags')
    check(sha(QUEUE)==read(PLAN)['artifacts'][QUEUE.name],'queue drift')
    with QUEUE.open(encoding='utf-8-sig') as f:
        tasks = [x for x in csv.DictReader(f) if x['parent']=='Q07' and x['dataset']==t]
    byyear = {Path(x['input']).parent.name[5:]:x for x in tasks}
    check(set(byyear)==set(raw) and len(byyear)==len(tasks)==len(files) and cfg['tasks']==tasks
          and all(files[x['input']]==x['expected_sha256'] for x in tasks),'year set')
    program = sha(Path(__file__))
    root = receipt.parent/('分区复核-'+program[:16])
    guard(root,4<<30)
    root.mkdir(exist_ok=True)
    binding = save_new(root/'规则与范围.json',dict(plan=sha(PLAN),snapshot=V,version=RULE,table=t,
             program=program,raw=sha(receipt),raw_path=str(receipt),prior=sha(prior),master=proof['tickers'],
             sql=CLASS,rule=cfg['rule'],tests='positive, zero, tiny, invalid, negative, empty, infinite, NaN',
             status='D 表示数值检查无冲突但未独立核实。零成交原因、适用性及身份仍待核 P，区间或非数异常保留 E。'))
    year_hashes, totals = {}, {}
    with connect() as db:
        tested = regression(db)
        db.read_parquet(list(tickers),hive_partitioning=False).create_view('tickers')
        db.execute(f"""create temp table products as select ticker,category,exchange from tickers
                       where "table"='{t}'""")
        check(db.sql('select count(*)=count(distinct ticker) from products').fetchall()==[(True,)],'master ambiguity')
        db.read_parquet(old['file'],hive_partitioning=False).create_view('prior')
        for year,task in sorted(byyear.items()):
            guard(root,2<<30)
            output = root/(year+'.json')
            if output.exists():
                recorded = read(output)
                check(recorded['binding']==binding and recorded['year']==year and recorded['input']==task['expected_sha256']
                      and recorded['raw']==sha(raw[year]) and recorded['difference']==0,'continuation')
            else:
                db.read_parquet(task['input'],hive_partitioning=False).create_view('source_rows',replace=True)
                db.read_parquet(str(raw[year]),hive_partitioning=False).create_view('independent',replace=True)
                casts = ','.join(f'try_cast("{v}" as double) as "{v}"' for v in VALUES)
                db.execute(f"""create or replace temp table classified as
                    select ticker,date,({CLASS})::usmallint as flags from
                    (select ticker,date,{casts} from source_rows)""")
                info = audit['groups'][year]
                count,unique_keys,wrong_year = db.sql(f"""select count(*),count(distinct(ticker,date)),
                    count(*) filter(left(date,4)<>'{year}') from classified""").fetchall()[0]
                check(count==unique_keys==info['rows'] and wrong_year==0,'coverage '+year)
                for a,b in [('classified','independent'),('independent','classified')]:
                    check(not db.sql(f'select * from {a} except all select * from {b} limit 1').fetchall(),'key or flag discrepancy '+year)
                expr = {'Q07_INVALID':1,'Q07_RANGE':8,'Q07_SIGN':6,'Q07_NO_VOLUME':16}
                predicates = [f"((c.flags & {bit})<>0) <> ((coalesce(p.mask,0) & {old['bits'][flag]})<>0)" for flag,bit in expr.items()]
                prior_match = db.sql(f"""select count(*),count(*) filter({' or '.join(predicates)})
                    from classified c left join (select * from prior where left(date,4)='{year}') p using(ticker,date)""").fetchall()[0]
                check(prior_match==(count,0),'prior reconciliation '+year)
                histogram = {str(f):n for f,n in db.sql('select flags,count(*) from classified group by flags').fetchall()}
                check(histogram==info['flags'],'flag totals')
                stats = {k:sum(n for f,n in histogram.items() if int(f)&mask) for k,mask in BITS.items()}
                products = [list(r) for r in db.sql("""select coalesce(p.category,'UNKNOWN'),coalesce(p.exchange,'UNKNOWN'),
                       count(*),count(*) filter(flags&16<>0),count(*) filter(flags&48=48),
                       count(*) filter(flags&80=80),count(*) filter(flags&128<>0), count(*) filter(flags&15<>0)
                       from classified left join products p using(ticker) group by 1,2 order by 1,2""").fetchall()]
                check(sum(x[2] for x in products)==count and sum(x[3] for x in products)==stats['zero_volume'],'master screening')
                stats.update(rows=count,zero_moving=sum(x[4] for x in products),zero_changed=sum(x[5] for x in products),
                             zero_index=sum(x[3] for x in products if x[0]=='IDX'),
                             moving_index=sum(x[4] for x in products if x[0]=='IDX'),
                             unknown_type=sum(x[2] for x in products if x[0]=='UNKNOWN'))
                recorded = dict(binding=binding,year=year,input=task['expected_sha256'],raw=sha(raw[year]),
                                difference=0,prior_diff=prior_match[1],totals=stats,products=products)
                save_new(output,recorded)
            year_hashes[year] = sha(output)
            for name,n in recorded['totals'].items():
                totals[name] = totals.get(name,0)+n
            if len(year_hashes)%10==0:
                print(t,year,len(year_hashes),totals['rows'],flush=True)
    check(totals['rows']==proof[t]['rows'] and totals['zero_volume']==old['counts']['Q07_NO_VOLUME'],'prior coverage')
    check(sha(Path(__file__))==program and checked_manifest(t,proof)==files and
          checked_manifest('tickers',proof)==tickers and raw_origin(t,proof)[2]==audit,'sources changed')
    states = {j['id']:'PARTIAL' for j in tasks}
    summary = root/'键级行情复核.json'
    digest = save_new(summary,dict(plan=sha(PLAN),version=RULE,snapshot=V,states=states,binding=binding,
               source=sha(receipt),rows=totals['rows'],totals=totals,tests=tested,byyear=year_hashes,
               product_columns=['category','exchange','rows','zero_volume','zero_moving','zero_changed','subunit_volume','invalid'],
               limits='按本版主档分组，不证明历史身份。原始 ZIP 和标准分区同源，不证明真实交易或停牌。不得授予正式使用资格。'))
    commit({key:(s,summary) for key,s in states.items()})
    print(t,summary,digest,totals)


if __name__=='__main__':
    guard()
    check(len(sys.argv)==2 and sys.argv[1] in ('stocks','funds'),'expected table')
    with external_output_lock(M/('行情数值-'+sys.argv[1]+'.lock')):
        run(sys.argv[1])
