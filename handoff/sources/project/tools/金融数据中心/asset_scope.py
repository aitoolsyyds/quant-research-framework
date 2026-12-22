"""A05. Measure what was observed. No claim of historical eligibility or completeness."""
from center import O, M, V, read, sha, guard, check, external_output_lock
from governance import RULE, WORK, PLAN, FIELDS, SNAP, bind
from evidence import acquisition, commit, save_new
from normalize import connect, quote
from collections import Counter
from pathlib import Path
import csv, io, zipfile

MASTER=['table','exchange','category','isdelisted','location']
GROUPS={'tickers':['table','exchange','category','isdelisted','location','currency'],
        'fundamentals':['dimension'],'actions':['action'],'sp500':['action'],
        'holdings':['securitytype'],'insiders':['formtype','transactioncode'],'descriptions':['table']}
def master_from_archive(item,digest):
    path=Path(item['path'])
    check(sha(path)==digest,'ticker archive')
    result=Counter()
    with zipfile.ZipFile(path) as z,z.open(z.namelist()[0]) as raw:
        for row in csv.DictReader(io.TextIOWrapper(raw,encoding='utf-8-sig',newline='')):
            result[tuple(row[f] for f in MASTER)]+=1
    return result

def date_stats(db,name,col,n):
    f=quote(col)
    a,b,blanks,bad,ok=db.execute(f"""select min(d)::varchar,max(d)::varchar,countif(missing),
        countif(not missing and d is null),count(d) from (select try_cast({f} as date) d,
        coalesce({f},'')='' missing from {name})""").fetchall()[0]
    check(ok+blanks+bad==n,'date accounting')
    return dict(first=a,last=b,valid=ok,empty=blanks,invalid=bad)

def run():
    guard(WORK)
    proof=acquisition()
    inv=read(SNAP)
    plan=read(PLAN)
    check(bind()==plan['binding'] and sha(FIELDS)==plan['artifacts'][FIELDS.name],'stale plan')
    fields=read(FIELDS)
    ref=read(O/'05_检索与数据接口/候选目录.json')
    master=master_from_archive(inv['tickers'],proof['tables']['tickers']['sha256'])
    stats={}
    with connect() as db:
        db.execute(f"""attach '{ref['path']}' as src (read_only)""")
        for t,i in inv.items():
            guard(WORK)
            meta_path=O/'02_标准化数据'/t/V/'manifest.json'
            check(sha(meta_path)==proof['tables'][t]['manifest']==ref['manifests'][t],t+' manifest')
            meta=read(meta_path)
            check(all(sha(Path(k))==v for k,v in meta['files'].items()),t+' partition hash')
            name='src.candidate.'+quote(t)
            obs=[c[0] for c in db.execute('select * from '+name+' limit 0').description]
            check(obs==i['fields']+['_quality','_snapshot'],t+' fields')
            sql=['count(*)']
            if 'ticker' in obs:sql.append("count(distinct nullif(ticker,''))")
            if 'investorid' in obs:sql.append("count(distinct nullif(investorid,''))")
            counts=db.execute('select '+','.join(sql)+' from '+name).fetchall()[0]
            n=counts[0]
            check(n==meta['rows']==meta['unique_rows']==proof['tables'][t]['rows'],t+' count')
            record=dict(rows=n,field_count=len(i['fields']),fields=i['fields'],pk=i['pk'],partitions=len(meta['files']),
                fetched=meta['fetched'],modified=meta['modified'],dates={},groups={},archive=meta['sha256'])
            if 'ticker' in obs:record['nonempty_ticker_codes']=counts[1]
            if 'investorid' in obs:record['nonempty_investor_codes']=counts[-1]
            for f in fields:
                if f['table']==t and f['source']['unittype'].startswith('date'):
                    record['dates'][f['field']]=date_stats(db,name,f['field'],n)
            if 'date' in obs:
                yr=db.execute(f"""select coalesce(year(try_cast(date as date))::varchar,'UNKNOWN'),count(*)
                    from {name} group by 1 order by 1""").fetchall()
                check(sum(v for k,v in yr)==n,'year counts')
                record['years']=dict(yr)
                dates=record['dates']['date']
                check((dates['first'],dates['last'],dates['empty']+dates['invalid'])==
                      (meta['first'],meta['last'],meta['invalid_dates']),t+' dates')
            for col in GROUPS.get(t,[]):
                data=db.execute(f'select {quote(col)},count(*) from {name} group by 1 order by 1').fetchall()
                check(sum(v for _,v in data)==n,'group')
                record['groups'][col]=dict(data)
            stats[t]=record
            print(t,n,record['dates'].get('date',{}),flush=True)
        cols=','.join(map(quote,MASTER))
        sql=db.execute(f'select {cols},count(*) from src.candidate.tickers group by all').fetchall()
        check(master==Counter({row[:-1]:row[-1] for row in sql}) and sum(master.values())==stats['tickers']['rows'],'metadata groups')
        dimensions=db.execute("""select dimension,min(date),max(date),min(reportperiod),max(reportperiod),count(*)
              from src.candidate.fundamentals group by dimension order by dimension""").fetchall()
        check({r[0]:r[-1] for r in dimensions}==stats['fundamentals']['groups']['dimension'] and
              {r[0] for r in dimensions}==set('ARQ ARY ART MRQ MRY MRT'.split()),'financial dimensions')
        for t in ('stocks','funds'):
            pairs=db.execute(f"""with data as (select distinct ticker from src.candidate.{t}),
                master as (select ticker,permaticker from src.candidate.tickers where "table"='{t}')
                select countif(d.ticker is null),countif(m.ticker is null),count(distinct m.permaticker),
                count(distinct d.ticker) from master m full outer join data d on m.ticker=d.ticker""").fetchall()[0]
            stats[t]['snapshot_code_comparison']=dict(zip(['master_only','price_only','permaticker','ticker'],pairs))
    location=Counter()
    categories=Counter()
    exchanges=Counter()
    for (t,exchange,category,delisted,loc),n in master.items():
        if t not in ('stocks','funds'):continue
        location[loc.rsplit(';',1)[-1].strip()]+=n
        categories[category]+=n
        exchanges[exchange]+=n
    n=sum(v['rows'] for v in stats.values())
    count=sum(v['field_count'] for v in stats.values())
    check(count==len(fields)==plan['fields'] and n==proof['total_rows'] and plan['binding']==bind(),'totals')
    out=WORK/'覆盖边界'
    out.mkdir(exist_ok=True)
    proof_path=out/'A05.json'
    report=dict(plan=sha(PLAN),snapshot=V,version=RULE,states={'A05':'VERIFIED'},program=sha(Path(__file__)),
        rows=n,fields=count,tables=stats,financial_dimensions=[dict(zip(['dimension','first_date','last_date','first_period','last_period','rows'],r)) for r in dimensions],
        master_columns=MASTER+['rows'],master_groups=[list(k)+[v] for k,v in sorted(master.items())],
        price_master=dict(location_suffix=dict(sorted(location.items())),exchange=dict(sorted(exchanges.items())),
            product=dict(sorted(categories.items())),country_of_listing='UNKNOWN'),
        scope='仅核对已下载表的观察范围。股票和基金主档以表内证券计数。空字符串保留，地区取 SEC 注册地点末段，不能推断上市国籍或历史交易市场。交易所为主档标签，INDEX 不是交易所。代码差异另核，不用于历史身份、应有性或发布。')
    save_new(proof_path,report)
    commit({'A05':('VERIFIED',proof_path)})
    print('A05',n,count,len(location)-int('' in location),location[''],stats['stocks']['snapshot_code_comparison'],stats['funds']['snapshot_code_comparison'])
if __name__=='__main__':
    guard()
    with external_output_lock(M/'覆盖盘点.lock'):run()
