"""Rebuild filing links from independent key sets and check all historical receipt cutoffs."""
from whole_pool_clock_v321 import *
from comparison_scope_v321 import compare
from collections import defaultdict
import csv
FILE=Path(__file__).resolve()
AUDIT=OUT/('独立全池复核-'+sha(FILE)[:12]+'.json')
def dt(x):
    return datetime.fromisoformat(x.replace('Z','+00:00'))

def verify_all(db):
    task_check()
    guard(OUT,4<<30)
    p=read(REPORT)
    check(sha(REPORT)=='887ed9b89a7e3df85aadb8114cd24d59fc91102ce29b461e991aaf5ed5397389' and p['program']==sha(CODE),'revision')
    for f,h in p['pins'].items():check(sha(Path(f))==h,'input '+f)
    for f,h in p['files'].items():
        check(sha(OUT/f)==h,f)
        if f.endswith('.parquet'):db.read_parquet(str(OUT/f)).create_view(f[:-8])
    q=db.execute
    q("set timezone='America/New_York'")
    paths=[str(BASE/y/(k+'诊断.parquet')) for y in read(H)['parts'] for k in ('每日','月末')]
    q("""create temp table pool as select sid,ticker_hint,freq,d,cutoff from read_parquet(?,union_by_name=true)""",[paths])
    db.read_parquet(list(read(TICK)['files']),hive_partitioning=False).create_view('tk')
    q("""create temp view rebuilt as select distinct p.sid,regexp_extract(t.secfilings,'CIK=([0-9]+)',1) cik,t.ticker
        from (select distinct sid from pool) p left join tk t on t."table"='stocks'
        and t.permaticker::varchar=split_part(p.sid,':',2)""")
    compare(db,'scope','rebuilt')
    expected=set()
    batches=read(DELIVERY)['batches']
    for f,d,c,n in q('select freq,d,cutoff,count(*) from pool group by all').fetchall():
        for batch,items in batches.items():
            for group,names in [('price',['tickers','actions','stocks']),('financial',['tickers','fundamentals'])]:
                if f=='short' and group=='financial':continue
                t=max(dt(items[k]['received']) for k in names)
                expected.add((batch,group,f,d,c,n,t,t<=c))
    with (OUT/'历史收件边界.csv').open(encoding='utf-8-sig') as fp:
        data=list(csv.reader(fp))[1:]
    check(len(expected)==len(data)==6060,'times')
    for b,g,f,d,c,n,t,y in data:
        check(y=='False','receipt')
        expected.remove((b,g,f,d,dt(c),int(n),dt(t),False))
    check(not expected,'coverage')
    observed={}
    r=q('select * from notices')
    cols=[c[0] for c in r.description]
    for row in r.fetchall():
        n=dict(zip(cols,row))
        review_xml(n)
        observed[n['accession']]=(n['form'],n['original_time'])
    with ZipFile(PACKAGE) as z:
        check(observed=={t[0]:(t[1],t[5]) for t in filings(z,'0001354457','25-NSE') if 2015<=int(t[3][:4])<=2025}
               and len(observed)==3540,'exchange forms')
        later=set(q('select * exclude(had_late,had_early) from registry where had_late').fetchall())
        for (cik,) in q('select distinct cik from scope where length(cik)=10').fetchall():
            for row in filings(z,cik,'8-K'):
                if '2015'<=row[3]<'2026' and any(k in ('2.01','3.01','3.03','5.01') for k in row[2].split(',')):
                    later.remove((cik,*row))
        check(not later,'extra filing')
    old=[str(SEC/x/'events.parquet') for x in read(SEC/'事件源.json')['parts']]
    db.read_parquet(old,hive_partitioning=False).create_view('vintage')
    q("""create temp view early as select distinct cik,accessionNumber,form,items,filingDate,reportDate,acceptanceDateTime,primaryDocument,fileNumber
       from vintage semi join scope using(cik) where starts_with(form,'8-K') and left(filingDate,4) between '2015' and '2025'
       and regexp_matches(items,'(^|,)(2[.]01|3[.]0[13]|5[.]01)(,|$)')""")
    q('create temp view expected as select * exclude(had_early,had_late) from registry where had_early')
    compare(db,'early','expected')
    changes=q("""select a.acc,date_diff('minute',b.ts::timestamptz,a.ts::timestamptz) from registry a join registry b
        using(cik,acc,form,items,filed,period0,doc,num) where not a.had_late and not b.had_early order by 1""").fetchall()
    check(Counter(x[1] for x in changes)=={240:12,300:3} and q('select count(*) from registry where had_early<>had_late').fetchall()==[(30,)],'revisions')
    q("""create temp view exchange_keys as select p.sid,p.ticker_hint,p.freq,p.d,p.cutoff,n.accession,
        n.original_time::timestamptz accepted25,n.title_kind,n.linked_ids,n.form,n.issuer_file_number file_no,n.rule_provision
        from pool p join scope s using(sid) join notices n on n.issuer_cik=s.cik and n.original_time::timestamptz<=p.cutoff""")
    compare(db,'exchange_keys','hit')
    q("""create temp view pairs as select e.*,a.acc,a.ts::timestamptz t,a.doc,a.items,
        if(t>accepted25,t,accepted25) joint,regexp_matches(a.items,'(^|,)2[.]01(,|$)') deal
        from exchange_keys e join scope s using(sid) join registry a on a.cik=s.cik
        where a.had_early and a.had_late and a.ts::timestamptz<=e.cutoff and trim(e.file_no)!=''
        and upper(trim(e.file_no))=upper(trim(a.num)) and abs(accepted25::date-a.ts::timestamptz::date)<=31""")
    compare(db,'pairs','dual')
    check(q("""select count(*),count(distinct (sid,d,freq)) from pool""").fetchall()==[(7612689,7612689)],'pool')
    doc=dict(source=sha(REPORT),code=sha(FILE),forms=len(observed),clock_offsets=list(map(list,changes)),receipts=len(data),
        rows=7612689,dual=q('select count(*) from pairs').fetchall()[0][0],returns_read=False,formal=False,labels_released=False,
        scope='从原始诊断和申报索引双向核对全池事件键与收件时间。15 份时间有整小时差异，未推定原因。两版不一致的时间不作为共同受理依据。')
    if not AUDIT.exists():write(AUDIT,doc)
    check(read(AUDIT)==doc,'receipt')
    record('05',AUDIT)
    print(AUDIT,sha(AUDIT))
if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'),connect() as db:verify_all(db)
