from label_evidence_v32 import TICK
from settlement_index import REM
from settlement_index_check import PACKAGE,filings,review_xml
from terminal_payment_review import read_instrument
from qualified_panel_v321 import BASE,H
from merger_review_v321 import PANEL,RESULT
from sec_snapshot import RECEIPT
from normalize import connect
from center import M,read,sha,guard,check,write,external_output_lock
from trial_v32 import record,task_check,bind,csvfile
from tempfile import TemporaryDirectory
from pathlib import Path
from zipfile import ZipFile
from datetime import datetime
from collections import Counter
import re
from terminal_links_v32 import SEC,table
from sec_snapshot import verify
from settlement_index_check import BRANCH
from research_delivery import REPORT as DELIVERY,received

CODE=Path(__file__).resolve()
OUT=RESULT.parent/('全池事件核验-'+sha(CODE)[:12])
REPORT=OUT/'核对.json'
BIND={H:'193f80f99501dcde259926dbedd02b40c99823c69443327222814954c06fdab8',
      RESULT:'f035040d6d1de6325f474e468348269429e9ccb957dfc7c6aeeb7822135225e3',
      TICK:'0398de923d6f3f23c590157d9543f3a8d59e288bfd178d336db27c4df8239fd8',
      REM/'removal.parquet':'1ad226a3736e49ff7c6b91c0aefd8f45afacd51a48c364290882b482eb5de74b',
      RECEIPT:'1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0',
      SEC/'事件源.json':'078ee4dba56fe41dfa22f730077170ec672b4d416cb84f491406c953b63c81c9',
      DELIVERY:'efd88b4e3bd883304bcb870aad0abe4b5a6e0540c0034a214a876e20ce906708'}
def source(db,pins):
    for p,h in BIND.items():bind(p,h,pins)
    check(verify()==BIND[RECEIPT] and not read(H)['returns_read'] and not read(RESULT)['returns_read'],'sources')
    pins[str(PACKAGE)]=read(RECEIPT)['digest']
    db.read_parquet([bind(Path(p),h,pins) for p,h in read(TICK)['files'].items()],hive_partitioning=False).create_view('master')
    db.read_parquet(str(REM/'removal.parquet')).create_view('rem')
    q=db.execute
    q("set timezone='America/New_York'")
    q("""create temp table ids as select 'SHARADAR:'||permaticker sid,ticker,regexp_extract(secfilings,'CIK=([0-9]+)',1) cik,
       name,category from master where "table"='stocks'""")
    streams=[]
    for name in ['每日','月末']:
        files=[]
        for y,h in read(H)['parts'].items():
            r=BASE/y/'核对.json'
            bind(r,h,pins)
            f=name+'诊断.parquet'
            files.append(bind(r.parent/f,read(r)['files'][f],pins))
        db.read_parquet(files).create_view(name)
        streams.append(f'select freq,d,sid,ticker_hint,cutoff,asof_day from {name}')
    q('create temp table original as '+' union all '.join(streams))
    q("""create temp table pool as select o.*,i.cik,i.ticker,i.category,i.name from original o left join ids i using(sid)""")
    check(q("""select count(*),count(distinct(freq,d,sid)),count(distinct(freq,d)),
       countif(asof_day::date<>cutoff::date),countif(ticker_hint<>ticker) from pool""").fetchall()==[(7612689,7612689,2898,0,0)],'pool')
    q("create temp table scope as select distinct sid,cik,ticker from pool")
    q("""create temp table n0 as select * from rem where filing_date>='2015-01-01' and filing_date<'2026-01-01'""")
    return q("select count(*),count(distinct cik) filter(length(cik)=10),countif(length(cik)<>10 or cik is null) from scope").fetchall()[0]


def scan(db,pins):
    q=db.execute
    with ZipFile(PACKAGE) as z:
        ex={r[0]:r for r in filings(z,'0001354457','25-NSE') if '2015'<=r[3]<'2026'}
        r=q('select * from n0 order by accession')
        cols=[v[0] for v in r.description]
        evidence=[]
        for item in r.fetchall():
            n=dict(zip(cols,item))
            acc=n['accession']
            review_xml(n)
            pins[str((BRANCH/n['source']).resolve())]=n['source_sha256']
            f=ex.pop(acc)
            check((f[1],f[3],f[5])==(n['form'],n['filing_date'],n['original_time']),'exchange registry '+acc)
            check(datetime.fromisoformat(n['original_time'].replace('Z','+00:00'))==datetime.fromisoformat(n['accepted_utc']),'zone')
            evidence.append((acc,read_instrument(n['class_text'])))
        check(not ex and len(evidence)==3540,'directory')
        table(db,'titles','accession varchar,title_kind varchar',evidence)
        q("""create temp table notices as select n.*,title_kind,coalesce(cnt,0) linked_ids
           from n0 n join titles using(accession)
           left join (select cik,count(distinct sid) cnt from scope group by cik) m on n.issuer_cik=m.cik""")
        q("""create temp table link as select n.accession,p.sid,p.cik,p.ticker,n.accepted_utc::timestamptz accepted25,
           n.issuer_file_number file_no,n.title_kind,n.form,n.linked_ids,n.rule_provision
           from scope p join notices n on p.cik=n.issuer_cik""")
        ciks=[t[0] for t in q("select distinct cik from scope where length(cik)=10 order by 1").fetchall()]
        unavailable=[];docs=[]
        for i,cik in enumerate(ciks):
            if 'CIK'+cik+'.json' not in z.NameToInfo:
                unavailable.append(cik)
                continue
            for row in filings(z,cik,'8-K'):
                if '2015'<=row[3]<'2026' and set(row[2].split(','))&{'2.01','3.01','3.03','5.01'}:
                    docs.append((cik,*row))
            if i%1000==0:print(i,len(docs),flush=True)
    table(db,'late','cik varchar,acc varchar,form varchar,items varchar,filed varchar,period0 varchar,ts varchar,doc varchar,num varchar',docs)
    prior=[]
    for part,h in read(SEC/'事件源.json')['parts'].items():
        r=SEC/part/'回读.json'
        bind(r,h,pins)
        prior.append(bind(r.parent/'events.parquet',read(r)['source'],pins))
    db.read_parquet(prior,hive_partitioning=False).create_view('first0')
    q("""create temp table early as select cik,accessionNumber acc,form,items,filingDate filed,reportDate period0,
         acceptanceDateTime ts,primaryDocument doc,fileNumber num from first0 semi join scope using(cik)
         where form like '8-K%' and filingDate>='2015' and filingDate<'2026'
         and list_has_any(string_split(items,','),['2.01','3.01','3.03','5.01'])""")
    q("""create temp table registry as select * exclude(older),bool_or(older) had_early,bool_or(not older) had_late
       from (select *,true older from early union all select *,false older from late) s
       group by all""")
    return unavailable


def reconcile(db):
    q=db.execute
    q("""create temp table aligned as select l.*,r.acc,r.doc,r.items,r.ts::timestamptz accepted8,r.had_early,r.had_late,
       greatest(accepted25,r.ts::timestamptz) joint, list_contains(string_split(r.items,','),'2.01') deal
       from link l join registry r on r.cik=l.cik and lower(trim(r.num))=lower(trim(l.file_no))
       where coalesce(trim(l.file_no),'')<>'' and abs(date_diff('day',accepted25,r.ts::timestamptz))<=31""")
    q("""create temp table hit as select p.sid,p.ticker_hint,p.freq,p.d,p.cutoff,l.accession,l.accepted25,l.title_kind,l.linked_ids,
          l.form,l.file_no,l.rule_provision
       from pool p join link l using(sid) where p.cutoff>=l.accepted25""")
    q("""create temp table dual as select h.*,a.acc,a.accepted8,a.doc,a.items,a.joint,a.deal
          from hit h join aligned a using(accession,sid)
          where a.joint<=h.cutoff and a.had_early and a.had_late""")
    check(not q('select 1 from dual where accepted8>cutoff or accepted25>cutoff or joint>cutoff limit 1').fetchall(),'future')
    check(not q('select 1 from hit group by sid,d,freq,accession having count(*)>1 limit 1').fetchall(),'keys')
    return {k:list(q(sql).fetchall()[0]) for k,sql in {
     'notices':"select count(*),countif(linked_ids=0),countif(linked_ids=1),countif(linked_ids>1) from notices",
     'registry':"select count(*),countif(had_early and had_late),countif(not had_early),countif(not had_late),countif(try_cast(ts as timestamptz) is null) from registry",
     'linked':"select count(*),count(distinct sid),count(distinct accession) from link",
     'hit':"select count(*),count(distinct(sid,d,freq)),count(distinct sid),count(distinct accession) from hit",
     'dual':"select count(*),count(distinct(sid,d,freq)),count(distinct sid),count(distinct accession) from dual",
     'deal':"select count(*),count(distinct(sid,d,freq)),count(distinct sid),count(distinct accession) from dual where deal and linked_ids=1 and title_kind='SHARE_TITLE'"
     }.items()}


def clocks(db):
    batches=read(DELIVERY)['batches']
    rows=[]
    for freq,d,cut,n in db.execute('select freq,d,cutoff,count(*) from pool group by all order by 1,2').fetchall():
        for batch,records in batches.items():
            for scope in (['price','financial'] if freq=='long' else ['price']):
                required=['stocks','actions','tickers'] if scope=='price' else ['fundamentals','tickers']
                status=received(batch,records,required,cut.isoformat())
                rows.append([batch,scope,freq,d,cut.isoformat(),n,max(records[k]['received'] for k in required),status['received_by_cutoff']])
    check(len(rows)==6060,'clock keys')
    return rows


def main():
    task_check()
    guard(OUT,5<<30)
    with connect() as db,TemporaryDirectory(dir=OUT.parent) as td:
        pins={}
        pool=source(db,pins)
        absent=scan(db,pins)
        stats=reconcile(db)
        times=clocks(db)
        tmp=Path(td)/'stage'
        tmp.mkdir()
        for name,order in [('scope','sid'),('notices','accession'),('registry','cik,acc,ts,form,items,filed,period0,doc,num'),
                 ('link','sid,accession'),('aligned','sid,accession,acc,accepted8'),('hit','freq,d,sid,accession'),('dual','freq,d,sid,accession,acc,accepted8')]:
            db.execute(f'copy (select * from {name} order by {order}) to ? (format parquet,compression zstd)',[str(tmp/(name+'.parquet'))])
        csvfile(tmp/'历史收件边界.csv',[['批次','所需资料','频率','信号日','截止','原池','本批收齐UTC','截止前已收到'],*times])
        doc=dict(program=sha(CODE),pins=pins,pool=list(pool),missing_cik_files=absent,stats=stats,
          receipt_rows=len(times),in_time=sum(x[-1] for x in times),files={p.name:sha(p) for p in tmp.iterdir()},
          formal=False,returns_read=False,labels_released=False,
          scope='按2015–2025申报日期完整读取交易所撤销及修订。全观察池按永久号和名义CIK定位，不以末次报价、收益缺口或入选为条件。全部主体现行快照关联只作线索，同档受理前后31个日历日为检索范围。按两份均已受理的较晚时间反查，未据此推定已披露、实际交付或已经退市。历史收件只核两个本机全表归档。')
        write(tmp/REPORT.name,doc)
        if not OUT.exists():tmp.rename(OUT)
        check(read(REPORT)==doc and all(sha(OUT/k)==v for k,v in doc['files'].items()),'receipt')
        record('05',REPORT)
        print(REPORT,sha(REPORT),pool,stats,len(absent),doc['in_time'])

if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):main()
