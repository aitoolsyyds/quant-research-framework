"""Apply verified identity holds to diagnostic boards only. Keep each unscored row."""
from whole_pool_clock_v321 import *
from verify_whole_pool_clock_v321 import AUDIT
from terminal_docs_v32 import RAW,verify_doc
from filing_history import clean
from merger_review_v321 import DEST as PATCH, recalculate, locate, setup
from show_history_v321 import INDEX
FILE=Path(__file__).resolve()
DEST=OUT/('主体分流-'+sha(FILE)[:12])
PROOF=DEST/'核对.json'

# Original filing phrases are locators, not a general string-based classifier.
REVIEW={
    'ONCE':('CLOSED_CASH','Merger Sub merged with and into the Company','halt trading in the Shares on December 17, 2019','the right to receive an amount in cash equal to the Offer Price'),
    'BRCD':('UNRELATED_ASSETS','completed the SRA Sale','acquired certain assets'),
    'HOFV':('NEW_LISTING','began trading on the Nasdaq under the symbol','on July 2, 2020'),
    'IRON':('OTHER_TICKER','Common Stock began trading on February 8, 2021','GMTX'),
    'MSON':('NEW_ISSUER','one share of New Misonix common stock for each share of Old Misonix','suspended from trading','September 27, 2019'),
    'ADTN':('NEW_ISSUER','on July 8, 2022','the right to receive one share','ADTN'),
    'FCFS':('SUCCESSOR','the successor issuer to FirstCash','AFF Acquisition'),
    'MTCH':('SEPARATION','completed the separation','on July 1, 2020'),
    'TAST':('HOLDING_REORG','Holding Company Reorganization','OldCRG becoming a wholly-owned subsidiary'),
    'TEAM':('DOMESTICATION','U.S. Domestication','cease trading prior to the open'),
    'WSC':('RECLASSIFICATION','reclassified all outstanding shares of the Class A Common Stock','Mobile Mini')
}
def inputs(db,pins):
    for p,h in [(REPORT,'887ed9b89a7e3df85aadb8114cd24d59fc91102ce29b461e991aaf5ed5397389'),
      (AUDIT,'e1566e81c73456cda429ce48d08ccf0ede02d8a51647ce01f651bb3519c5102c'),
      (INDEX,'8c31b9dc0cd3b4b0d96b0ab6a168168fa80a6337eed59b6625ab2c2b18522220'),(RESULT,BIND[RESULT])]:
        bind(p,h,pins)
        check(not read(p)['returns_read'] and not read(p)['formal'],'scope')
        for k,v in read(p).get('files',{}).items():bind(p.parent/k,v,pins)
    locate(db,pins)
    q=db.execute
    for k in ['scope','dual','registry','notices']:
        db.read_parquet(str(OUT/(k+'.parquet'))).create_view(k)
    db.read_parquet(str(PATCH/'patch.parquet')).create_view('prior_patch')
    q("""create temp table risks as select x.*,p.reason from dual x left join prior_patch p using(freq,d,sid)
        where deal and linked_ids=1 and title_kind='SHARE_TITLE'""")
    for n,u in [('每日','dy'),('月末','mo')]:
        q(f'create temp view {u} as select * from base{n}')
        q(f'create temp view {u}0 as select * from rank{n}')
    q("""create temp table measures as with dates as (select d,lag(d,12) over(order by d) yr_before from (select distinct d from mo)),
ranks as (select 'long' freq, d,sid,m_rank,g_rank,eq_rank,null up_rank,null down_rank,yr_before lag_day,reportperiod from mo0 join dates using(d) join (select sid,d,reportperiod from mo) using(sid,d) semi join risks using(sid,d) union all
select 'short',d,sid,null,null,null,up_rank,down_rank,lag_day,null from dy0 join (select sid,d,lag_day from dy) using(sid,d) semi join risks using(sid,d)),
revised as (select a.* exclude(m_rank,g_rank,eq_rank,up_rank,down_rank),if(p.sid is null,a.m_rank,p.m_rank) m_rank,if(p.sid is null,a.g_rank,p.g_rank) g_rank,if(p.sid is null,a.eq_rank,p.eq_rank) eq_rank,if(p.sid is null,a.up_rank,p.up_rank) up_rank,if(p.sid is null,a.down_rank,p.down_rank) down_rank from ranks a left join prior_patch p using(freq,sid,d))
select r.*,s.* exclude(d,sid,freq),least(m_rank,g_rank,eq_rank,up_rank,down_rank) best from risks r join revised s using(freq,d,sid)""")
    check(q("""select count(*),count(distinct(sid,d,freq)),count(best),countif(best<=20)
            from measures""").fetchall()==[(10283,10282,9524,125)],'all signals')
    check(not q("select 1 from measures where reason is not null and reason<>'SEC_IDENTITY_REVIEW'").fetchall(),'unexpected reason')

def evidence(db,pins,tmp):
    q=db.execute
    sources=q("""select distinct ticker_hint,sid,cik,acc,doc,accession,accepted8,accepted25
         from measures join scope using(sid) where reason is null order by 1""").fetchall()
    check(len(sources)==len(set(r[0] for r in sources))==21 and set(REVIEW)<={r[0] for r in sources},'filings')
    details={}
    for t,s,c,acc,name,notice,t8,t25 in sources:
        rel=str(int(c))+'/'+acc.replace('-','')+'/'+name
        f=RAW/rel
        meta=verify_doc(rel)
        bind(f,meta['sha256'],pins)
        bind(f.with_suffix(f.suffix+'.json'),meta['receipt'],pins)
        text=clean(f.read_text(errors='replace')).lower()
        tag,*fragments=REVIEW.get(t,('ALREADY_UNSCORED',))
        loc=[text.index(k.lower()) for k in fragments]
        details[t]=dict(sid=s,relative=rel,accession=acc,notice=notice,accepted=t8.isoformat(),
            accepted25=t25.isoformat(),status=tag,offsets=loc,**meta)
    check(not q("""select 1 from measures where reason is null and best is not null and ticker_hint not in
        (select unnest(?))""",[list(REVIEW)]).fetchall(),'scored scope')
    q("""create temp table holds as select freq,d,sid,'DIRECT_CLOSED' hold_kind from measures
      where ticker_hint='ONCE' and sid='SHARADAR:187417' and acc='0001193125-19-315712' and joint<=cutoff""")
    check(q("select count(*),countif(scored) from holds join allkeys using(freq,d,sid)").fetchall()==[(7,2)],'ONCE')
    check(not q("select 1 from prior_patch join holds using(freq,d) limit 1").fetchall(),'overlap')
    check(q("""select count(*) from registry where cik=(select cik from scope where ticker='BRCD')
        and acc='0001193125-17-347092' and ts::timestamptz>(select max(cutoff) from measures where ticker_hint='BRCD')""").fetchall()==[(1,)],'late alternative')
    q("""copy (select * from measures order by freq,d,sid,acc) to ? (format parquet,compression zstd)""",[str(tmp/'关联明细.parquet')])
    periods=q("""select ticker_hint,sid,d,cutoff::varchar,reportperiod,g_rank,eq_rank,acc
        from measures where g_rank is not null and reportperiod::date<joint::date order by d""").fetchall()
    check(len(periods)==9 and [x[0] for x in periods if x[5]<=20]==['MSON','MSON'],'accounting')
    csvfile(tmp/'财报归属待核.csv',['主档代码 编号 日期 截止 财报期末 毛利名次 等权名次 申报号'.split(),*periods])
    lines=['主档代码 永久编号 关联键 已评分 进入任一榜前20 最早信号日 最后信号日 研判 申报号 原件'.split()]
    for t,s,n,k,m,a,b in q("""select ticker_hint,sid,count(*),count(best),countif(best<=20),min(d),max(d)
          from measures where reason is null group by 1,2 order by 1""").fetchall():
        v=details[t]
        lines.append([t,s,n,k,m or 0,a,b,v['status'],v['accession'],'https://www.sec.gov/Archives/edgar/data/'+v['relative']])
    csvfile(tmp/'原件与影响.csv',lines)
    return details

def run(db):
    guard(DEST,5<<30)
    pins=setup(db)
    inputs(db,pins)
    with TemporaryDirectory(dir=OUT) as td:
        tmp=Path(td)/'next'
        tmp.mkdir()
        details=evidence(db,pins,tmp)
        stats=recalculate(db,pins,tmp)
        q=db.execute
        q("""create temp table final_patch as select * from prior_patch union all select * from patch""")
        q("""create temp table final_windows as select * from updated union all select m.*
            from read_parquet(?) m anti join affected a on a.freq=m.freq and a.d::date=m.signal_day""",[str(PATCH/'combined.parquet')])
        for name,table_name,sort in [('patch','final_patch','freq,d,sid'),('combined','final_windows','branch,signal_day,horizon')]:
            (tmp/(name+'.parquet')).rename(tmp/('新增'+name+'.parquet'))
            q(f'copy (select * from {table_name} order by {sort}) to ? (format parquet,compression zstd)',[str(tmp/(name+'.parquet'))])
        check(q('select count(*),count(distinct (signal_day,branch,horizon)) from final_windows').fetchall()==[(23712,23712)],'calendar')
        check(q("select count(*) from patch where reason='SEC_IDENTITY_REVIEW'").fetchall()==[(2,)],'new holds')
        doc=dict(code=sha(FILE),pins=pins,filings=details,summary=stats,files={f.name:sha(f) for f in tmp.iterdir()},
            formal=False,returns_read=False,labels_released=False,
            scope='按信号截止已受理的完成申报及交易所原件隔离 ONCE。两日重排，另五日已缺值。BRCD 先期资产出售不证明股票终止，另一申报晚于截止。重组沿用代码或历史报表不能据此确认为同一经济主体。财报期早于两件受理下限仅提示待核。未读取观察收益。')
        write(tmp/PROOF.name,doc)
        if not DEST.exists():tmp.rename(DEST)
        check(read(PROOF)==doc and all(sha(DEST/k)==v for k,v in doc['files'].items()),'readback')
        record('05',PROOF)
        print(PROOF,sha(PROOF),stats)
if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'),connect() as db:run(db)
