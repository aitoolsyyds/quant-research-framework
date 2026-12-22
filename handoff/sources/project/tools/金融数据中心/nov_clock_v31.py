"""Evidence at 2026-11-30, both annual and quarterly branches. No scores, no outcomes."""
import json
from collections import defaultdict
from datetime import datetime
from zipfile import ZipFile
from study_v31 import Path,PINS,read,check,study,pin
from check_watch_inputs_dec16 import SRC,PINS as SNAPSHOTS
from research_gp_clock import CAL
from kibot_reference import BRANCH

SNAP=SRC/'long.json'
PINS.update({SNAP:SNAPSHOTS['long'],CAL:'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14'})
SEC={
  "company_tickers_exchange.json": "b8a8ce27ecd2ccb60d19c9e7b9bf6258758da81c0b41086a9c776b40e56d74e5",
  "submissions.zip": "6e03e32b6e43ae4730a643c518983fb75998cd326b9f67a33016ef29cf480e74",
  "companyfacts.zip": "5b949f4cdad1bac120e5692be4fa9f2c12b3f787e3553b7e6cb207d0567adc42"
}
CUT='2026-11-30 21:00:01+00:00'


def sec_archive(name):
    p=(BRANCH/'raw'/name).resolve(strict=True)
    meta=p.with_suffix(p.suffix+'.meta.json')
    pin(meta,SEC[name])
    r=read(meta)
    check(r['http_status']==200 and r['url'].startswith('https://www.sec.gov/') and
          r['url'].endswith('/'+name) and p.stat().st_size==r['bytes'] and
          datetime.fromisoformat(r['downloaded_at_utc'])<=datetime.fromisoformat(CUT),'SEC time')
    pin(p,r['sha256'])
    return p,r['downloaded_at_utc']


def prepare(db):
    q=db.execute
    snap=read(SNAP)
    check(snap['meta']['clock']==CUT,'cutoff')
    inputs={Path(k).name:Path(pin(Path(k),h)) for k,h in snap['sources'].items()
            if Path(k).name.startswith(('tickers.','fundamentals.','download_manifest.'))}
    for table in ['tickers','fundamentals']:
        item,=[r for r in read(inputs['download_manifest.json'])['tables'] if r['table']==table]
        report=read(inputs[table+'.audit.json'])
        check(item['status']=='DOWNLOADED' and item['completed_at']==snap['meta']['received'][table]
          and datetime.fromisoformat(item['completed_at'])<=datetime.fromisoformat(CUT)
          and item['sha256']==report['source_sha256']==PINS[inputs[table+'.zip']]
          and report['parquet_sha256']==PINS[inputs[table+'.parquet']],'source')
        db.read_parquet(str(inputs[table+'.parquet'])).create_view(table)
        check(q('select count(*) from '+table).fetchall()==[(report['rows_after'],)],'count')
    tickers,sec_time=sec_archive('company_tickers_exchange.json')
    lookup=defaultdict(list)
    for cik,_,s,ex in read(tickers)['data']:
        if ex=='Nasdaq':
            lookup[s].append(cik)
    q('create temp table candidates(sid varchar,ticker varchar,sec_ids bigint[],prior_presence boolean)')
    db.executemany('insert into candidates values (?,?,?,?)',[(r['security_id'],r['symbol'],lookup[r['symbol']],
        r['report_present']) for r in snap['rows'] if r['decision']=='ELIGIBLE_OBSERVED'])
    q("""create temp table pool as select c.*,t.currency,
        try_cast(regexp_extract(t.secfilings,'CIK=([0-9]+)',1) as bigint) as cik
        from candidates c left join tickers t on c.ticker=t.ticker and c.sid='SHARADAR:'||t.permaticker
        and t."table"='stocks'""")
    check(q('select count(*),count(distinct sid),count(distinct ticker) from pool').fetchall()==[(2647,2647,2647)],'pool')
    archive,received=sec_archive('submissions.zip')
    rows=[]
    with ZipFile(archive) as z:
        for cik, in q('select distinct cik from pool where cik>0 order by cik').fetchall():
            name=f'CIK{cik:010}.json'
            if name not in z.NameToInfo:
                continue
            d=json.loads(z.read(name))
            check(int(d['cik'])==cik,'SEC member')
            f=d['filings']['recent']
            for i,form in enumerate(f['form']):
                if form not in ('10-K','10-Q','10-K/A','10-Q/A') or f['reportDate'][i]<'2024-03-01':
                    continue
                rows.append([cik,form,f['reportDate'][i],f['filingDate'][i],f['accessionNumber'][i],f['acceptanceDateTime'][i]])
    q('create temp table filings(cik bigint,form varchar,period_end varchar,filed varchar,acc varchar,accepted varchar)')
    db.executemany('insert into filings values (?,?,?,?,?,?)',rows)
    q("""create temp table sessions as select session_date::date d,"close"::timestamptz closing
       from read_csv(?,all_varchar=true) where session_date>='2024-01-01'""",[str(CAL)])
    check(q("select closing+interval '1 second'=?::timestamptz from sessions where d='2026-11-30'",[CUT]).fetchall()==[(True,)],'calendar')
    q("""create temp table selected as with visible as (
        select p.*,f.dimension,f.date as file_day,f.lastupdated,f.reportperiod,f.fiscalperiod,
          date_diff('month',f.reportperiod::date,date '2026-11-30') age,
          case when right(f.fiscalperiod,2) in ('FY','Q4') then '10-K' else '10-Q' end expected,
          count(*) over(partition by sid,dimension,left(reportperiod,7)) versions,
          row_number() over(partition by sid,dimension,left(reportperiod,7)
             order by reportperiod desc,f.date desc,f.fiscalperiod desc,f.lastupdated desc) pick,
          4*try_cast(left(f.fiscalperiod,4) as int)+try_cast(right(f.fiscalperiod,1) as int) fq,
          (month(f.reportperiod::date)+3*(4-try_cast(right(f.fiscalperiod,1) as int))-1)%12 fy
        from pool p join fundamentals f using(ticker)
        where dimension in ('ARY','ARQ') and f.reportperiod between '2024-03-01' and '2026-06-30'
         and f.date<'2026-11-30' and f.lastupdated<='2026-11-30')
       select *,row_number() over(partition by sid,dimension order by age) as slot
       from visible where pick=1 qualify slot<=if(dimension='ARQ',4,1)""")
    q("""create temp table legs as with matches as (
        select s.sid,s.dimension,s.slot,countif(f.form=s.expected) originals,
         countif(f.form=s.expected||'/A') revisions,
         countif(f.form=s.expected and f.filed=s.file_day) exact_days,
         min(f.acc) filter(f.form=s.expected and f.filed=s.file_day) accession,
         min(f.accepted) filter(f.form=s.expected and f.filed=s.file_day) accepted
        from selected s left join filings f on s.cik=f.cik and s.reportperiod=f.period_end group by 1,2,3)
       , joined as (select s.*,m.* exclude(sid,dimension,slot),
         (select min(closing) from sessions where d>s.file_day::date) model_next,
         (select min(closing) from sessions where d>=date_trunc('month',s.reportperiod::date)+interval '5 months') anchor_time,
         ?::timestamptz vendor_received,?::timestamptz sec_received,?::timestamptz cutoff
         from selected s join matches m using(sid,dimension,slot)) select s.*,
         coalesce(versions=1 and originals=1 and revisions=0 and exact_days=1 and
           regexp_matches(accepted,'(Z|[+-][0-9][0-9]:[0-9][0-9])$') and
           try_cast(accepted as timestamptz)<=least(vendor_received,sec_received,cutoff)
           and model_next<=cutoff and anchor_time<=cutoff and s.reportperiod<=s.file_day
           and s.lastupdated>=s.file_day,false) as clocks_match
        from joined s""",
        [snap['meta']['received']['fundamentals'],received,CUT])
    q("""create temp table checks as with branches as (
       select p.*,b.dimension from pool p cross join (values ('ARQ'),('ARY')) b(dimension)),
       agg as (select sid,dimension,count(*) parts,min(age) newest,max(age) oldest,
          countif(clocks_match) ontime,countif(versions>1) multi,countif(revisions>0) amended,
          case when dimension='ARQ' then count(*)=4 and count(fq)=4 and count(distinct fq+slot)=1
            and count(distinct fy)=1 and bool_and(regexp_matches(fiscalperiod,'^[0-9]{4}-Q[1-4]$'))
            else count(*)=1 and right(min(fiscalperiod),2)='FY' end axis_ok
          from legs group by 1,2)
       select b.*,a.* exclude(sid,dimension),case
         when parts is null then 'NO_WINDOW' when newest>18 then 'STALE'
         when not coalesce(axis_ok,false) then 'AXIS_OR_INCOMPLETE'
         when multi>0 or amended>0 then 'VERSION_REVIEW'
         when len(sec_ids)<>1 or cik is null or sec_ids[1]<>cik then 'ISSUER_REVIEW'
         when ontime<>parts then 'FILING_OR_TIME_REVIEW' else 'CLOCK_LINK' end result,
         'C' research_grade,false as qualified
       from branches b left join agg a using(sid,dimension)""")
    check(q('select count(*),count(distinct(sid,dimension)) from checks').fetchall()==[(5294,5294)],'branches')
    return dict(signal='2026-11-30',clock=CUT,scope=2647,sec_catalog=sec_time,submissions=received,
        calendar_latest_report_month='2026-06',legs=q('select count(*) from legs').fetchall()[0][0],
        by_branch=[list(r) for r in q('select dimension,result,count(*) from checks group by 1,2 order by 1,2').fetchall()],
        any_clock_link=q("select count(distinct sid) from checks where result='CLOCK_LINK'").fetchall()[0][0],
        qualified=0),[('月末财报时点明细','legs','sid,dimension,slot'),('月末财报分支','checks','sid,dimension')]


if __name__=='__main__':
    study(__file__,'十一月末原报可用时点','11月30日已收原件。按冻结锚点分别检查年度和连续四季，未核准金额、修订、证券沿革或收盘资格。',prepare,'03')
