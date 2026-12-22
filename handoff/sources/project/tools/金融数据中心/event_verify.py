"""Verify archived documents and replay a reversible, two-key semantic correction in isolation."""
from pathlib import Path
from datetime import date
import json
import re
import sys
import zipfile
from center import M,O,V,guard,read,check,sha,external_output_lock
from evidence import save_new,commit
from event_sources import OUT as ARCHIVE
from event_impact import OUT as FIX,ROOT,evidence
from event_replay import OUT as VERIFIED,EARLY
from event_reconcile import OUT as PAIRS
from governance import WORK,PLAN,RULE
from normalize import connect
from verify_overlay import Filing

SCRIPT=Path(__file__)
OUT=WORK/'公司事件独立验收'/sha(SCRIPT)[:16]
CASES={'AMZN':('2004-07-22','197029','0001018724','0001193125-04-122852','Amazon.com, Inc.'),
       'ADBE':('2004-06-17','198450','0000796343','0001104659-04-017178','Adobe Systems Incorporated')}

def independently(p,z):
    x=read(p)
    t=x['ticker']
    day,perma,cik,accession,issuer=CASES[t]
    check((x['rule'],x['security_id'],x['cik'],x['date'],x['accession'],x['snapshot'],x['dataset'],x['field'],
           x['old'],x['new'],x['published'],x['eligible'],x['vendor_available_at'],x['effective_release'])==
          (sha(FIX/'范围.json'),'SHARADAR:'+perma,cik,day,accession,V,'events','eventcodes','21','22',False,False,None,None),'correction scope')
    member,offset=x['locator']
    doc=json.loads(z.read(member))
    check(member.startswith('CIK'+cik) and day<'2004-08-23','date or issuer')
    f=doc.get('filings',{}).get('recent',doc)
    i=int(offset)
    check([f[k][i] for k in ['accessionNumber','form','items','filingDate','acceptanceDateTime']]==
       [accession,'8-K','12',day,x['accepted_utc']],'original member')
    rel=str(int(cik))+'/'+accession.replace('-','')+'/'+f['primaryDocument'][i]
    path=O/'01_原始数据源/SEC/原始申报文件'/rel
    meta=x['filing']
    check(read(path.with_suffix('.htm.json'))==meta and meta['url']=='https://www.sec.gov/Archives/edgar/data/'+rel
       and path==Path(x['raw_path']) and meta['sha256']==sha(path) and meta['bytes']==path.stat().st_size,'original document')
    parser=Filing()
    parser.feed(path.read_text(errors='replace'))
    parser.close()
    text=' '.join(' '.join(parser.parts).split())
    date_text=date.fromisoformat(day).strftime('%B %d, %Y')
    check(issuer.lower() in text.lower() and set(re.findall(r'\bitem\s+(\d+)\b',text,re.I))=={'12'}
          and re.search(r'item 12[.] results of operations and financial condition[.]? on '+date_text+
                    r'.{1,55}announced.{1,65}financial results',text,re.I),'unambiguous result announcement')
    return (t,day,x['security_id'],cik,accession,x['old'],x['new'])

def verify(register):
    guard(OUT,5<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    source,policy=evidence()
    report=FIX/'更正影响.json'
    rec=read(report)
    detail=FIX/'全年份/事件影响.parquet'
    check(policy==read(FIX/'范围.json') and rec['rule']==sha(FIX/'范围.json') and rec['detail']==sha(detail.parent/'回读.json') and
        sha(detail)==read(detail.parent/'回读.json')['file'],'impact proof')
    archive=read(ARCHIVE/'范围.json')['source']
    check(sha(Path(archive['path']))==archive['digest'],'SEC archive')
    patches=[]
    with zipfile.ZipFile(archive['path']) as z:
        for key,h in rec['patches'].items():
            p=ROOT/(key+'.json')
            check(sha(p)==h,'patch drift')
            patches.append(independently(p,z))
    check({a[0] for a in patches}==set(CASES) and len(patches)==2,'two-key scope')
    with connect() as db:
        for name,paths in source['paths'].items():
            db.read_parquet(list(paths),hive_partitioning=False).create_view(name)
        db.read_parquet(str(detail)).create_view('impact')
        db.execute('create temp table patches(ticker varchar,date varchar,security_id varchar,cik varchar,acc varchar,before_code varchar,after_code varchar,primary key(ticker,date))')
        db.executemany('insert into patches values (?,?,?,?,?,?,?)',patches)
        check(db.sql("""select indicator,title from descriptions where "table"='eventcodes' and indicator in ('21','22') order by 1""").fetchall()==
            [('21','Completion of Acquisition or Disposition of Assets'),('22','Results of Operations and Financial Condition')],'code meanings')
        check(db.sql("""select count(*) from patches p join impact i using(ticker,date,security_id,cik)
           where p.acc=i.single_accession and i.filings=1 and i.legacy_single and i.legacy_issue and i.discrepancy
             and i.eventcodes=p.before_code and not i.mixed and not i.eligible""").fetchall()==[(2,)],'target linkage')
        db.execute("""create temp table trial as select e.*,coalesce(p.after_code,e.eventcodes) proposed,
            p.before_code from events e left join patches p using(ticker,date)""")
        check(sorted(db.sql("""select ticker,date,eventcodes,proposed from trial where proposed is distinct from eventcodes""").fetchall())==
            sorted((t,d,'21','22') for t,(d,*rest) in CASES.items()),'change outside scope')
        check(not db.sql("""select 1 from trial where coalesce(before_code,proposed) is distinct from eventcodes limit 1""").fetchall(),'rollback')
        check(db.sql('select count(*) from trial').fetchall()[0][0]==source['inputs']['events']['rows'],'preserved keys')
        years=[list(r) for r in db.sql("""select left(date,4),count(*),countif(archive_gap),countif(no_filing),countif(unknown_code),
            countif(discrepancy),countif(legacy_issue),countif(legacy_single),count(single_accession),countif(mixed)
            from impact group by 1 order by 1""").fetchall()]
        check(years==rec['annual'] and len(years)==len(source['paths']['events']),'annual totals')
        others=db.sql("""select count(*) from impact i join trial t using(ticker,date) where i.mixed and t.proposed=t.eventcodes""").fetchall()[0][0]
        check(others==sum(y[-1] for y in years)>0,'mixed day control')
    verified=VERIFIED/'逐码复核.json'
    totals=read(verified)['totals']
    cert=OUT/'公司事件核验.json'
    states={key:'PARTIAL' for key in source['jobs']}
    data=dict(version=RULE,plan=sha(PLAN),snapshot=V,program=sha(SCRIPT),states=states,source=sha(ARCHIVE/'事件源.json'),
        audit=sha(verified),impact=sha(report),patches=rec['patches'],evidence=sha(PAIRS/'双向核对.json'),old=sha(EARLY/'双向核对.json'),
        coverage=totals,months_or_days_unknown=True,applied_in_isolation=2,reverted_in_isolation=2,mixed_unchanged=others,
        independent_semantic_review=True,published=0,eligible=False,remaining_legacy_single=totals['strict_item12']-len(patches),
        restrictions='限两份原件的事件类型，未改原包。其余同类疑点、独立应有范围、历史证券归属、间接影响、供应商可见时间和缺失范围仍待核。')
    print(save_new(cert,data),len(states),data['remaining_legacy_single'],others)
    if register:
        commit({k:(v,cert) for k,v in states.items()})

if __name__=='__main__':
    with external_output_lock(M/'公司事件独立复算.lock'):
        check(sys.argv[1:] in ([],['--register']),'mode')
        verify('--register' in sys.argv)
