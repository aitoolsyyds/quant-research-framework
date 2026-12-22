"""Independently reproduce every D008 source key and every SEC candidate token from the frozen extraction."""
import csv
from collections import Counter,defaultdict
from datetime import datetime
from pathlib import Path
import shutil
import sys
import tempfile
import zipfile
from zoneinfo import ZoneInfo

from center import M,V,check,guard,read,sha,external_output_lock
from evidence import save_new
from event_reconcile import OUT as PAIRS,scope
from governance import WORK,PLAN,RULE,SNAP
from normalize import connect
from security_replay import raw

SCRIPT=Path(__file__)
OUT=WORK/'公司事件复核'/sha(SCRIPT)[:16]
EARLY=PAIRS.parent/'8436c8cbff994796'
NY=ZoneInfo('America/New_York')
LEGACY='- 51 21 13 40 81 52 91 53 71 55 54 22 15'.split()
def translate(form,items,book):
    name=form.removesuffix('/A')
    if name=='8-K':
        for k in items.split(','):
            code=None
            if k.isdigit() and 1<=int(k)<len(LEGACY):
                code=LEGACY[int(k)]
            elif len(k)==4 and k[1:3]=='.0' and k!='1.05':
                code=k[0]+k[3]
            yield k,code if code in book else None
    else:
        actual=None
        for c,names in [('34',('SC 13G','SCHEDULE 13G')),('35',('SC 13D','SCHEDULE 13D')),
                         ('36',('NT 10-K','NT 10-Q')),('37',('SC TO-I','SC TO-T'))]:
            if name in names:
                actual=c
        yield name,actual if actual in book else None

def bound():
    pair=PAIRS/'双向核对.json'
    cfg=scope()
    check(read(PAIRS/'范围.json')==cfg and read(pair)['rule']==sha(PAIRS/'范围.json'),'pair input')
    old=EARLY/'双向核对.json'
    check(sha(old)=='99cac4512d1dbbdd8e7bea9cedf8003872f9423d5261006cc34c14906c9e7ab2' and
        sha(EARLY/'试算程序.py')==read(EARLY/'范围.json')['program'] and read(old)['rule']==sha(EARLY/'范围.json'),'baseline')
    source=read(SNAP)
    check(sha(Path(source['events']['path']))==cfg['inputs']['events']['sha256'],'raw vendor events')
    book={r['indicator']:r['title'] for r in raw(Path(source['descriptions']['path']),cfg['inputs']['descriptions']['sha256'])
          if r['table']=='eventcodes'}
    check('Acquisition' in book['21'] and 'Results of Operations' in book['22'] and
        list(translate('8-K','12,2,1.05,2.02,6.06',book))==[('12','22'),('2','21'),('1.05',None),('2.02','22'),('6.06',None)]
        and list(translate('SCHEDULE 13D/A','',book))==[('SCHEDULE 13D','35')],'positive and negative controls')
    return dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,pair=sha(pair),prior=sha(old),book=book,
       policy=cfg['policy'],change='复核纽约接收日与登记日的顺序，按主体及申报号消除跨卷相同申报的重复计数，保留所有成员与序号。'),cfg

def bind_year(db,y):
    for prefix,folder in [('',PAIRS),('before_',EARLY)]:
        m=folder/y/'回读.json'
        check(read(folder/'双向核对.json')['parts'][y]==sha(m),'summary '+y)
        for f,h in read(m)['files'].items():
            p=m.parent/f
            check(sha(p)==h,'year hash')
            db.read_parquet(str(p),hive_partitioning=False).create_view(prefix+p.stem,replace=True)

def compare(db,year,book,first,last):
    bind_year(db,year)
    q=lambda sql:db.sql(sql).fetchall()
    def same(a,b,label):
        check(not q(f'({a}) except all ({b}) limit 1') and not q(f'({b}) except all ({a}) limit 1'),label)
    same("select ticker,date,eventcodes from original where left(date,4)='"+year+"'",
         "select ticker,date,string_agg(code,'|' order by code) from observed group by ticker,date",'raw event rows')
    check(not q("""select 1 from observed p left join identity_master m using(ticker)
           where p.security_id is distinct from m.security_id or p.cik is distinct from m.cik or
           p.eligible or p.vendor_available_at is not null limit 1"""),'identity/eligibility')
    check(not q("""select 1 from filed where eligible or vendor_available_at is not null or
           try_cast(acceptanceDateTime as timestamptz) is distinct from accepted_utc limit 1"""),'SEC time')
    same("select * exclude(filings) from observed","select * exclude(filings) from before_observed","downstream change")
    same("select * exclude(filings,amendments) from by_day","select * exclude(filings,amendments) from before_by_day","day change")
    same('select * from filed','select * from before_filed','SEC lineage change')
    events={}
    counts=Counter()
    forms=Counter()
    signatures=set()
    for cik,member,n,acc,day,form,items,stamp in q(f"""select cik,member,ordinal,accessionNumber,filingDate,form,items,acceptanceDateTime
           from source where left(filingDate,4)='{year}'"""):
        counts['sec']+=1
        key=cik,day
        values=events.setdefault(key,[set(),set(),set(),0])
        if (cik,acc) not in signatures:
            counts['ny_later']+=int(datetime.fromisoformat(stamp).astimezone(NY).date().isoformat()>day)
            signatures.add((cik,acc))
        values[0].add(acc)
        if form.endswith('/A'):
            values[1].add(acc)
        for token,code in translate(form,items,book):
            forms[(member,n,acc,cik,day,form,stamp,token,code)]+=1
            if code:
                values[2].add(code)
            else:
                values[3]+=1
    counts['unique']=len(signatures)
    del signatures
    for row in q('select member,ordinal,accessionNumber,cik,filingDate,form,acceptanceDateTime,part,code from filed'):
        forms[row]-=1
        counts['items']+=1
    check(not any(forms.values()),'per-filing event mapping')
    del forms
    got=defaultdict(set)
    for cik,day,code,support in q("select cik,date,code,support from observed"):
        counts['codes']+=1
        key=cik,day
        got[key].add(code)
        if day<first or day>last:
            expected='OUTSIDE_ARCHIVE'
        elif key not in events:
            expected='NO_FILING'
        elif code in events[key][2]:
            expected='SAME_CODE'
        elif events[key][3]:
            expected='UNMAPPED'
        else:
            expected='UNEXPLAINED'
        check(code in book and expected==support,'status replay')
    for cik,day,filings,amend,expected,observed,missing,flag in q("""select cik,filingDate,filings,amendments,expected,observed,
                 unmapped,comparison from by_day"""):
        key=cik,day
        a=events.pop(key,None)
        b=got.pop(key,None)
        check(a or b,'duplicate day')
        if a:
            check((len(a[0]),len(a[1]),sorted(a[2]),a[3])==(filings,amend,expected or [],missing),'expected disclosure')
        check(sorted(b or [])==(observed or []),'observed codes')
        actual=('VENDOR_ONLY' if not a else 'SEC_ONLY' if not b else 'NO_RULE' if not a[2] else
                'INCOMPLETE' if a[3] else 'CODES_AGREE' if a[2]==b else 'DIFFERENT')
        check(actual==flag,'two-way status')
        counts[flag]+=1
    check(not events and not got,'unrepresented day')
    counts['changed_days']=q("""select count(*) from by_day n join before_by_day o using(cik,filingDate)
                         where n.filings is distinct from o.filings""")[0][0]
    counts['changed_events']=q("""select count(distinct (n.ticker,n.date)) from observed n join before_observed o using(ticker,date,code)
                         where n.filings is distinct from o.filings""")[0][0]
    counts['outside_keys']=q("select count(distinct (ticker,date)) from observed where support='OUTSIDE_ARCHIVE'")[0][0]
    counts['different_rows']=q("select count(distinct (ticker,date)) from observed where support='UNEXPLAINED'")[0][0]
    counts['strict_item12']=q("""select count(*) from observed o join filed f on f.cik=o.cik and f.filingDate=o.date
        join source s using(member,ordinal) where f.form='8-K' and s.items='12' and f.part='12'
         and o.eventcodes='21' and o.filings=1 and o.cik_size=1 and o.link_state<>'E' and o.window_state='IN_RANGE'
         and o.date<'2004-08-23' and o.support='UNEXPLAINED'""")[0][0]
    counts['mixed']=q("select count(*) from by_day where legacy12 and legacy2")[0][0]
    return dict(counts)

def run(trial):
    guard(OUT,5<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    cfg,inputs=bound()
    rule=save_new(OUT/'规则.json',cfg)
    doc=read(PAIRS/'双向核对.json')
    totals=Counter()
    parts={}
    path=Path(read(SNAP)['events']['path'])
    with tempfile.TemporaryDirectory(dir=OUT) as tmp,connect() as db,zipfile.ZipFile(path) as z:
        db.execute("set timezone='UTC'")
        check(len(z.namelist())==1,'zip scope')
        with z.open(z.namelist()[0]) as f,(Path(tmp)/'source.csv').open('xb') as g:
            shutil.copyfileobj(f,g,1<<20)
        db.execute("""create temp table original as select * from read_csv(?,all_varchar=true,header=true,
           strict_mode=true,nullstr='__absent__')""",[str(Path(tmp)/'source.csv')])
        db.read_parquet(list(inputs['files']),hive_partitioning=False).create_view('source')
        db.read_parquet(next(p for p in inputs['identity'] if p.endswith('/master.parquet')),hive_partitioning=False).create_view('identity_master')
        first,last=db.sql("select min(filingDate),max(filingDate) from source").fetchall()[0]
        check(db.sql("select count(*),count(distinct (ticker,date)) from original").fetchall()[0]==(doc['totals']['checks']['events'],)*2,'raw count')
        for y,h in doc['parts'].items():
            if trial and y not in ('1980','2004','2015','2026'):
                continue
            ref=OUT/(y+'.json')
            if not ref.exists():
                guard(OUT,3<<30)
                save_new(ref,dict(rule=rule,part=h,checks=compare(db,y,cfg['book'],first,last)))
            item=read(ref)
            check(item['rule']==rule and item['part']==h,'checks bound')
            bind_year(db,y)
            parts[y]=sha(ref)
            totals.update(item['checks'])
            if trial or len(parts)%10==0:
                print(y,len(parts),totals['sec'],totals['strict_item12'],flush=True)
    if trial:
        return
    for k,v in [('sec','sec'),('items','items'),('codes','points'),('ny_later','receipt_after_filing_ny'),('unique','unique_keys')]:
        check(totals[k]==doc['totals']['checks'][v],v)
    check(all(totals[k]==v for k,v in doc['totals']['days'].items()) and cfg==bound()[0],'scope drift')
    print(save_new(OUT/'逐码复核.json',dict(rule=rule,parts=parts,totals=dict(totals),eligible=False)),totals)

if __name__=='__main__':
    with external_output_lock(M/'事件原始字段复核.lock'):
        check(sys.argv[1:] in ([],['--trial']),'mode')
        run('--trial' in sys.argv)
