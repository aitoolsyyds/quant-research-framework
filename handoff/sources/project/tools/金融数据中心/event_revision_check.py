"""Check revision impacts using an independent multiset and restore traceability for the 3,076 later keys."""
from collections import Counter,defaultdict
from datetime import datetime
from pathlib import Path
import tempfile
from center import M,V,guard,check,sha,read,external_output_lock
from event_bridge import OUT as QUARTER
from event_coverage import OUT as COMPARE,SCRIPT as METHOD,open_sources,FIELDS
from event_replay import OUT as AUDIT,translate
from event_revision import OUT as VERSIONS
from event_verify import OUT as FIRST
from governance import PLAN,RULE,WORK
from evidence import save_new
from normalize import connect

SCRIPT=Path(__file__)
OUT=WORK/'公司事件扩展复读'/sha(SCRIPT)[:16]
def attach(db):
    sources=open_sources(db,True)
    refs={}
    for name,rule in [('旧包补核','旧范围.json'),('两版差异','新范围.json')]:
        p=COMPARE/name/'回读.json'
        info=read(p)
        cfg=read(COMPARE/rule)
        check(sha(COMPARE/rule)==info['rule'] and cfg['program']==sha(METHOD)
            and cfg['plan']==sha(PLAN) and all(sources[k]==v for k,v in cfg['sources'].items()),'source version')
        refs[str(p)]=sha(p)
        for f,h in info['files'].items():
            file=p.parent/f
            check(sha(file)==h,'coverage file')
            db.read_parquet(str(file)).create_view(file.stem)
    return refs

def verify(db):
    def q(sql):
        return db.sql(sql).fetchall()
    def equal(lhs,rhs,label):
        for a,b in [(lhs,rhs),(rhs,lhs)]:
            check(not q(f'({a}) except all ({b}) limit 1'),label)
    equal("""select ticker,date,cik,eventcodes from history where basis='ADDITIONAL_6K'""",
          """select i.ticker,i.date,i.cik,i.eventcodes from impact i semi join add6 s on i.cik=s.cik and i.date=s.filingDate
               where i.no_filing""",'incremental linkage')
    equal("select ticker,date,cik,eventcodes from history","select ticker,date,cik,eventcodes from refreshed",'preserved events')
    equal("""select cik,filingDate,count(distinct accessionNumber) from fresh group by 1,2
             having (cik,filingDate) in (select cik,date from refreshed where latest_count is not null)""",
          "select distinct cik,date,latest_count from refreshed where latest_count is not null",'subject coverage')
    check(not q("""select 1 from refreshed r semi join fresh s on r.cik=s.cik and r.date=s.filingDate
                where r.latest_count is null limit 1"""),'unmatched dates')
    for v,other,qualifier in [('prior','fresh',"category in ('REMOVED','ALTERED')"),
                              ('fresh','prior',"category!='REMOVED'")]:
        equal(f"""select cik,accessionNumber from (select {FIELDS} from {v} except select {FIELDS} from {other})""",
            'select cik,accessionNumber from changes where '+qualifier,'version delta')
    equal("select distinct cik,accessionNumber,filingDate,form from quarter_check where line_count is not null",
          """select distinct cik,accession,filed,form from quarter_index where tracked or form in ('6-K','6-K/A')""",'quarter comparison')
    equal("select distinct cik,accessionNumber,filingDate,form from quarter_check where source_slots is not null",
          """select distinct cik,accessionNumber,filingDate,form from fresh where filingDate between '2026-10-01' and '2026-12-11'""",
          'submissions quarter')
    key=q("""select count(*),count(distinct (ticker,date)),countif(eligible or vendor_first_seen is not null),
             countif(basis='ADDITIONAL_6K'),countif(basis='NO_PRIOR_LINK') from history""")[0]
    check(key[0]==key[1] and key[2]==0 and not q("select 1 from refreshed where eligible or vendor_first_seen is not null limit 1"),'quality limits')
    return dict(rows=key[0],extra=key[3],no_old_link=key[4],revision_rows=q("select count(*) from changes")[0][0])

def review_gap(db):
    book=read(AUDIT/'规则.json')['book']
    hits=defaultdict(dict)
    for cik,day,acc,kind,items,ts in db.sql("""select distinct cik,filingDate,accessionNumber,form,items,acceptanceDateTime
         from fresh where filingDate>'2026-11-27'""").fetchall():
        check(datetime.fromisoformat(ts).tzinfo is not None,'missing zone')
        hits[(cik,day)][acc]=(kind,items)
    lines=[]
    counts=Counter()
    for ticker,cik,day,codes,n,links in db.sql("""select ticker,cik,date,eventcodes,latest_count,links
            from missing_period order by date,ticker""").fetchall():
        forms=hits[(cik,day)]
        check(len(forms)==(n or 0),'issuer and day')
        match=set()
        foreign=False
        unmapped=False
        for kind,items in forms.values():
            foreign|=kind in ('6-K','6-K/A')
            for _,code in translate(kind,items,book):
                if code:
                    match.add(code)
                else:
                    unmapped=True
        observed=set(codes.split('|'))
        label=('NO_FORM' if not forms else 'SAME_SET' if match==observed and not unmapped else
            'FOREIGN_CLUE' if foreign and not match and observed=={'81'} else 'FORM_ONLY' if not match else
            'CODE_REVIEW')
        counts[label]+=1
        lines.append((ticker,cik,day,codes,','.join(sorted(forms)),'|'.join(sorted(match)),links or 0,label,False))
    check(len(lines)==len({(r[0],r[2]) for r in lines})==read(FIRST/'公司事件核验.json')['coverage']['outside_keys'],'end dates')
    db.execute("""create temp table classified(ticker varchar,cik varchar,date varchar,eventcodes varchar,
       candidate_filings varchar,candidate_codes varchar,links bigint,classification varchar,eligible boolean)""")
    db.executemany('insert into classified values (?,?,?,?,?,?,?,?,?)',lines)
    return dict(counts)

def run():
    guard(OUT,6<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db:
        db.execute("set timezone='UTC'")
        refs=attach(db)
        rule=save_new(OUT/'范围.json',dict(snapshot=V,version=RULE,plan=sha(PLAN),program=sha(SCRIPT),bindings=refs,
             mapping=sha(AUDIT/'规则.json'),candidate_rule=sha(SCRIPT.with_name('event_replay.py')),
             policy=read(COMPARE/'新范围.json')['policy'],limits='同一机构两个索引仅核内部一致性，不将 6-K 直接映射为任何事件类别。'))
        total=verify(db)
        end=review_gap(db)
        p=OUT/'后续日期'
        if not p.exists():
            with tempfile.TemporaryDirectory(dir=OUT) as temp:
                f=Path(temp)/'逐键.parquet'
                db.execute('copy classified to ? (format parquet,compression zstd)',[str(f)])
                save_new(f.parent/'回读.json',dict(rule=rule,file=sha(f)))
                f.parent.rename(p)
        file=p/'逐键.parquet'
        check(read(p/'回读.json')==dict(rule=rule,file=sha(file)),'bridge file')
        check(db.read_parquet(str(file)).order('ticker,date').fetchall()==db.sql('select * from classified order by ticker,date').fetchall(),'row replay')
        print(save_new(OUT/'补证回查.json',dict(rule=rule,summary=total,end=end,table=sha(p/'回读.json'),eligible=False)),total,end)
if __name__=='__main__':
    with external_output_lock(M/'SEC事件版本独立核对.lock'):
        run()
