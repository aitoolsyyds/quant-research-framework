"""Reconcile alternate 6-K evidence and identify what genuinely changed between the two SEC archives."""
from collections import Counter
from pathlib import Path
import sys
import tempfile
from center import M,V,read,check,sha,guard,external_output_lock
from event_bridge import OUT as BR
from event_reconcile import OUT as PAIRS
from event_sources import OUT as SRC
from event_revision import OUT as SUP,settings
from event_impact import OUT as IMPACT
from event_verify import OUT as VERIFY
from governance import PLAN,RULE,WORK
from evidence import save_new
from normalize import connect

SCRIPT=Path(__file__)
OUT=WORK/'公司事件补证与版本差异'/sha(SCRIPT)[:16]
FIELDS='cik,accessionNumber,form,items,filingDate,reportDate,acceptanceDateTime,primaryDocument,fileNumber'
KEY='cik,accessionNumber'
def open_sources(db,new):
    files={}
    refs={}
    folders=[('base_events',SRC,'事件源.json','events.parquet'),('add6',SUP/'原包','汇总.json','selected.parquet')]
    if new:
        folders.append(('fresh',SUP/'新包','汇总.json','selected.parquet'))
    for name,folder,filename,part in folders:
        index=folder/filename
        refs[str(index)]=sha(index)
        manifest=read(index)
        check(sha(folder/'范围.json')==manifest['rule'],'source rules')
        if name!='base_events':
            check(read(folder/'范围.json')==settings(name=='fresh')[1],'underlying bundle')
        files[name]=[]
        for k,h in manifest['parts'].items():
            j=folder/k/'回读.json'
            p=j.parent/part
            check(h==sha(j) and read(j)['rule']==manifest['rule'] and
                sha(p)==read(j)['source' if name=='base_events' else 'file'],'input member')
            files[name].append(str(p))
        db.read_parquet(files[name],hive_partitioning=False).create_view(name)
        check(db.sql(f"select count(*) from {name}").fetchall()[0][0]==manifest['counts']['selected'],'rows')
    check(not db.sql("select 1 from add6 where form not in ('6-K','6-K/A') limit 1").fetchall()
          and not db.sql("select 1 from base_events where form in ('6-K','6-K/A') limit 1").fetchall(),'non-overlap')
    db.execute("create temp view prior as select * from base_events union all select * from add6")
    for folder,table,manifest,key in [(IMPACT/'全年份','impact','事件影响.parquet','file'),
        (BR/'索引','quarter_index','quarter.parquet','files'),(BR/'索引','gap','gap.parquet','files')]:
        p=folder/'回读.json'
        digest=read(p)[key]
        check(sha(folder/manifest)==(digest[manifest] if key=='files' else digest),'reference')
        refs[str(p)]=sha(p)
        db.read_parquet(str(folder/manifest),hive_partitioning=False).create_view(table)
    for f in (VERIFY/'公司事件核验.json',IMPACT/'更正影响.json',BR/'季度核对.json'):
        refs[str(f)]=sha(f)
    check(read(VERIFY/'公司事件核验.json')['impact']==sha(IMPACT/'更正影响.json') and
        read(IMPACT/'更正影响.json')['detail']==sha(IMPACT/'全年份/回读.json') and
        read(BR/'季度核对.json')['source']==sha(BR/'索引/回读.json'),'reference chain')
    return refs

def dedup(db,name):
    db.execute(f"""create temp table {name}_unique as select {FIELDS},count(*) source_slots
                       from {name} group by all""")
    check(not db.sql(f"""select 1 from {name}_unique group by {KEY} having count(*)>1 limit 1""").fetchall(),
          'same accession with changed contents inside one version')
    db.execute(f"""create temp table {name}_day as select cik,filingDate as date,count(*) filings,
        countif(form in ('6-K','6-K/A')) foreign_count,countif(form in ('8-K','8-K/A')) current_count,
        min(try_cast(acceptanceDateTime as timestamptz)) first_stamp,max(try_cast(acceptanceDateTime as timestamptz)) last_stamp
        from {name}_unique group by 1,2""")

def base(db):
    db.execute("""create temp table history as
        select i.ticker,i.date,i.cik,i.security_id,i.eventcodes,i.no_filing,i.archive_gap,i.discrepancy,
          i.link_state,i.window_state,d.filings,d.foreign_count,d.current_count,d.first_stamp,d.last_stamp,
          case when i.archive_gap then 'LATER_WINDOW'
            when i.no_filing and d.foreign_count>0 then 'ADDITIONAL_6K'
            when i.no_filing then 'NO_PRIOR_LINK'
            when d.foreign_count>0 then 'ALREADY_LINKED_AND_6K'
            else 'PRIOR_LINK' end basis, false eligible,cast(null as timestamptz) vendor_first_seen
          from impact i left join prior_day d using(cik,date)""")
    check(not db.sql("""select 1 from history where (no_filing and coalesce(filings,0)<>coalesce(foreign_count,0))
            or (not no_filing and not archive_gap and coalesce(filings,0)<=coalesce(foreign_count,0)) limit 1""").fetchall(),
        'expanded scope overwrote or lost old match')
    counts=dict(db.sql("select basis,count(*) from history group by 1").fetchall())
    counts['foreign_only_code81']=db.sql("""select count(*) from history where basis='ADDITIONAL_6K' and eventcodes='81'""").fetchall()[0][0]
    check(counts.get('ADDITIONAL_6K',0)+counts.get('NO_PRIOR_LINK',0)==
             db.sql('select count(*) from impact where no_filing').fetchall()[0][0],'historical gap')
    return counts

def revision(db):
    db.execute("""create temp table changes as select cik,accessionNumber,
        case when b.cik is null then 'REMOVED' when a.cik is null and b.filingDate>'2026-11-27' then 'LATER'
             when a.cik is null then 'BACKFILL' else 'ALTERED' end category,
        a.form previous_form,b.form new_form,a.items previous_items,b.items new_items,
        a.filingDate old_filed,b.filingDate new_filed,a.acceptanceDateTime previous_accepted,b.acceptanceDateTime new_accepted,
        a.reportDate old_report,b.reportDate new_report,a.primaryDocument old_document,b.primaryDocument new_document,
        a.fileNumber old_number,b.fileNumber new_number
        from prior_unique a full join fresh_unique b using(cik,accessionNumber)
        where (a.cik,a.form,a.items,a.filingDate,a.reportDate,a.acceptanceDateTime,a.primaryDocument,a.fileNumber)
          is distinct from (b.cik,b.form,b.items,b.filingDate,b.reportDate,b.acceptanceDateTime,b.primaryDocument,b.fileNumber)""")
    db.execute("""create temp table refreshed as select h.ticker,h.date,h.cik,h.eventcodes,h.basis,h.link_state,
        h.filings previous_count,f.filings latest_count,f.foreign_count,f.current_count,f.first_stamp,f.last_stamp,
        case when f.filings is null then 'NO_CURRENT_LINK' when f.foreign_count=f.filings then '6K_ONLY'
        when f.current_count>0 then 'HAS_8K' else 'OTHER_FORM' end support,
        false eligible,cast(null as timestamptz) vendor_first_seen
        from history h left join fresh_day f using(cik,date)""")
    db.execute("""create temp table quarter_check as
       with q as (select cik,accession accessionNumber,form,filed filingDate,count(*) line_count
          from quarter_index where tracked or form in ('6-K','6-K/A') group by all),
       s as (select cik,accessionNumber,form,filingDate,source_slots from fresh_unique where filingDate between '2026-10-01' and '2026-12-11')
       select *,case when line_count is null then 'SUBMISSIONS_ONLY' when source_slots is null then 'MASTER_ONLY'
           else 'BOTH_SEC_RECORDS' end disposition from q full join s using(cik,accessionNumber,form,filingDate)""")
    db.execute("""create temp table missing_period as
       with hits as (select cik,filingDate as date,count(*) n,countif(disposition='BOTH_SEC_RECORDS') links
           from quarter_check group by 1,2)
       select r.*,g.related previously_tracked,h.n,h.links
           from refreshed r join gap g using(ticker,date,cik) left join hits h using(cik,date)
           where r.basis='LATER_WINDOW'""")
    n=lambda table:db.sql(f'select count(*) from {table}').fetchall()[0][0]
    group=lambda t,c:dict(db.sql(f'select {c},count(*) from {t} group by 1').fetchall())
    delta=group('changes','category')
    check(n('fresh_unique')==n('prior_unique')+delta.get('LATER',0)+delta.get('BACKFILL',0)-delta.get('REMOVED',0),'revision conservation')
    check(n('missing_period')==n('gap') and n('refreshed')==n('history')==n('impact'),'annual conservation')
    check(not db.sql("""select 1 from missing_period where links>0 and latest_count is null limit 1""").fetchall(),'unlinked')
    return dict(changes=delta,old_keys=n('prior_unique'),new_keys=n('fresh_unique'),master=group('quarter_check','disposition'),
         gap=group('missing_period','support'),support=group('refreshed','support'),matching_sec_indexes=n('(select * from missing_period where links>0)'),
         foreign_found=n("""(select * from missing_period where previously_tracked=0 and foreign_count>0 and eventcodes='81')"""))

def run(new):
    guard(OUT,8<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    dest=OUT/('两版差异' if new else '旧包补核')
    with connect() as db:
        db.execute("set timezone='UTC'")
        deps=open_sources(db,new)
        policy=dict(read(PAIRS/'范围.json')['policy'])
        policy.update({'目标':'按同一主体范围独立核实补查 6-K 的实际增量、最新归档的新增和更改，以及旧包尾部缺证。',
            '核验依据':'SEC 两版归档、季度主索引及申报位置，索引同源，不能算两家独立来源。',
            '判断规则':'原有比对结果保持不变。按主体、申报号和完整内容去重，按日与事件交叉。6-K 只作线索，未核实正文不映射事件代码。',
            '独立验收':'旧版无同日申报的键重新对账。新旧差异、原始行和实际日期数量守恒。季度目录另按申报号比对。'})
        rule=save_new(OUT/('新范围.json' if new else '旧范围.json'),dict(version=RULE,plan=sha(PLAN),snapshot=V,program=sha(SCRIPT),
                sources=deps,policy=policy))
        dedup(db,'prior')
        totals=base(db)
        tables=['history']
        if new:
            dedup(db,'fresh')
            totals.update(revision(db))
            tables=['changes','refreshed','quarter_check','missing_period']
        if not dest.exists():
            with tempfile.TemporaryDirectory(dir=OUT) as tmp:
                files={}
                for t in tables:
                    p=Path(tmp)/(t+'.parquet')
                    db.execute(f'copy {t} to ? (format parquet,compression zstd)',[str(p)])
                    files[p.name]=sha(p)
                save_new(Path(tmp)/'回读.json',dict(rule=rule,files=files,counts=totals,eligible=False))
                Path(tmp).rename(dest)
        p=dest/'回读.json'
        result=read(p)
        check(result['rule']==rule and totals==result['counts'] and set(result['files'])=={t+'.parquet' for t in tables},'result')
        for f,h in result['files'].items():
            check(h==sha(dest/f),'version detail')
            db.read_parquet(str(dest/f)).create_view('actual',replace=True)
            t=Path(f).stem
            for a,b in [(t,'actual'),('actual',t)]:
                check(not db.sql(f'select * from {a} except all select * from {b} limit 1').fetchall(),'readback')
        print(sha(p),totals)
if __name__=='__main__':
    with external_output_lock(M/'事件版本核验.lock'):
        check(sys.argv[1:] in (['old'],['new']),'mode')
        run(sys.argv[1]=='new')
