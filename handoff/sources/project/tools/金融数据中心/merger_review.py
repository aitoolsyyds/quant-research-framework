"""Screen archived quarterly input windows across SPAC mergers, without rescoring."""
from merger_sources import gp,lib,fetch,archive,submissions
from center import O,M,guard,sha,read,write,now,check,external_output_lock
from quality import Q
from vintages import connect
from pathlib import Path
import zipfile

def original_docs():
    index=read(Q/'Q14_merger_docs.json')
    sources={}
    with zipfile.ZipFile(archive) as z:
        for cik,acc,extra,terms in [
            ('0001895249','0001410578-24-001462',None,['80,137,927','Monterey']),
            ('0001895249','0001104659-24-089770',None,['99.1','Legacy ConnectM']),
            ('0001895249','0001104659-24-089770','tm2421628d1_ex99-1.htm',['15,180,669','11,224,316','6,809,589']),
            ('0001895249','0001410578-24-002096',None,['accounting acquirer','ConnectM']),
            ('0001847345','0001493152-24-032815',None,['6,867,584','PowerUp']),
            ('0001847345','0001493152-24-035342',None,['6,867,584','5,058,869','Aspire']),
            ('0001847345','0001641172-25-010316',None,['accounting acquirer','Aspire','1,965,514'])]:
            filing=submissions(z,cik)[acc]
            rel=str(int(cik))+'/'+acc.replace('-','')+'/'+(extra or filing['primaryDocument'])
            rec,s=fetch(rel)
            if acc in index['reports']:
                check(index['reports'][acc]['raw']['sha256']==rec['sha256'],acc)
            for term in terms:check(term.lower() in s.lower(),(rel,term))
            sources[rel]=dict(raw=rec,filing=filing,anchors=terms)
    return sources

def run():
    guard(Q)
    prior=read(Q/'Q21_gp_lineage.json')
    ref=read(O/'05_检索与数据接口/候选目录.json')
    check(sha(Path(ref['path']))==ref['sha256']==prior['catalog'],'catalog')
    fact=lib/'公共输入/财报/毛利资产-v1/财报版本.parquet'
    check(sha(fact)==prior['facts'] and sha(gp/'输入.json')==prior['binding'],'facts')
    paths=[]
    for m,h in prior['monthly'].items():
        p=gp/(m+'.parquet')
        check(sha(p)==h,m)
        paths.append(str(p))
    check(len(paths)==132,'months')
    with external_output_lock(M/'申报.lock'):docs=original_docs()
    with connect() as db:
        q=db.execute
        q(f"""attach '{ref['path']}' as src (read_only)""")
        q("""create temp table events as select distinct a.ticker,cast(a.date as date) merger,
          'SHARADAR:'||t.permaticker security_id from src.candidate.actions a
          left join src.candidate.tickers t on t.ticker=a.ticker and t."table"='fundamentals'
          where a.action='spacmerger' and cast(a.date as date)<=date '2025-12-31'""")
        counts=q('select count(*),count(security_id),count(distinct (ticker,merger)) from events').fetchone()
        q("""create temp table windows_old as select security_id,observation_date,route,reason,exact,
           modeled_ratio is not null has_value,quarter_ordinals from read_parquet(?,hive_partitioning=false)""",[paths])
        check(q('select count(*),count(distinct (security_id,observation_date)) from windows_old').fetchone()==(prior['rows'],)*2,'coverage')
        q("""create temp table links as with x as (
          select *,unnest(quarter_ordinals) ord from windows_old)
          select x.* exclude(quarter_ordinals),f.ticker old_symbol,cast(f.reportperiod as date) period_end,
          f.date filing_date,f.assets,f.gp from x left join read_parquet(?) f
          on f.security_id=x.security_id and f.ordinal=x.ord and f.dimension='ARQ'""",[str(fact)])
        n=q('select sum(len(quarter_ordinals)) from windows_old').fetchone()[0]
        linked=q('select count(*),count(period_end),count(distinct(security_id,observation_date,ord)) from links').fetchone()
        print(counts,n,linked,flush=True)
        check(linked==(n,n,n),'ordinal join')
        q("""create temp table flagged as select l.*,e.ticker,e.merger from links l join events e using(security_id)
         window w as (partition by l.security_id,l.observation_date,e.ticker,e.merger)
         qualify min(period_end) over w < e.merger and max(period_end) over w >= e.merger""")
        q("""create temp table review as select *,
          case when route='ARQ' and has_value and
            ((ticker='CNTM' and observation_date::date in (date '2025-02-28',date '2025-03-31',date '2025-04-30'))
            or (ticker='ASBP' and observation_date::date in (date '2025-08-29',date '2025-09-30')))
          then 'QUARANTINE_MIXED_INPUTS'
          when route='ARQ' and has_value then 'CHECK_PREDECESSOR'
          else 'UNUSED_OR_MISSING' end review_status from flagged""")
        check(q("""select count(*),count(distinct (security_id,observation_date)),
           count(*) filter(where (ticker='CNTM' and ord=3059978 and assets='80137927')
            or (ticker='ASBP' and ord=491274 and assets='6867584'))
           from review where review_status='QUARANTINE_MIXED_INPUTS'""").fetchone()==(20,5,5),'mixed inputs')
        stats=q("""select route,has_value,count(distinct security_id),count(distinct(security_id,observation_date)),count(*)
          from flagged group by 1,2 order by all""").fetchall()
        sample=q("""select ticker,cast(observation_date as varchar),list(ord order by period_end),list(assets order by period_end)
          from flagged where ticker in ('ASBP','CNTM') and route='ARQ' and has_value group by 1,2 order by all""").fetchall()
        print(stats,sample[:7])
        for symbol,ords,expected in [('ASBP',[491274,1428457,604809,1820945],2),('CNTM',[3040182,2583832,3059978,50237],3)]:
            check(sum(r[0]==symbol and r[2]==ords for r in sample)==expected,symbol)
        p=Q/'merger_windows.parquet'
        tmp=p.with_suffix('.part')
        guard(tmp)
        q(f"copy (select * from review order by all) to '{tmp}' (format parquet)")
        for a,b in [('review',f"read_parquet('{tmp}')"),(f"read_parquet('{tmp}')",'review')]:
            check(not q(f'select * from {a} except all select * from {b} limit 1').fetchone(),'roundtrip')
        tmp.replace(p)
    write(Q/'Q21_merger_review.json',dict(at=now(),status='PARTIAL',catalog=prior['catalog'],inputs=sha(Q/'Q21_gp_lineage.json'),
        file=str(p),sha256=sha(p),rows=prior['rows'],references=n,event_counts=counts,docs=docs,
        groups=stats,columns=['route','has_value','securities','security_months','references'],examples=sample,
        scope='Current ticker mapping screen only. Missing identifiers, other mergers and annual branches unresolved. A crossing alone does not imply error.',
        findings={'CNTM':'2024Q2 Monterey assets 80137927 vs Legacy ConnectM 15180669. Quarantine mixed series. H1 figures are not Q2.',
        'ASBP':'2024Q2 PowerUp assets 6867584 vs Aspire 5058869 as filed in S4. Preserve later restatements separately. Do not auto-substitute.'}))
if __name__=='__main__':
    guard()
    with external_output_lock(M/'金额复核.lock'):run()
