"""Measure potential input exposure using frozen research keys. No factor calculations."""
from quality import Q
from center import ROOT,M,V,O,sha,guard,check,read,write,now
from normalize import connect
from catalog import check_eligibility
from pathlib import Path
from collections import defaultdict
import csv
LIB=ROOT/'因子历史库'
TASKS=LIB/'规划与交接/2015-2025/MVP首批任务表.csv'
MONTH=LIB/'公共输入/月末资格/v1'
PURPOSES={'price188':'ROC10','price77':'NATR14','month56':'MOM12_1','fiscal':'GP_AT'}
def collect():
    plan=sha(TASKS)
    check(plan=='903330c8a8f26521d59bdd71855c871f31067731bf4ec4a1436eda8da434f0ab','task drift')
    manifest=read(MONTH/'月末范围.json')
    inputs=read(MONTH/'输入.json')
    check(inputs['plan']==plan and inputs['strict_known_at_proven'] is False,'monthly')
    groups=defaultdict(list)
    audits={}
    with TASKS.open(encoding='utf-8-sig') as f:
        for r in csv.DictReader(f):
            lane=r['lane']
            key=r['batch_id']
            if lane in ('month56','fiscal'):
                item=manifest[key]
                path=Path(item['path'])
                n,u=item['rows'],item['unknown']
            else:
                item=read(Path(r['batch_root'])/'资格预检/候选键预检.json')
                check(item['batch_id']==key and item['task_sha256']==plan and item['strict_known_at_proven'] is False,key)
                audit=Path(item['audit'])
                if audit not in audits:audits[audit]=sha(audit)
                check(audits[audit]==item['audit_sha256'],key+' daily')
                path=Path(item['file'])
                n,u=item['keys'],item['unknown_positions']
            check(item['status']=='MODELED_SCOPE_ONLY' and sha(path)==item['sha256'],key)
            groups[lane].append(dict(month=r['month'],batch=key,path=str(path),sha256=item['sha256'],rows=n,unknown=u))
    check(set(groups)==set(PURPOSES) and all(len(g)==len({x['month'] for x in g})==132 for g in groups.values()),'scope')
    return groups,inputs
def verify():
    guard(Q)
    ref=read(O/'05_检索与数据接口/候选目录.json')
    basis=read(Q/'Q08_price_basis.json')
    alerts=Q/'stocks_basis_alerts.parquet'
    check(sha(Path(ref['path']))==ref['sha256']==basis['catalog'] and sha(alerts)==basis['results']['stocks']['files'][str(alerts)],'snapshot')
    groups,inputs=collect()
    cal=Path('因子研究与量化选股/研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz')
    check(sha(cal)==inputs['calendar'],'calendar')
    report=dict(at=now(),catalog=ref['sha256'],status='PARTIAL',keys=groups,purposes={},source=sha(Q/'Q08_price_basis.json'))
    with connect() as d:
        q=d.execute
        q(f"""attach '{ref['path']}' as src (read_only)""")
        q("""create temp table days as select session_date as day,row_number() over(order by session_date) seq,
          max(session_date) over(partition by left(session_date,7)) month_end from read_csv(?,all_varchar=true)""",[str(cal)])
        q("""create temp table exceptions as select a.ticker,a.date,a.state,'SHARADAR:'||t.permaticker security_id,
          e.seq,e.month_end from read_parquet(?) a left join src.candidate.tickers t on t.ticker=a.ticker and t."table"='stocks'
          left join days e on e.day=a.date where a.date between '2014-01-01' and '2025-12-31'""",[str(alerts)])
        check(q("select count(*)=count(distinct(ticker,date)) and count(security_id)=count(*) from exceptions").fetchone()[0],'map')
        report['off_calendar']=q('select count(*) from exceptions where seq is null').fetchone()[0]
        for lane,purpose in PURPOSES.items():
            g=groups[lane]
            q("""create or replace temp table roster as select security_id,observation_date as day,days.seq,days.month_end
             from read_parquet(?,hive_partitioning=false) left join days on observation_date=days.day""",[[x['path'] for x in g]])
            n,nd,distinct_n,nonmonth=q('select count(*),count(seq),count(distinct(security_id,day)),countif(day<>month_end) from roster').fetchone()
            check(n==nd==distinct_n==sum(x['rows'] for x in g) and (lane.startswith('price') or not nonmonth),lane)
            unknown=sum(x['unknown'] for x in g)
            result=dict(keys=n,unknown_positions=unknown,release=check_eligibility(purpose),strict_available_time=False,
                gaps=['Historical pool and availability unverified','Input field quality not released'])
            if lane=='fiscal':
                result.update(inputs=['gross profit','total assets','report version','available time'],price_exposure=None)
            else:
                if lane=='price188':
                    clause='e.seq in (r.seq,r.seq-10)'
                    rule='Close on observation and 10 sessions prior'
                elif lane=='price77':
                    clause="""e.date<=r.day and e.date>=if(r.day<'2018-01-01','2014-01-02','2018-01-02')"""
                    rule='Potential close dependency in recursive high/low/close history from each seed. Upper bound only.'
                else:
                    clause="""e.date=e.month_end and datediff('month',e.date::date,r.day::date) between 1 and 12"""
                    rule='12 earlier month ends. Split-close alert is a proxy only, momentum reads total-return adjusted close.'
                q(f"""create or replace temp table impact as select r.security_id,r.day,min(e.date) first_alert,max(e.date) last_alert,count(*) alerts
                    from roster r join exceptions e on r.security_id=e.security_id and {clause} group by all""")
                p=Q/('exposure_'+lane+'.parquet')
                tmp=p.with_suffix('.part')
                guard(p)
                q(f"copy (select * from impact order by security_id,day) to '{tmp}' (format parquet,compression zstd)")
                hits,symbols=q(f"select count(*),count(distinct security_id) from read_parquet('{tmp}')").fetchone()
                check(hits<=n and hits==q('select count(*) from impact').fetchone()[0],'impact')
                tmp.replace(p)
                result.update(price_exposure=hits,ids=symbols,scope=rule,file=str(p),sha256=sha(p))
            report['purposes'][purpose]=result
            print(purpose,n,unknown,result.get('price_exposure'),result.get('ids'),flush=True)
    report['purposes']['RETURN_LABELS']=dict(release=check_eligibility('RETURN_LABELS'),gaps=['Observation horizons, terminal payments and delisting proceeds not verified'])
    report['limits']='Frozen historical candidate keys only. Unmatched and unknown eligibility not treated as exclusions. No confirmed errors or authorization inferred from overlap.'
    dest=Q/'Q21_usage.json'
    write(dest,report)
    check(read(dest)==report,'usage readback')
