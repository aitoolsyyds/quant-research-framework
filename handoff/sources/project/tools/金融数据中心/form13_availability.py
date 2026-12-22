"""Audit report dates and SEC receipts. An SEC timestamp never substitutes for vendor availability."""
from collections import Counter
import csv
from datetime import datetime,timezone
import sys
from pathlib import Path
import tempfile
from zoneinfo import ZoneInfo

from center import M,V,read,sha,check,guard,external_output_lock
from evidence import acquisition,commit,save_new
from form13_match import verify_master
from form13_times import OUT as EDGAR,FORMS,FIELDS,HEAD,verify_package
from form13_supplement import ROOT as SUPPLEMENT,missing
from form13_original import OUT as EXAMPLES,RAW,parse
from form13_discrepancies import OUT as DELTAS
from governance import WORK,PLAN,RULE,QUEUE
from normalize import connect
from quote_check import checked_manifest

SCRIPT=Path(__file__)
OUT=WORK/'机构持仓时点'/sha(SCRIPT)[:16]
TABLES=['holdings','holdings_investor','holdings_ticker']
POLICY={
'目标':'核对管理人申报时间、修订及按报告日对照的持仓范围，不把季度末当作可使用时刻。',
'范围':'所有供应商持仓、双向汇总及对应管理人的可取得 13F 申报。旧包和后补的 CIK 分开记录。',
'业务边界':'13F-HR 与 13F-NT、修订和原申报分开。多份原件和事后重述须另查，不能当作同一份或零持仓。',
'输入':'SEC 全历史索引、七家管理人补查、申报原件、D002 对照、D010 至 D012 全部标准分区。',
'输出':'每个管理人和报告日的申报号与首次接收时间线索，证券汇总与管理人汇总的依赖覆盖，异期例外。',
'判断规则':'CIK 与报告日相同才候选关联。合报、无主申报、申报日异常和修订不直接选取。原件验时到秒。',
'核验依据':'申报原件接收原始时刻与 SEC 索引 UTC 对照，供应商日期字段按原义保存。旧包覆盖以实际记录为限。',
'容差':'原件比较零秒偏差，分区计数、管理人与证券键零差。修订及缺失不按固定天数估算。',
'异常分类':'无原件日期、报告日错位、重复申报、仅通知、仅修订、晚报及跨管理人复用申报号分别保留。',
'修复方法':'补取正确版本、其他管理人条目和原件，核实申报时间、公开时间与供应商首次到达的证据。',
'修复边界':'严禁按季末加天数、最新修订日或下载时间代填历史可用时间。最终占比依赖当季全体管理人。',
'关联影响':'Q03、Q14、Q16、Q19、Q20、Q21、Q22 及所有使用机构数据的研究。',
'独立验收':'逐原件验证原始报送时点，多重集与实际落盘的逐管理人键复读，明细与两个汇总的覆盖对账。',
'失败恢复':'全部输入摘要先核实，输出按版本和程序隔离。缺片或冲突不回退，不自动改变历史状态。',
'完成条件':'覆盖全部当前行、区分申报可查和供应商可用，未提供供应商首次可见时刻时只登记部分。',
'持续维护':'旧包时间窗口未包含的新申报、其他管理人的迟到版本及修订变更独立追查，依赖受影响分区重核。'}

def filings(db):
    people=verify_master(db)
    catalog=EDGAR/'全量管理人索引.json'
    head=read(catalog)
    cfg=read(EDGAR/'范围.json')
    check(head['policy']==sha(EDGAR/'范围.json') and cfg['master']==people and
          cfg['source']==verify_package() and cfg['plan']==sha(PLAN),'SEC archive binding')
    files=[]
    for part,h in head['parts'].items():
        ref=EDGAR/part/'分片.json'
        path=EDGAR/part/'申报.parquet'
        check(sha(ref)==h and read(ref)['digest']==sha(path),'EDGAR shard')
        files.append(str(path))
    db.read_parquet(files,hive_partitioning=False).create_view('base')
    check(db.execute('select count(*) from base').fetchone()==(head['filings'],),'EDGAR rows')
    db.execute('create temp table extra as select * from base where false')
    meta={}
    for cik in missing():
        path=SUPPLEMENT/('CIK'+cik+'.json')
        ref=path.with_suffix('.json.meta')
        info=read(ref)
        data=read(path)
        check(sha(path)==info['sha256'] and info['url']=='https://data.sec.gov/submissions/'+path.name
          and int(data['cik'])==int(cik) and not data['filings']['files'],'SEC supplement')
        (person,),=db.execute('select investorid from managers where cik=?',[cik]).fetchall()
        source=data['filings']['recent']
        extra=[[person,cik,path.name,str(i),*[source[c][i] for c in FIELDS]]
               for i,t in enumerate(source['form']) if t in FORMS]
        if extra:
            db.executemany('insert into extra values ('+','.join('?' for _ in HEAD)+')',extra)
        meta[cik]=dict(reference=sha(ref),digest=sha(path),rows=len(extra))
    db.execute("""create temp table sec as with raw as (
       select *,'ARCHIVE' origin from base union all select *,'SUPPLEMENT' origin from extra)
       select *,try_cast(acceptanceDateTime as timestamptz) accepted_utc,
          try_cast(reportDate as date) as day_report,try_cast(filingDate as date) as day_filed,
          count(*) over(partition by accessionNumber) as identities from raw""")
    total,indexed,ids,clash,shared=db.execute("""select count(*),count(distinct (accessionNumber,cik)),count(distinct cik),
         countif(day_filed<day_report or day_report is null or day_filed is null or accepted_utc is null),
         count(distinct accessionNumber) filter(identities>1) from sec""").fetchone()
    check(total==indexed==head['filings']+sum(x['rows'] for x in meta.values()),'duplicate accession within manager')
    check(not db.execute('select * from sec anti join managers using(cik,investorid) limit 1').fetchall(),'manager binding')
    return dict(archive=sha(catalog),master=people,extra=meta,total=total,filers=ids,all_managers=head['people'],
                invalid_dates=clash,multiple_ciks=shared,archive_as_of=cfg['source']['acquired'])

def originals(db):
    refs=[EXAMPLES/'原始申报核对.json',DELTAS/'差异原件.json']
    cases=read(refs[0])['results']
    for key,item in read(refs[1])['inputs']['results'].items():
        check(key not in cases,'overlap')
        cases[key]=item['filing']
    examples={}
    for acc,item in cases.items():
        path=RAW/item['path']
        check(sha(path)==item['original'],'submission changed')
        facts,_=parse(path.read_bytes())
        check(facts==item['fields'] and facts['accession']==acc,'facts')
        (kind,day,filed,stamp,),=db.execute("""select form,replace(reportDate,'-',''),replace(filingDate,'-',''),
            acceptanceDateTime from sec where cik=? and accessionNumber=?""",[facts['cik'],acc]).fetchall()
        check((kind,day,filed)==(facts['form'],facts['period'],facts['filed']),'form, period or filing date')
        first=datetime.fromisoformat(stamp)
        local=first.astimezone(ZoneInfo('America/New_York'))
        check(first.tzinfo==timezone.utc and local.strftime('%Y%m%d%H%M%S')==facts['accepted_raw'] and
              first.microsecond==0,'acceptance header '+acc)
        examples[acc]=dict(original=sha(path),local=local.isoformat(),utc=stamp)
    return dict(inputs={p.name:sha(p) for p in refs},tested=examples)

def build(db,folder,proof):
    db.execute("""create temp table history as
      select investorid,cik,reportDate as date,countif(form='13F-HR') hr,countif(form='13F-HR/A') amended,
       countif(form like '13F-NT%') notices,countif(identities>1) cross_cik,
       countif(day_filed<day_report or day_report is null or day_filed is null or accepted_utc is null) errors,
       min(acceptanceDateTime) filter(form='13F-HR') first_raw,
       max(acceptanceDateTime) last_raw, list(accessionNumber order by acceptanceDateTime,accessionNumber) filings
       from sec group by 1,2,3""")
    db.execute("""create temp table counts as select date,investorid,count(*) as positions
        from holdings group by 1,2""")
    db.execute("""create temp table timelines as
       select v.*,m.cik,h.* exclude(investorid,cik,date),
        case when h.cik is null then 'NO_DATE_EVIDENCE' when h.errors>0 or cross_cik>0 then 'REVIEW'
         when hr=0 and amended>0 then 'ONLY_AMENDMENT' when hr=0 then 'NOTICE_ONLY'
         when hr>1 then 'MULTIPLE_BASE' when amended>0 then 'AMENDMENT'
         when notices>0 then 'COMBINED_NOTICE' else 'SINGLE_BASE' end as availability,
         'VENDOR_TIME_UNKNOWN' as vendor_status
       from counts v left join managers m using(investorid) left join history h using(investorid,cik,date)""")
    db.execute("""create temp table security_coverage as select h.ticker,h.date,count(*) as positions,
        count(distinct h.investorid) holders_seen,countif(t.availability='SINGLE_BASE') as with_one_base,
        countif(t.availability='NO_DATE_EVIDENCE') as without_date,
        'VENDOR_TIME_UNKNOWN' vendor_status from holdings h join timelines t using(date,investorid) group by 1,2""")
    for table,summary,key in [('timelines','holdings_investor','investorid'),('security_coverage','holdings_ticker','ticker')]:
        n,rows=db.execute('select count(*),sum(positions) from '+table).fetchone()
        check((n,rows)==(proof[summary]['rows'],proof['holdings']['rows']),'coverage '+table)
        for a,b in [(table,summary),(summary,table)]:
            check(not db.execute(f'select date,{key} from {a} except all select date,{key} from {b} limit 1').fetchall(),'keys '+a)
    db.execute("""create temp table orphan_history as select h.* from history h anti join counts using(date,investorid)""")
    db.execute("""create temp table exceptions as select * exclude(accepted_utc) from sec where identities>1 or
                day_filed<day_report or day_report is null or day_filed is null or accepted_utc is null""")
    artifacts={}
    for table in ['timelines','security_coverage','orphan_history','exceptions']:
        ref=folder/(table+'.parquet')
        db.execute(f'copy {table} to ? (format parquet,compression zstd)',[str(ref)])
        for query in [f'select * from {table} except all select * from read_parquet(?)',
                      f'select * from read_parquet(?) except all select * from {table}']:
            check(not db.execute('select * from ('+query+') limit 1',[str(ref)]).fetchall(),'time rows '+table)
        artifacts[ref.name]=sha(ref)
    return artifacts

def run(register):
    guard(OUT,8<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    proof=acquisition()['tables']
    check(sha(QUEUE)==read(PLAN)['artifacts'][QUEUE.name],'queue')
    with QUEUE.open(encoding='utf-8-sig') as f:
        jobs=[j for j in csv.DictReader(f) if j['parent']=='Q14' and j['dataset'] in TABLES]
    with connect() as db:
        for t in TABLES:
            parts=checked_manifest(t,proof)
            check(parts=={j['input']:j['expected_sha256'] for j in jobs if j['dataset']==t},'partitions')
            db.read_parquet(list(parts),hive_partitioning=False).create_view(t)
        db.execute("set timezone='UTC'")
        facts=filings(db)
        samples=originals(db)
        rule=save_new(OUT/'规则与范围.json',dict(version=RULE,snapshot=V,plan=sha(PLAN),program=sha(SCRIPT),rule=POLICY,
               inputs={t:proof[t] for t in TABLES},scope=facts,originals=samples))
        dest=OUT/'时点'
        if not dest.exists():
            with tempfile.TemporaryDirectory(dir=OUT) as tmp:
                files=build(db,Path(tmp),proof)
                save_new(Path(tmp)/'回读.json',dict(policy=rule,files=files))
                Path(tmp).rename(dest)
        info=read(dest/'回读.json')
        check(info['policy']==rule and all(sha(dest/k)==h for k,h in info['files'].items()),'outputs')
        db.read_parquet(str(dest/'timelines.parquet'),hive_partitioning=False).create_view('verified')
        stats=db.execute('select date,availability,count(*),sum(positions) from verified group by 1,2 order by 1,2').fetchall()
        check(sum(r[-1] for r in stats)==proof['holdings']['rows'] and sum(r[-2] for r in stats)==proof['holdings_investor']['rows'],'counts')
        states={j['id']:'PARTIAL' for j in jobs}
        cert=OUT/'接收日期核对.json'
        save_new(cert,dict(version=RULE,snapshot=V,plan=sha(PLAN),states=states,policy=rule,files=sha(dest/'回读.json'),
          counts=[list(r) for r in stats],total={t:proof[t]['rows'] for t in TABLES},vendor_verified=0,
          limits='仅核对同管理人同报告日的申报索引。供应商原始版本实际可用时间、修订影响、披露完整性及跨管理人权属仍待核。'))
        if register:
            commit({k:(s,cert) for k,s in states.items()})
        print(sha(cert),facts['total'],facts['filers'],len(jobs),stats[-1][0],[r[1:] for r in stats if r[0]==stats[-1][0]])

if __name__=='__main__':
    with external_output_lock(M/'机构持仓时点.lock'):
        check(sys.argv[1:] in ([],['--register']),'command')
        run('--register' in sys.argv)
