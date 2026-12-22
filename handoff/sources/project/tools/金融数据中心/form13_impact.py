"""Trace filing versions and window limitations through both sides of each holdings summary."""
from collections import Counter
import csv
from pathlib import Path
import sys
import tempfile

from center import M,V,guard,check,read,sha,external_output_lock
from governance import WORK,PLAN,RULE,QUEUE
from normalize import connect
from evidence import save_new,commit,acquisition
from quote_check import checked_manifest
from form13_availability import OUT as DATES,TABLES
from form13_index import OUT as INDEX
from form13_match import OUT as MATCH
from form13_roles import OUT as ROLES
import form13_reindex as reindex

SCRIPT=Path(__file__)
OUT=WORK/'机构持仓版本影响'/sha(SCRIPT)[:16]
POLICY={
'目标':'将仅在一份季度包内比出的持仓与可查的全部修订索引对照，追究对机构、证券汇总及占比的影响。',
'范围':'D010 每一行、D011 和 D012 每一个季度汇总。缺公开包保留完整分母，逐件补查与批量诊断分开。',
'业务边界':'冻结的监管索引有截止日期。可见修订不表示已知道正确的替代值，通知、迟报、补报不作零持仓。',
'输入':'逐键诊断、全量 SEC 申报号、季度发布范围、接收时点、冻结 D010 至 D012 分区及版本清单。',
'输出':'按期的机构、证券和原申报号影响表。可通过原明细键和申报号回溯，另记全季度占比分母。',
'判断规则':'仅允许唯一主申报且同一申报号、无其他时间事件的记录保留原窗口诊断。先使用编号校对层。修订、通知、多报、缺件和双边申报头冲突均限制用途。',
'核验依据':'冻结回执、原始 SEC 申报名单、各包申报头、双方完整主键和实际金额数量。迟报和后续修订分别列示。',
'容差':'主键、申报号、原值与统计计数零偏差。以整数美元和数量核对原始文本换算。旧观察仅在其预定精度下解释。',
'异常分类':'缺主窗口、跨包版本变化、无法定位申报号、汇总异常、金额越界、初步相符和其余疑点分别统计。',
'修复方法':'调取所有相关版本和封面，另行区分替换、追加、其他管理人和保密范围。重算受影响的双向汇总和占比。',
'修复边界':'不从差异倒推数值，不用最后一条取代历史。只标记潜在影响，不应用修正或计算研究因子。',
'关联影响':'Q14、Q16、Q19、Q21、Q22。每份金额变化均可能影响全季两个方向的占比，不能用汇总佐证明细。',
'独立验收':'以完整供应商原键和数值双向差集复核。机构和证券两条汇总分别查漏、核计数，再由申报号直接复核例外。',
'失败恢复':'复用已验证期。规则、时间、申报头或分区变化时保留历史成果，隔离重建。',
'完成条件':'全量影响范围与回读均满足才部分登记。只有历史归属、更正证据和所有下游独立核验完成方可正式通过。',
'持续维护':'申报修订或实际供应商可用时点有变化时重建受影响期间，保留原件、版本、用途判定与旧位置。'}

def scope():
    check(sha(QUEUE)==read(PLAN)['artifacts'][QUEUE.name],'task fingerprint')
    with QUEUE.open(encoding='utf-8-sig') as f:
        jobs=[r for r in csv.DictReader(f) if r['parent']=='Q21' and r['dataset'] in TABLES]
    proof=acquisition()['tables']
    files={t:checked_manifest(t,proof) for t in TABLES}
    for t in TABLES:
        check(files[t]=={r['input']:r['expected_sha256'] for r in jobs if r['dataset']==t},'queue coverage')
    prev,=[p for p in ROLES.glob('*/机构申报覆盖.json') if read(p)['states']]
    cfg=read(prev.parent/'范围.json')
    times=DATES/'接收日期核对.json'
    summary=DATES/'时点/回读.json'
    check(sha(prev.parent/'范围.json')==read(prev)['policy'] and cfg['plan']==sha(PLAN) and cfg['dates']==sha(times)
          and read(times)['files']==sha(summary) and read(summary)['files']['timelines.parquet']==sha(DATES/'时点/timelines.parquet'),'prior proof')
    check(read(DATES/'规则与范围.json')['inputs']=={t:proof[t] for t in TABLES}
          and read(times)['policy']==sha(DATES/'规则与范围.json'),'time input drift')
    for k,h in cfg['reports'].items():
        ref=INDEX/k/'原表回读.json'
        check(sha(ref)==h and read(ref)['reports']['sha256']==sha(ref.parent/'报告.parquet'),'SEC reports change')
    check(set(cfg['reports'])==set(read(INDEX/'原表总清单.json')['files']),'report coverage')
    policy=dict(version=RULE,snapshot=V,plan=sha(PLAN),program=sha(SCRIPT),rule=POLICY,
                reports=sha(prev),scope=sha(prev.parent/'范围.json'),times=sha(times),inputs=files,
                reindex=reindex.bound(sha(prev.parent/'范围.json')))
    return policy,cfg,jobs

def attach(db,year,cfg,files):
    for name,paths in files.items():
        picked=[p for p in paths if '/year='+year+'/' in p]
        check(picked,'empty partition '+year)
        db.read_parquet(picked,hive_partitioning=False).create_view(name)
    db.read_parquet(str(DATES/'时点/timelines.parquet'),hive_partitioning=False).create_view('history')
    reindex.load(db)
    db.execute("""create temp table changed as
         select cik,report_day from edgar where not stable_header
         union select unnest(owners) cik,edgar_period from edgar where not stable_header""")
    check(db.execute("""select count(*)=count(distinct accession_number) from edgar""").fetchall()==[(True,)],'filing collisions')

def reading(day,item):
    if item.get('gap'):
        check(item['gap']=='NO_PUBLIC_WINDOW','unfinished month')
        return None
    path=MATCH/day/'比对.json'
    info=read(path)
    file=path.parent/'逐键.parquet'
    check(sha(path)==item['match'] and info['stats']['sha256']==sha(file) and info['stats']['vendor']==item['rows'],'window data')
    return file

def build(db,day,folder,file):
    db.execute("""create or replace temp table focus as
          select date,investorid,ticker,securitytype,(value::decimal(22,1)*1000000)::decimal(30,0) cash,
          (units::decimal(22,1)*1000)::decimal(30,0) qty from holdings where date=?""",[day])
    if file:
        reindex.overlay(db,day,file)
        db.execute("""create or replace temp table input_rows as
          select investorid,ticker,securitytype,vendor_cash cash,vendor_units qty,
            accession_number,diagnostic from matched where securitytype is not null""")
        for a,b in [('focus','input_rows'),('input_rows','focus')]:
            sel='investorid,ticker,securitytype,cash,qty'
            check(not db.execute(f'select {sel} from {a} except all select {sel} from {b} limit 1').fetchall(),'source '+day)
    else:
        db.execute("""create or replace temp table input_rows as select * exclude(date),
            null::varchar accession_number,'NO_PUBLIC_WINDOW' as diagnostic from focus""")
    db.execute("""create or replace temp table time_scope as select h.*,q.package_base,q.package_amendments,
      q.package_notices,q.bad_period,q.max_filed,changed.cik is not null as header_review,
      changed.cik is not null or h.availability<>'SINGLE_BASE' or coalesce(q.package_base,0)<>1 or
       coalesce(q.package_amendments,0)>0 or coalesce(q.package_notices,0)>0 or coalesce(q.bad_period,0)>0 as scope_review
      from (select * from history where date=?) h left join (
        select cik,countif(submissiontype='13F-HR') package_base,countif(submissiontype='13F-HR/A') package_amendments,
        countif(starts_with(submissiontype,'13F-NT')) package_notices,
        countif(report_day is distinct from cover_day or filed is null or filed<report_day) bad_period,max(filed) max_filed
        from edgar where report_day=?::date group by 1) q using(cik)
        left join changed on changed.cik=h.cik and changed.report_day=h.date::date""",[day,day])
    db.execute("""create or replace temp table impact as
       select r.investorid,r.ticker,r.securitytype,r.accession_number,r.diagnostic,t.availability,
            diagnostic='NO_PUBLIC_WINDOW' as no_window,
            diagnostic in ('WITHIN_DISPLAY','ON_EDGE') as agreement,
            diagnostic in ('BOTH_OUTSIDE','UNITS_OUTSIDE','VALUE_OUTSIDE') as numeric_gap,
            r.accession_number is not null and (not coalesce(list_contains(t.filings,r.accession_number),false)
              or e.cik is distinct from t.cik or e.report_day is distinct from t.date::date) as key_mismatch,
            t.header_review and not no_window as changed_header,
            t.scope_review and not no_window as review_scope,
            (key_mismatch or review_scope) as review_link,
            agreement and review_link as withheld
       from input_rows r left join time_scope t using(investorid)
       left join edgar e using(accession_number)""")
    n,missing=db.execute('select count(*),countif(availability is null) from impact').fetchall()[0]
    check(not missing and n==db.execute('select count(*) from focus').fetchall()[0][0],'time coverage')
    cols='no_window agreement numeric_gap key_mismatch changed_header review_scope review_link withheld'.split()
    aggs=','.join('count(*) filter('+c+') as '+c for c in cols)
    top=list(db.execute('select count(*),'+aggs+' from impact').fetchall()[0])
    notes={}
    for name,key in [('holdings_investor','investorid'),('holdings_ticker','ticker')]:
        query='select '+key+',count(*) n,'+aggs+' from impact group by 1'
        if key=='investorid':
            query='select a.*,b.* exclude(investorid,date) from ('+query+') a join time_scope b using(investorid)'
        dest=folder/(name+'.parquet')
        db.execute('copy ('+query+') to ? (format parquet,compression zstd)',[str(dest)])
        db.read_parquet(str(dest),hive_partitioning=False).create_view('saved',replace=True)
        for a,b in [('saved','(select * from '+name+' where date=?)'),('(select * from '+name+' where date=?)','saved')]:
            check(not db.execute(f'select {key} from {a} except all select {key} from {b} limit 1',[day]).fetchall(),'summary keys')
        sums=','.join('sum('+c+')' for c in ['n']+cols)
        check(list(db.execute('select '+sums+' from saved').fetchall()[0])==top,'axis '+key)
        if key=='investorid':
            check(not db.execute('select 1 from saved where n<>positions limit 1').fetchall(),'manager position totals')
        counts=db.execute('select count(*),countif(review_link>0),countif(withheld>0),countif(numeric_gap>0) from saved').fetchall()[0]
        notes[name]=dict(zip(['rows','link_exposure','agreement_withheld','numeric_gap_exposure'],counts))
    db.execute("""copy (select investorid,ticker,securitytype,accession_number,diagnostic,
        availability,key_mismatch,changed_header,review_scope,withheld from impact where review_link)
        to ? (format parquet,compression zstd)""",[str(folder/'例外.parquet')])
    db.read_parquet(str(folder/'例外.parquet'),hive_partitioning=False).create_view('flagged',replace=True)
    check(db.execute('select count(*),count(*) filter(withheld) from flagged').fetchall()==[(top[-2],top[-1])],'exceptions')
    check(not db.execute("""select investorid,ticker,securitytype,accession_number,diagnostic from flagged
            except all select investorid,ticker,securitytype,accession_number,diagnostic from impact where review_link limit 1""").fetchall(),'exception keys')
    return dict(rows=dict(zip(['n']+cols,top)),axes=notes,percent_scope='ALL_SUMMARY_KEYS_IF_QUARTER_VALUE_CHANGES',
        files={f.name:sha(f) for f in folder.glob('*.parquet')})

def run(register,trial):
    guard(OUT,7<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    policy,cfg,jobs=scope()
    rule=save_new(OUT/'规则与范围.json',policy)
    counts=Counter()
    summary={n:Counter() for n in TABLES[1:]}
    refs={}
    years=sorted({d[:4] for d in cfg['days']},reverse=True)
    for year in years[:1] if trial else years:
        with connect() as db:
            attach(db,year,cfg,policy['inputs'])
            for day,item in sorted(cfg['days'].items(),reverse=True):
                if not day.startswith(year):
                    continue
                file=reading(day,item)
                dest=OUT/day
                if not dest.exists():
                    guard(OUT,5<<30)
                    with tempfile.TemporaryDirectory(dir=OUT) as tmp:
                        folder=Path(tmp)
                        result=build(db,day,folder,file)
                        check(result['rows']['n']==item['rows'] and sha(SCRIPT)==policy['program'],'quarter coverage')
                        save_new(folder/'回读.json',dict(binding=rule,day=day,**result))
                        folder.rename(dest)
                p=dest/'回读.json'
                r=read(p)
                check(r['binding']==rule and r['day']==day and all(sha(dest/k)==h for k,h in r['files'].items()),'impact readback')
                refs[day]=sha(p)
                counts.update(r['rows'])
                for t in summary:
                    summary[t].update(r['axes'][t])
        print(year,dict(counts),flush=True)
    if trial:
        return
    proof=acquisition()['tables']
    check(counts['n']==proof['holdings']['rows'] and all(summary[t]['rows']==proof[t]['rows'] for t in summary),'total coverage')
    cert=OUT/'申报版本影响.json'
    states={r['id']:'PARTIAL' for r in jobs}
    info=dict(version=RULE,plan=sha(PLAN),snapshot=V,states=states,binding=rule,quarters=refs,counts=dict(counts),
          axes={t:dict(r) for t,r in summary.items()},applied=0,eligible=False,
          limits='按窗口逐键结果保存时间和版本限制。未覆盖窗口单列。所有供应商数据仍须核实可用时点。')
    print(cert,save_new(cert,info),len(states),info['axes'])
    if register:
        commit({key:(state,cert) for key,state in states.items()})

if __name__=='__main__':
    with external_output_lock(M/'机构持仓版本影响.lock'):
        check(sys.argv[1:] in ([],['--trial'],['--register']),'command')
        run('--register' in sys.argv,'--trial' in sys.argv)
