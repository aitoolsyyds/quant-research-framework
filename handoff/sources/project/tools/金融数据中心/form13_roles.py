"""Investigate missing manager/report keys without transferring history between CIKs."""
import csv
import hashlib
import json
from pathlib import Path
import sys
import tempfile

from center import M,V,read,guard,sha,check,external_output_lock
from evidence import acquisition,commit,save_new
from form13_availability import OUT as DATES,TABLES
from form13_index import OUT as INDEX,ROOT,verify,binding,receipt
from form13_match import OUT as MATCH,verify_master
from form13_discrepancies import OUT as DIFF
from governance import WORK,QUEUE,PLAN,RULE
from normalize import connect
from quote_check import checked_manifest

SCRIPT=Path(__file__)
OUT=WORK/'机构持仓缺口'/sha(SCRIPT)[:16]
POLICY={
'目标':'查明缺失、合并申报、通知和跨期的覆盖影响，分开统计报告数、机构数、明细与受影响证券。',
'范围':'全部管理人季度、全部供应商明细、按证券汇总。全部已核 SEC 批次、每个报告期和所有迟报或修订。',
'业务边界':'其他管理人的申报安排不能证明主体继承、全仓转移或权益关系。多个代理申报人不得自动归并。',
'输入':'按季度的双向逐键证据、接收时点、D002 和 D010 至 D012、SEC 报告和两张其他管理人表。',
'输出':'缺口按时间边界分类，历史同季申报候选、报送人角色、外部申报覆盖、受影响证券和缺口数量。',
'判断规则':'同一管理人、报告日、申报号定位。另按官方表直接列出的其他申报人关系寻找历史候选。保留每种方向及出处。',
'核验依据':'通知正文的代报名单与实际报送报告中的其他管理人分别定位，按完整报告期与补报日核验，不用持仓金额选身份。',
'容差':'主键与行数零误差。角色 CIK 仅允许十进制编号补齐前导零。日期不平移，类别和修订不相加。',
'异常分类':'覆盖前、覆盖后、中间缺期、无原始 HR、仅修订、仅通知、多报和源外记录分别保留。',
'修复方法':'按真实缺口查法律主体、报告人变化、申报范围、原始 XML 及事件时间线，必要时隔离对应的历史区间和汇总。',
'修复边界':'不能以同名、同一持仓金额、集团关系或后期代报证明跨期关系。缺少申报时保留完整分母。',
'关联影响':'Q03、Q14、Q16、Q19、Q20 至 Q22。受影响的证券与管理人汇总不可作为独立凭证。',
'独立验收':'缺失清单重新反关联，受影响明细与按机构计数核对，历史线索与原始附件分开登记。',
'失败恢复':'每组输入绑定独立范围。未取得的包、未处理的期和无申报窗口的期分别报告，完整性未核不登记。',
'完成条件':'全期有缺口清单和范围证据，所有已取得批次有独立回读。历史权属与明细未验只登记部分。',
'持续维护':'出现新增申报人、旧版补报、其他管理人变化或新报告包时重验相关期、派生字段和时间。'}

def inputs(db,register):
    snapshot=acquisition()['tables']
    cfg=read(DATES/'规则与范围.json')
    cert=read(DATES/'接收日期核对.json')
    check(cfg['scope']['master']==verify_master(db) and cert['policy']==sha(DATES/'规则与范围.json')
          and cert['plan']==sha(PLAN) and cert['files']==sha(DATES/'时点/回读.json'),'dates source')
    for filename,h in read(DATES/'时点/回读.json')['files'].items():
        p=DATES/'时点'/filename
        check(sha(p)==h,'dates artifact')
        db.read_parquet(str(p),hive_partitioning=False).create_view(p.stem)
    with QUEUE.open(encoding='utf-8-sig') as f:
        jobs=[r for r in csv.DictReader(f) if r['parent']=='Q19' and r['dataset'] in TABLES]
    check(sha(QUEUE)==read(PLAN)['artifacts'][QUEUE.name],'queue')
    for name in TABLES:
        files=checked_manifest(name,snapshot)
        check(files=={r['input']:r['expected_sha256'] for r in jobs if r['dataset']==name}
              and cfg['inputs'][name]==snapshot[name],'holdings inputs')
        db.read_parquet(list(files),hive_partitioning=False).create_view(name)
    scope=binding()
    check(read(INDEX/'规则与范围.json')==scope and read(MATCH/'规则与范围.json')['index']==sha(INDEX/'规则与范围.json'),'index')
    refs={}
    for name,url in scope['packages'].items():
        path=INDEX/name/'原表回读.json'
        if not path.exists():
            continue
        meta=receipt(ROOT/(name+'.zip'),url)
        verify(name,sha(INDEX/'规则与范围.json'),meta['sha256'])
        refs[name]=sha(path)
    if register:
        check(len(refs)==len(scope['packages']) and read(INDEX/'原表总清单.json')['files']==refs,'partial index')
        check(read(ROOT/'归档清单.json')['files']=={key:sha(ROOT/(key+'.zip.json')) for key in refs},'ZIP inventory')
    for name,table in [('reports','报告'),('included','OTHERMANAGER2'),('agents','OTHERMANAGER')]:
        db.read_parquet([str(INDEX/k/(table+'.parquet')) for k in refs],hive_partitioning=False).create_view(name)
    byday={}
    jobs_by_day=read(MATCH/'规则与范围.json')['schedule']
    for day,s in jobs_by_day.items():
        path=MATCH/day/'比对.json'
        extra=DIFF/(day+'.json')
        if not path.exists() or not extra.exists():
            check(not register or s['package'] is None,'unprocessed package')
            byday[day]=dict(gap='NO_PUBLIC_WINDOW' if not s['package'] else 'PENDING',rows=s['rows'])
            continue
        m=read(path)
        x=read(extra)
        check(s['package'] in refs and m['source']==refs[s['package']] and m['policy']==sha(MATCH/'规则与范围.json')
              and sha(path.parent/'逐键.parquet')==m['stats']['sha256'] and x['policy']==sha(DIFF/'差异验证范围.json')
              and x['source']==sha(path) and x['rows']==m['stats']['vendor']==s['rows'],'package delta')
        byday[day]=dict(match=sha(path),delta=sha(extra),package=s['package'],rows=x['rows'])
    check(sum(s['rows'] for s in byday.values())==snapshot['holdings']['rows'],'scope')
    return dict(plan=sha(PLAN),version=RULE,snapshot=V,program=sha(SCRIPT),rule=POLICY,dates=sha(DATES/'接收日期核对.json'),
      reports=refs,planned=len(scope['packages']),days=byday),jobs

def diagnose(db):
    db.execute("""create temp table absent as
     with observed as (select date,cik,hr from timelines where hr>0 union all select date,cik,hr from orphan_history where hr>0),
     extent as (select cik,min(date) first_day,max(date) last_day from observed group by 1)
     select v.investorid,v.cik,v.date,v.positions,e.first_day,e.last_day,
       case when first_day is null then 'NO_ORIGINAL_HR' when v.date<first_day then 'BEFORE_FIRST'
         when v.date>last_day then 'AFTER_LAST' else 'INTERNAL' end as reason
     from timelines v left join extent e using(cik) where v.availability='NO_DATE_EVIDENCE'""")
    db.execute("""create temp table affected as select h.date,h.ticker,count(*) impacted,
        count(distinct h.investorid) missing_managers
       from holdings h join absent using(investorid,date) group by 1,2""")
    check(not db.execute("""select ticker,date,impacted from affected except all
            select ticker,date,without_date from security_coverage where without_date>0 limit 1""").fetchall()
          and not db.execute("""select ticker,date,without_date from security_coverage where without_date>0 except all
            select ticker,date,impacted from affected limit 1""").fetchall(),'affected security mismatch')
    db.execute("""create temp table links as
      with edges as (
        select r.cik as filer, r.report_day as relationship_day, r.accession_number, r.submissiontype,
          'NT_OTHER_REPORTER' as role_type,j.cik as named_id,j.name,j.form13ffilenumber
          from agents j join reports r using(accession_number) where starts_with(r.submissiontype,'13F-NT')
        union all select r.cik,r.report_day,r.accession_number,r.submissiontype,
          'HR_OTHER_INCLUDED',j.cik,j.name,j.form13ffilenumber
          from included j join reports r using(accession_number) where starts_with(r.submissiontype,'13F-HR')),
      exact as (select *,lpad(named_id,10,'0') as named from edges
        where regexp_full_match(named_id,'[0-9]{1,10}') and try_cast(named_id as bigint)>0),
      directions as (select *,filer as current_cik,named as other_cik,'FILED_BY_CURRENT' as direction from exact
            union all select *,named,filer,'NAMED_CURRENT' from exact)
      select b.* from directions b semi join absent a on b.current_cik=a.cik
      where b.current_cik<>b.other_cik""")
    db.execute("""create temp table candidates as
      with hits as (select current_cik,other_cik,min(relationship_day) rel_first,max(relationship_day) rel_last,
       count(distinct accession_number) link_filings from links group by 1,2)
      select a.investorid,a.cik,a.date,h.other_cik,h.rel_first,h.rel_last,h.link_filings,
        r.accession_number,r.filed,r.submissiontype,r.amendmenttype,r.sum_check,r.form13ffilenumber,
        r.filingmanager_name,r.positions,m.investorid as other_investorid,
        h.rel_first>r.report_day later_evidence
      from absent a join hits h on h.current_cik=a.cik join reports r on r.cik=h.other_cik
        and r.report_day=a.date::date and starts_with(r.submissiontype,'13F-HR')
        left join managers m on m.cik=h.other_cik""")
    db.execute("""create temp table direct_check as select a.investorid,a.cik,a.date,r.accession_number,r.filed,
       r.submissiontype,r.report_day,r.form13ffilenumber from absent a join reports r
       on r.cik=a.cik and r.report_day=a.date::date""")
    db.execute("""create temp table dispositions as
       with candidates_by_key as (select investorid,date,count(distinct other_cik) alternatives,
            count(*) candidate_forms,countif(later_evidence) later_forms from candidates group by 1,2),
        direct as (select investorid,date,count(*) as headers from direct_check group by 1,2)
       select a.*,coalesce(headers,0) direct_headers,coalesce(alternatives,0) other_managers,
        coalesce(candidate_forms,0) possible_filings,coalesce(later_forms,0) later_filings
       from absent a left join candidates_by_key using(investorid,date) left join direct using(investorid,date)""")
    check(db.execute('select sum(positions) from dispositions').fetchone()==db.execute('select sum(impacted) from affected').fetchone(),'gaps')
    return ['links','affected','candidates','direct_check','dispositions']

def run(register):
    guard(OUT,6<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    with connect() as db:
        cfg,jobs=inputs(db,register)
        bundle=hashlib.sha256(json.dumps(cfg,sort_keys=True).encode()).hexdigest()
        dest=OUT/bundle[:16]
        if not dest.exists():
            with tempfile.TemporaryDirectory(dir=OUT) as tmp:
                folder=Path(tmp)
                policy=save_new(folder/'范围.json',cfg)
                files={}
                for table in diagnose(db):
                    f=folder/(table+'.parquet')
                    db.execute('copy '+table+' to ? (format parquet,compression zstd)',[str(f)])
                    for query in [f'select * from {table} except all select * from read_parquet(?)',
                                  f'select * from read_parquet(?) except all select * from {table}']:
                        check(not db.execute('select * from ('+query+') limit 1',[str(f)]).fetchall(),'gap readback')
                    files[f.name]=sha(f)
                counts=db.execute("""select reason,count(*),sum(positions),countif(direct_headers>0),
                    countif(other_managers>0),sum(if(other_managers>0,positions,0)),countif(other_managers>1)
                    from dispositions group by 1 order by 1""").fetchall()
                states={j['id']:'PARTIAL' for j in jobs} if len(cfg['reports'])==cfg['planned'] and not any(
                   r.get('gap')=='PENDING' for r in cfg['days'].values()) else {}
                save_new(folder/'机构申报覆盖.json',dict(plan=sha(PLAN),snapshot=V,version=RULE,policy=policy,states=states,
                    counts=[list(r) for r in counts],artifacts=files,corrections=0,eligible=False,
                    columns='reason keys positions direct matched_other positions_with_other multiple_other'.split(),
                    limits='列名 matched_other 表示能找到申报关系及其他 CIK 的同季申报，不能替换主档或证明历史持仓归属。'))
                folder.rename(dest)
        path=dest/'机构申报覆盖.json'
        result=read(path)
        check(cfg==read(dest/'范围.json') and result['policy']==sha(dest/'范围.json') and
              all(sha(dest/k)==digest for k,digest in result['artifacts'].items()),'role drift')
        if register:
            check(len(jobs)==len(result['states'])>0,'incomplete coverage')
            commit({k:('PARTIAL',path) for k in result['states']})
        print(sha(path),len(cfg['reports']),result['counts'],flush=True)

if __name__=='__main__':
    with external_output_lock(M/'机构申报覆盖.lock'):
        check(sys.argv[1:] in ([],['--register']),'command')
        run('--register' in sys.argv)
