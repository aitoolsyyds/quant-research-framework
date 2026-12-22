"""Reconcile SEC CIK formatting without assigning one legal entity to another."""
import csv
from datetime import date,datetime
from functools import lru_cache
import io
from pathlib import Path
import re
import tempfile
import zipfile

from center import V,M,guard,check,read,sha,external_output_lock
from evidence import save_new
from form13_availability import filings
from form13_index import OUT as INDEX,ROOT
from form13_match import OUT as MATCH,prepare,compare,verify_master
from form13_roles import OUT as ROLES,inputs,diagnose
from governance import PLAN,RULE,WORK
from normalize import connect

SCRIPT=Path(__file__)
OUT=WORK/'机构持仓编号校对'/sha(SCRIPT)[:16]
HEAD=OUT/'申报头'
CERT=OUT/'编号核对.json'
POLICY={
'目标':'校对原始 CIK 与十位表示法，验证漏联原因，重算受影响管理人和报告期。',
'范围':'所有已归档 13F 包全部申报头，EDGAR 在册管理人及补充索引，所有 D010 有效报告日。',
'业务边界':'CIK 只做同一整数的格式标准化。实际不同的主体不拼接。与供应商的当前映射仅为候选。',
'输入':'SEC SUBMISSION 原件、七表、EDGAR 索引、身份与时间凭证、逐键结果、缺失诊断及冻结 D010。',
'输出':'双编号申报头、EDGAR 差异、角色关联复查、替换适用范围、变动的逐键结果和原始值对账。',
'判断规则':'仅一至十位 ASCII 正整数补前导零。以申报号独立比对 CIK、表单和日期。受影响申报人按整季重查。',
'核验依据':'https://www.sec.gov/search-filings/edgar-application-programming-interfaces 及 SEC 原件。保留文件内原值。',
'容差':'标识、日期和数量计数零偏差。美元和持仓数量仅沿用旧显示精度进行诊断。',
'异常分类':'无法规范、同号多主体、主体变动、表单变化、日期差异、档案无对应、无报告窗口和其他管理人分别保存。',
'修复方法':'对原值独立做整数转换，与 SQL 补位交叉核对。替换只限同一报告期、同一机构，全部并存版本重新比对。',
'修复边界':'不更改上游文件，不按姓名或数值拼接，不重写已登记的回执。另行处理多版本和申报归属。',
'关联影响':'Q03、Q14、Q16、Q19、Q21、Q22。下游逐键和角色查询须使用新层或申明历史限制。',
'独立验收':'Python 逐个核对原始 ZIP 申报头。回读新旧逐键的完整供应商键及数值并对账 SEC 明细行数。',
'失败恢复':'独立暂存按季原子落盘。逐个复查摘要和依赖，规则改变独立建版。',
'完成条件':'所有申报头均核对，所有受影响报告期键和数值守恒。仅修复比对方法，不能获得使用资格。',
'持续维护':'监管索引、身份、申报包及报告窗口变化须重验版本及汇总影响。'}

def norm(raw):
    if re.fullmatch('[0-9]{1,10}',raw) and int(raw)>0:
        return str(int(raw)).zfill(10)

@lru_cache(None)
def stamp(raw):
    return datetime.strptime(raw,'%d-%b-%Y').date()

def independent(db,cfg):
    check(norm('0001960050')==norm('1960050')!=norm('2094379')
          and all(norm(t) is None for t in ('','0','0000000000','00000000001','1.0',' 1','１２','+2','-1')),'invalid CIK')
    rows=dict((r[0],r[1:]) for r in db.execute("""select accession_number,package,original_cik,cik,
        submissiontype,report_day,filed from headers""").fetchall())
    count=len(rows)
    for k in cfg['reports']:
        member=read(ROOT/(k+'.zip.json'))['tables']['SUBMISSION']['member']
        with zipfile.ZipFile(ROOT/(k+'.zip')) as z,z.open(member) as stream:
            table=csv.DictReader(io.TextIOWrapper(stream,encoding='utf-8-sig',newline=''),delimiter='\t',strict=True)
            for r in table:
                raw=r['CIK']
                check(rows.pop(r['ACCESSION_NUMBER'])==(k,raw,norm(raw),r['SUBMISSIONTYPE'],
                    stamp(r['PERIODOFREPORT']),stamp(r['FILING_DATE'])),'independent header')
    check(not rows,'missing raw headers')
    return count

def store_table(db,folder,name,table):
    file=folder/(name+'.parquet')
    db.execute('copy '+table+' to ? (format parquet,compression zstd)',[str(file)])
    db.read_parquet(str(file),hive_partitioning=False).create_view('saved',replace=True)
    for a,b in [(table,'saved'),('saved',table)]:
        check(not db.execute('select * from '+a+' except all select * from '+b+' limit 1').fetchall(),'readback '+name)

def headers(db,cfg,folder):
    db.read_parquet([str(INDEX/k/'报告.parquet') for k in cfg['reports']],filename=True,
                    hive_partitioning=False).create_view('pack')
    db.execute("""create temp table headers as with e as (
      select accessionNumber, count(*) ids,list(cik order by cik) owners,min(cik) edgar_cik,
        min(day_filed) edgar_filed,min(day_report) edgar_period,min(form) edgar_form
        from sec group by 1),raw as (
      select * exclude(cik,filename),cik original_cik,split_part(filename,'/',-2) package,
        case when regexp_full_match(cik,'[0-9]{1,10}') and try_cast(cik as bigint)>0 then lpad(cik,10,'0') end cik
        from pack)
      select r.*,e.* exclude(accessionNumber),
        ids=1 and cik is distinct from edgar_cik as identity_conflict,
        ids=1 and report_day is distinct from edgar_period as period_conflict,
        ids=1 and filed is distinct from edgar_filed as file_conflict,
        ids=1 and submissiontype is distinct from edgar_form as form_conflict,
        coalesce(ids=1 and cik=edgar_cik and report_day=edgar_period and filed=edgar_filed
          and submissiontype=edgar_form,false) as stable_header
        from raw r left join e on r.accession_number=e.accessionNumber""")
    stats=db.execute("""select count(*),count(distinct accession_number),countif(cik is null),
       countif(cik<>original_cik),countif(ids is null),countif(ids>1),countif(ids=1 and cik<>original_cik and cik=edgar_cik),
       countif(identity_conflict),countif(period_conflict),countif(file_conflict),countif(form_conflict),countif(stable_header)
       from headers""").fetchall()[0]
    check(stats[0]==stats[1]==independent(db,cfg) and not stats[2],'invalid or duplicate identifiers')
    result=dict(zip('total unique invalid padded no_index multiple resolved identity period filed form stable'.split(),stats))
    store_table(db,folder,'全部','headers')
    db.execute('create or replace temp view reports as select * from headers')
    for name in diagnose(db):
        store_table(db,folder,name,name)
    db.read_parquet(str(prior().parent/'dispositions.parquet'),hive_partitioning=False).create_view('old_roles')
    result['role_changes']=db.execute('select count(*) from (select * from dispositions except all select * from old_roles)').fetchall()[0][0]
    db.execute("""create temp table selected as select distinct report_day,package,cik,investorid
      from headers join managers using(cik) where original_cik<>cik""")
    store_table(db,folder,'补位范围','selected')
    return result

def prior():
    p,=[p for p in ROLES.glob('*/机构申报覆盖.json') if read(p)['states']]
    return p

def load(db):
    db.read_parquet(str(HEAD/'全部.parquet'),hive_partitioning=False).create_view('edgar')
    db.read_parquet(str(HEAD/'补位范围.parquet'),hive_partitioning=False).create_view('patched')

def subset(db,day,key):
    db.execute("""create or replace temp table fixes as select * from patched where package=? and report_day=?::date""",[key,day])
    return db.execute('select count(*) from fixes').fetchall()[0][0]

def patches(db,day,key,folder,source):
    count=subset(db,day,key)
    check(count>0,'no scope')
    db.execute("""copy (select e.* from edgar e semi join fixes using(cik,report_day,package))
               to ? (format parquet,compression zstd)""",[str(source/'报告.parquet')])
    db.read_parquet(str(INDEX/key/'INFOTABLE.parquet'),hive_partitioning=False).create_view('rawlines')
    db.execute("""copy (select i.* from rawlines i semi join read_parquet(?) using(accession_number))
          to ? (format parquet,compression zstd)""",[str(source/'报告.parquet'),str(source/'INFOTABLE.parquet')])
    db.execute('create temp view holdings as select h.* from detail h semi join fixes using(investorid)')
    prepare(db,source,date.fromisoformat(day))
    stats=compare(db,folder)
    check(db.execute('select sum(positions) from filings').fetchall()==[(stats['source'],)],'source rows')
    db.read_parquet(str(MATCH/day/'逐键.parquet'),hive_partitioning=False).create_view('legacy')
    db.execute("""create temp view old_keys as select l.* from legacy l semi join fixes using(investorid)
        where securitytype is not null""")
    db.execute('create temp view new_keys as select * from output where securitytype is not null')
    fields='investorid,ticker,securitytype,vendor_cash,vendor_units'
    for a,b in [('old_keys','new_keys'),('new_keys','old_keys')]:
        check(not db.execute(f'select {fields} from {a} except all select {fields} from {b} limit 1').fetchall(),'vendor keys')
    counts=db.execute("""select count(*),countif(a.accession_number is not null),countif(b.accession_number is not null),
        countif(a.diagnostic<>b.diagnostic),countif(b.diagnostic in ('WITHIN_DISPLAY','ON_EDGE')),
        countif(a.diagnostic in ('WITHIN_DISPLAY','ON_EDGE'))
        from old_keys a join new_keys b using(investorid,ticker,securitytype)""").fetchall()[0]
    check(counts[0]==stats['vendor'] and counts[2]==stats['paired'],'diagnosed rows')
    return dict(managers=count,stats=stats,delta=dict(zip('rows old_pairs new_pairs changes new_display old_display'.split(),counts)))

def check_files(folder,result):
    check(all(sha(folder/name)==h for name,h in result['files'].items()),'header evidence')

def bound(scope):
    cert=read(CERT)
    check(sha(OUT/'范围.json')==cert['rule'] and read(OUT/'范围.json')['scope']==scope
          and read(OUT/'范围.json')['program']==sha(SCRIPT) and cert['plan']==sha(PLAN),'format correction binding')
    info=HEAD/'回读.json'
    check(sha(info)==cert['header'],'header proof')
    check_files(HEAD,read(info))
    for day,h in cert['edits'].items():
        p=OUT/day/'回读.json'
        check(sha(p)==h and read(p)['stats']['sha256']==sha(p.parent/'逐键.parquet'),'positions proof')
    return sha(CERT)

def overlay(db,day,old):
    db.read_parquet(str(old),hive_partitioning=False).create_view('legacy_keys',replace=True)
    if day in read(CERT)['edits']:
        db.read_parquet(str(OUT/day/'逐键.parquet'),hive_partitioning=False).create_view('replacement',replace=True)
        db.execute("""create or replace temp view matched as
            select * from legacy_keys where securitytype is not null
             and investorid not in (select distinct investorid from replacement where securitytype is not null)
            union all select * from replacement where securitytype is not null""")
    else:
        db.execute('create or replace temp view matched as select * from legacy_keys where securitytype is not null')

def run():
    guard(OUT,6<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    prev=prior()
    scope=sha(prev.parent/'范围.json')
    check(scope==read(prev)['policy'] and all(sha(prev.parent/k)==h for k,h in read(prev)['artifacts'].items()),'prior evidence')
    with connect() as db:
        cfg,_=inputs(db,True)
        check(cfg==read(prev.parent/'范围.json') and len(POLICY)==16,'inputs drift')
        base=filings(db)
        from evidence import acquisition
        from quote_check import checked_manifest
        read_manifest=checked_manifest('holdings',acquisition()['tables'])
        rule=save_new(OUT/'范围.json',dict(program=sha(SCRIPT),scope=scope,prior=sha(prev),time=base,rule=POLICY,
              plan=sha(PLAN),version=RULE,snapshot=V,match=sha(MATCH/'规则与范围.json')))
        if not HEAD.exists():
            with tempfile.TemporaryDirectory(dir=OUT) as tmp:
                folder=Path(tmp)
                res=headers(db,cfg,folder)
                save_new(folder/'回读.json',dict(policy=rule,counts=res,files={p.name:sha(p) for p in folder.glob('*.parquet')}))
                folder.rename(HEAD)
        cert=HEAD/'回读.json'
        info=read(cert)
        check(info['policy']==rule,'headers drift')
        check_files(HEAD,info)
        print(info['counts'],flush=True)
        load(db)
        days={day:item['package'] for day,item in cfg['days'].items()
              if item.get('package') and subset(db,day,item['package'])}
    from collections import Counter
    totals=Counter()
    refs={}
    for day,key in days.items():
        dest=OUT/day
        if not dest.exists():
            guard(OUT,5<<30)
            with tempfile.TemporaryDirectory(dir=OUT) as folder,tempfile.TemporaryDirectory(dir=OUT) as src,connect() as db:
                load(db)
                check(verify_master(db)==base['master'],'identity')
                files=[p for p in read_manifest if '/year='+day[:4]+'/' in p]
                db.read_parquet(files,hive_partitioning=False).create_view('detail')
                result=patches(db,day,key,Path(folder),Path(src))
                save_new(Path(folder)/'回读.json',dict(policy=rule,day=day,package=key,**result))
                Path(folder).rename(dest)
        ref=dest/'回读.json'
        item=read(ref)
        check(item['policy']==rule and item['day']==day and item['package']==key
            and sha(dest/'逐键.parquet')==item['stats']['sha256'],'updated keys')
        refs[day]=sha(ref)
        totals.update(item['delta'])
        totals.update(managers=item['managers'],sec_rows=item['stats']['source'])
        print(day,item['delta'],flush=True)
    check(read(OUT/'范围.json')['program']==sha(SCRIPT),'program drift')
    save_new(CERT,dict(plan=sha(PLAN),snapshot=V,version=RULE,rule=rule,header=sha(cert),edits=refs,
          totals=dict(totals),applied=0,eligible=False,limits='只替换受影响的诊断。不同机构编号、申报差异及持仓归属待查。'))
    print(bound(scope),len(days),dict(totals))

if __name__=='__main__':
    with external_output_lock(M/'机构持仓编号校对.lock'):
        run()
