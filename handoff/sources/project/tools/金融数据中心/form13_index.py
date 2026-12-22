"""Build independently replayable filing and position indexes for each SEC publication."""
import csv
import io
from pathlib import Path
import tempfile
import zipfile

from center import M,V,check,external_output_lock,guard,read,sha
from evidence import save_new
from form13_sources import ROOT,CATALOG,GUIDE,index,receipt
from governance import WORK,PLAN,RULE
from normalize import connect

SCRIPT=Path(__file__)
OUT=WORK/'机构申报原表'/sha(SCRIPT)[:16]
POLICY={
'目标':'复核 13F 原表、修订、报告日、申报日、统计总行及对价单位，保留异常与原始物理来源。',
'范围':'SEC 实际目录的所有公开包及七张 TSV，含 HR、NT、修订、保密省略和其他管理人。',
'业务边界':'公布批次、报告期和首次知悉日期分别保留。NT 可能由其他管理人报送，不能推断零持仓。管理人名单不等于应报池。',
'输入':'SEC 目录及字段说明、逐个原始 ZIP、七表标题、CRC、存档摘要。',
'输出':'来源文件、行数、主键、孤儿、日期、申报头、持仓明细和原始汇总的可重验映射。',
'判断规则':'同申报号内核对明细计数与原始金额合计。保留修订、保密、空值和类别。按申报日期选报告单位，禁止按报告期更换单位。',
'核验依据':'SEC Form 13F Data Sets 说明及 Form 13F FAQ 36，原提取件和原申报同一披露体系。',
'容差':'ZIP 和解析计数、整数量值零误差，日期不截断。未能解释的差异分开统计。',
'异常分类':'解析或字段变化暂停该包。未配对、披露异常、修订和数值不一致保留，不用缺数当零。',
'修复方法':'定位申报号，回读原始封面和 XML 证券列表及修订链，重新检查机构、证券、日期、数量和合计。',
'修复边界':'禁止按总额配平、自动以最后一份申报替代或把新持仓修订重复计入。',
'关联影响':'Q03、Q14、Q16、Q19、Q21、Q22，申报索引与后续双向汇总对照。',
'独立验收':'按原始物理行与 Parquet 回读核对，Python CSV 流另算每个申报号的行数、金额和数量并与 SQL 对账。',
'失败恢复':'仅复用相同目录、手册、程序、包和产物绑定。按包原子落盘，保留未有包与失败状态。',
'完成条件':'全部包有原件、核位和独立对账。结构核实仍需历史身份、报告覆盖与真实接受时间，不授予正式资格。',
'持续维护':'表头、披露区间、字段、版本或单位规则变化时重新绑定。原件不覆盖。'}
FIELDS={
 'SUBMISSION':'FILING_DATE SUBMISSIONTYPE CIK PERIODOFREPORT',
 'COVERPAGE':'REPORTCALENDARORQUARTER ISAMENDMENT AMENDMENTNO AMENDMENTTYPE FILINGMANAGER_NAME REPORTTYPE FORM13FFILENUMBER',
 'SUMMARYPAGE':'OTHERINCLUDEDMANAGERSCOUNT TABLEENTRYTOTAL TABLEVALUETOTAL ISCONFIDENTIALOMITTED',
 'OTHERMANAGER':'OTHERMANAGER_SK CIK FORM13FFILENUMBER NAME',
 'OTHERMANAGER2':'SEQUENCENUMBER CIK FORM13FFILENUMBER NAME',
 'SIGNATURE':'SIGNATUREDATE',
 'INFOTABLE':'INFOTABLE_SK NAMEOFISSUER TITLEOFCLASS CUSIP FIGI VALUE SSHPRNAMT SSHPRNAMTTYPE PUTCALL INVESTMENTDISCRETION OTHERMANAGER VOTING_AUTH_SOLE VOTING_AUTH_SHARED VOTING_AUTH_NONE'}

def binding():
    catalog=read(ROOT/'目录.json')
    check(catalog['catalog']==receipt(ROOT/'directory.html',CATALOG)['sha256'] and
          catalog['guide']==receipt(ROOT/'guide.pdf',GUIDE)['sha256'] and catalog['urls']==index(),'SEC metadata')
    return dict(rule=POLICY,version=RULE,plan=sha(PLAN),snapshot=V,program=sha(SCRIPT),catalog=sha(ROOT/'目录.json'),
        source='https://www.sec.gov/rules-regulations/staff-guidance/frequently-asked-questions-about-form-13f',
        layout=FIELDS,packages=catalog['urls'])

def project(db,folder,z,t,meta):
    cols=['ACCESSION_NUMBER',*FIELDS[t].split()]
    source=folder/(t+'.tsv')
    dest=folder/(t+'.parquet')
    check(set(cols)<=set(meta['header']),'columns '+t)
    lines=0
    last=b''
    with z.open(meta['member']) as f,source.open('xb') as out:
        while chunk:=f.read(1<<20):
            lines+=chunk.count(b'\n')
            out.write(chunk)
            last=chunk[-1:]
    count=lines+int(last!=b'\n')-1
    check(source.stat().st_size==meta['length'],'unzip length')
    desc=','.join("'"+col+"':'VARCHAR'" for col in meta['header'])
    q="""copy (select """+','.join(cols)+""" from read_csv(?,header=true,delim='\\t',auto_detect=false,quote='"',
      escape='"',strict_mode=true,nullstr='__FC_NO_NULL_7231__',columns={"""+desc+"""})) to ?
      (format parquet,compression zstd)"""
    db.execute(q,[str(source),str(dest)])
    db.read_parquet(str(dest),hive_partitioning=False).create_view(t,replace=True)
    n=db.sql('select count(*) from '+t).fetchall()[0][0]
    check(n==count,'physical rows '+t)
    stats=dict(rows=n,sha256=sha(dest))
    if t!='SUBMISSION':
        stats['orphans']=db.sql(f'select count(*) from {t} anti join submission using(accession_number)').fetchall()[0][0]
    if t!='SIGNATURE':
        key='accession_number'+(','+cols[1] if t in ('INFOTABLE','OTHERMANAGER','OTHERMANAGER2') else '')
        stats['excess']=db.sql(f'select count(*)-count(distinct ({key})) from {t}').fetchall()[0][0]
    if t in ('SUBMISSION','COVERPAGE','SUMMARYPAGE'):
        check(not stats['excess'],'ambiguous SEC header '+t)
    source.unlink()
    return stats

def compare_lines(db,z,member):
    totals={}
    n=0
    with z.open(member) as f:
        it=csv.reader(io.TextIOWrapper(f,encoding='utf-8-sig',newline=''),delimiter='\t',strict=True)
        header=next(it)
        indexes=[header.index(c) for c in ('ACCESSION_NUMBER','VALUE','SSHPRNAMT')]
        for row in it:
            check(len(row)==len(header),'CSV width')
            acc,amount,size=(row[i] for i in indexes)
            counter=totals.setdefault(acc,[0,0,0,0])
            counter[0]+=1
            if amount.isascii() and amount.isdigit() and size.isascii() and size.isdigit():
                counter[1]+=int(amount)
                counter[2]+=int(size)
            else:
                counter[3]+=1
            n+=1
    db.execute("""create or replace temp table actual as with normalized as (
        select accession_number,value as cash,sshprnamt as qty,
        regexp_full_match(value,'[0-9]+') and regexp_full_match(sshprnamt,'[0-9]+') usable
        from infotable)
        select accession_number,count(*) positions,sum(if(usable,try_cast(cash as hugeint),0)) raw_value,
        sum(if(usable,try_cast(qty as hugeint),0)) raw_units,count(*) filter(not usable) invalid
        from normalized group by accession_number""")
    sql={k:list(v) for k,*v in db.sql('select * from actual').fetchall()}
    check(totals==sql and sum(a[0] for a in totals.values())==n,'13F original mismatch')
    return n

def reports(db,folder):
    path=folder/'报告.parquet'
    db.execute("""create or replace temp table reports as with report as (
        select s.accession_number,s.cik,s.submissiontype,
          try_strptime(s.periodofreport,'%d-%b-%Y')::date as report_day,
          try_strptime(s.filing_date,'%d-%b-%Y')::date as filed,
          try_strptime(c.reportcalendarorquarter,'%d-%b-%Y')::date as cover_day,
          c.amendmentno,c.amendmenttype,c.isamendment,c.reporttype,c.form13ffilenumber,
          c.filingmanager_name,p.isconfidentialomitted,
          case when regexp_full_match(p.tableentrytotal,'[0-9]+') then p.tableentrytotal::bigint end declared_count,
          case when regexp_full_match(p.tablevaluetotal,'[0-9]+') then p.tablevaluetotal::decimal(38,0) end declared_value,
          a.positions,a.raw_value::decimal(38,0) raw_value,a.raw_units::decimal(38,0) raw_units,
          a.invalid,p.accession_number is not null has_summary
          from submission s left join coverpage c using(accession_number)
            left join summarypage p using(accession_number) left join actual a using(accession_number))
        select *,case when filed<date '2023-01-03' then 1000 when filed>=date '2023-01-03' then 1 end usd_factor,
          case when starts_with(submissiontype,'13F-NT') then
                if(positions is null and not has_summary,'NOTICE','NOTICE_WITH_DATA')
               when not starts_with(submissiontype,'13F-HR') then 'OTHER_FORM'
               when not has_summary or declared_count is null or declared_value is null then 'MISSING_SUMMARY'
               when positions is null then if(declared_count=0 and declared_value=0,'ZERO_DECLARED','MISSING_LINES')
               when invalid>0 then 'NON_INTEGER'
               when positions<>declared_count then 'COUNT_CONFLICT'
               when raw_value<>declared_value then 'VALUE_CONFLICT'
               else 'SUM_MATCH' end as sum_check from report""")
    db.execute('copy reports to ? (format parquet,compression zstd)',[str(path)])
    check(db.execute('select typeof(declared_value), typeof(raw_value), typeof(raw_units) from read_parquet(?) limit 1',
                     [str(path)]).fetchone()==('DECIMAL(38,0)',)*3,'exact integer storage')
    for query in ('select * from reports except all select * from read_parquet(?)',
                  'select * from read_parquet(?) except all select * from reports'):
        check(not db.execute('select 1 from ('+query+') limit 1',[str(path)]).fetchall(),'report readback')
    groups=dict(db.sql('select sum_check,count(*) from reports group by 1').fetchall())
    row=db.sql("""select count(*),min(filed)::varchar,max(filed)::varchar,min(report_day)::varchar,max(report_day)::varchar,
      count(*) filter(filed is null or report_day is null or filed<report_day or report_day is distinct from cover_day),
      count(*) filter(isconfidentialomitted='Y'),count(*) filter(ends_with(submissiontype,'/A')),
      count(*) filter(amendmenttype='NEW HOLDINGS'),count(*) filter(amendmenttype='RESTATEMENT'),
      count(*) filter(usd_factor=1000),count(*) filter(usd_factor=1),count(*) filter(usd_factor is null),
      count(*) filter((ends_with(submissiontype,'/A'))<>(isamendment='Y')),
      count(*) filter(report_day<date '2023-01-03' and usd_factor=1)
      from reports""").fetchall()[0]
    stats=dict(zip('rows first last min_period max_period timing_check confidential amended additions restated thousands dollars scale_unknown amendment_flag_conflict prior_period_in_dollars'.split(),row,strict=True))
    return dict(sha256=sha(path),stats=stats,results=groups)

def verify(q,policy,source):
    folder=OUT/q
    report=read(folder/'原表回读.json')
    check(report['policy']==policy and report['archive']==source and report['name']==q and
          report['acquisition']==sha(ROOT/(q+'.zip.json')),'index policy')
    check(set(report['tables'])==set(FIELDS) and all(sha(folder/(k+'.parquet'))==v['sha256']
          for k,v in report['tables'].items()) and report['reports']['sha256']==sha(folder/'报告.parquet'),'13F cache')
    return report

def run():
    guard(OUT,6<<30)
    OUT.mkdir(parents=True,exist_ok=True)
    cfg=binding()
    policy=save_new(OUT/'规则与范围.json',cfg)
    verified={}
    for name,url in cfg['packages'].items():
        path=ROOT/(name+'.zip')
        if not path.exists() or not path.with_suffix('.zip.json').exists():
            continue
        record=receipt(path,url)
        target=OUT/name
        if not target.exists():
            guard(target,4<<30)
            check(set(record['tables'])==set(FIELDS),'new table')
            with tempfile.TemporaryDirectory(dir=OUT) as tmp,zipfile.ZipFile(path) as z,connect() as db:
                folder=Path(tmp)
                stats={k:project(db,folder,z,k,record['tables'][k]) for k in FIELDS}
                check(compare_lines(db,z,record['tables']['INFOTABLE']['member'])==stats['INFOTABLE']['rows'],'line count')
                totals=reports(db,folder)
                check(sum(totals['results'].values())==stats['SUBMISSION']['rows'],'submission count')
                check(sha(path)==record['sha256'] and cfg['program']==sha(SCRIPT),'source changed')
                save_new(folder/'原表回读.json',dict(policy=policy,name=name,archive=record['sha256'],
                    acquisition=sha(path.with_suffix('.zip.json')),tables=stats,reports=totals))
                folder.rename(target)
                print(name,stats['INFOTABLE']['rows'],totals['results'],flush=True)
        verify(name,policy,record['sha256'])
        verified[name]=sha(target/'原表回读.json')
    print('covered',len(verified),'/',len(cfg['packages']))
    if set(verified)==set(cfg['packages']):
        save_new(OUT/'原表总清单.json',dict(policy=policy,files=verified))

if __name__=='__main__':
    with external_output_lock(M/'机构持仓索引.lock'):
        run()
