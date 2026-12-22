"""Dual-sided, package-local comparisons, with no implicit filing or identifier selection."""
from datetime import date,timedelta
from calendar import monthrange
from pathlib import Path
import re
import sys
import tempfile

from center import V,M,guard,check,sha,read,external_output_lock
from evidence import save_new,acquisition
from form13_index import OUT as INDEX,ROOT,verify,binding,receipt
from governance import WORK,PLAN,RULE
from holding_identity import OUT as MASTER
from normalize import connect
from quote_check import checked_manifest

SCRIPT=Path(__file__)
OUT=WORK/'机构持仓逐键'/sha(SCRIPT)[:16]
RULES={
'目标':'按同一管理人、季度、标识和单位把 D010 与 SEC 披露双向对照。独立统计每侧行数，不授予用途资格。',
'范围':'所有 D010 报告日，逐个申报包保存首个完整申报窗口内的试比结果。其他时间申报、修订及额外月份单列核查。',
'业务边界':'每份报告期用下一天所在的发布包。报告日、申报日、接收和供应商可见分别处理。仅限包内观察，修订链另查。',
'输入':'D010 冻结分区，D002 核验后的管理人和 CUSIP 候选，SEC 原表七表及完整性回读。',
'输出':'逐键诊断、无对应申报人、申报版本疑点、仅在单侧的键、原始行数及数值差额。通过申报号复查原件。',
'判断规则':'使用 CIK、报告日、可唯一指向证券候选的 CUSIP。区分 Put、Call、PRN、SH。不得以金额相同选键。多类别、多申报和修订不选优。',
'核验依据':'SEC 原表、字段说明和 13F 日期单位，D010 金额百万美元和数量千单位，D002 当前映射仅为候选。',
'容差':'以整数美元和原数量比较，容许半个显示精度的闭区间。单位或标识不明不试比。通过仅指显示区间相交。',
'异常分类':'缺申报、单侧键、标识多解、类别不明、修订、合报、保密、内部汇总差异、单位、取整边界及越界分开保存。',
'修复方法':'逐申报号核实原件、其他管理人、合报范围、历史有效 CUSIP、份额类别、修订及单位，再追踪两个汇总方向。',
'修复边界':'不将 NT 当作零持仓、不把 13F 原件等同真实交易、不用汇总或数值匹配倒推原值。',
'关联影响':'Q03、Q14、Q16、Q19、Q21、Q22。跨包修订和缺失调查仍须关联所有后续报告。',
'独立验收':'两侧原始分母与持久化结果核对，逐键回查金额和数量，原件核对抽样及冲突样本。未完成独立复查不进入正式库。',
'失败恢复':'只复用摘要匹配的独立发布包，已写但未完成的暂存不进已核范围。同一份申报仅在一个包中作为主窗口证据。',
'完成条件':'每侧行数对齐，所有报告日与公开窗口差异可追溯。版本、历史身份和可用时间另验。',
'持续维护':'SEC 新包、申报修订、供应商或程序变化时保留历史版本，对受影响日期重验。'}

def window(key):
    if match:=re.fullmatch(r'(\d{4})q([1-4])',key):
        year,month=int(match[1]),3*int(match[2])
        return date(year,month-2,1),date(year,month,monthrange(year,month)[1])
    def day(s):
        return date(int(s[-4:]),'jan feb mar apr may jun jul aug sep oct nov dec'.split().index(s[2:5])+1,int(s[:2]))
    start,end=key.split('-')
    return day(start),day(end)

def verify_master(db):
    ref=MASTER/'身份核对.json'
    source=MASTER/'主档'
    cfg=read(ref)
    check(cfg['plan']==sha(PLAN) and cfg['snapshot']==V and cfg['version']==RULE and
          cfg['master']==sha(source/'清单.json'),'identity policy drift')
    for file,digest in read(source/'清单.json')['files'].items():
        check(sha(source/file)==digest,'master drift')
        db.read_parquet(str(source/file),hive_partitioning=False).create_view(Path(file).stem)
    return sha(ref)

def prepare(db,path,day):
    db.read_parquet(str(path/'报告.parquet'),hive_partitioning=False).create_view('reports',replace=True)
    db.read_parquet(str(path/'INFOTABLE.parquet'),hive_partitioning=False).create_view('info',replace=True)
    db.execute("""create temp table filings as select r.*,m.investorid,
      count(*) over(partition by r.cik) filings_here
      from reports r left join managers m using(cik) where report_day=?""",[day])
    db.execute("""create temp table source_keys as
      with positions as (
        select accession_number,f.investorid,i.cusip,i.titleofclass,i.othermanager as other_mgr,
          i.sshprnamttype,i.putcall,try_cast(i.value as decimal(30,0)) * f.usd_factor as dollars,
          try_cast(i.sshprnamt as decimal(30,0)) as quantity,
          case when i.putcall in ('Put','Call') and i.sshprnamttype='SH' then upper(i.putcall)
               when i.putcall='' and i.sshprnamttype in ('SH','PRN') then i.sshprnamttype
               else 'REVIEW' end family,
          c.ticker,c.permaticker
          from info i join filings f using(accession_number)
          left join cusip_index c on i.cusip=c.cusip and c.multiplicity=1 and c.check_digit_ok)
      select accession_number,investorid,ticker,permaticker,cusip,family,count(*) source_lines,
        count(distinct titleofclass) class_count,sum(dollars) sec_cash,sum(quantity) sec_units,
        count(*) filter(other_mgr<>'') shared_lines,
        count(*) over(partition by investorid,ticker,family) source_groups
        from positions group by 1,2,3,4,5,6""")
    db.execute("""create temp table vendor as
        with base as (select h.ticker,investorid,h.securitytype,
         (h.value::decimal(22,1)*1000000)::decimal(30,0) vendor_cash,
         (h.units::decimal(22,1)*1000)::decimal(30,0) vendor_units,
         case h.securitytype when 'PUT' then 'PUT' when 'CLL' then 'CALL' when 'DBT' then 'PRN'
           when 'UND' then 'UNCLASSIFIED' when 'SHR' then 'SH' when 'FND' then 'SH'
           when 'WNT' then 'SH' when 'PRF' then 'SH' else 'UNCLASSIFIED' end family,
         s.usable_as_hint from holdings h left join sec_index s using(ticker)
         where h.date=?)
        select *,count(*) over(partition by investorid,ticker,family) vendor_groups from base""",[day.isoformat()])

def compare(db,tmp):
    file=tmp/'逐键.parquet'
    db.execute("""copy (with pairs as (
      select coalesce(s.investorid,v.investorid) investorid,coalesce(s.ticker,v.ticker) ticker,
        coalesce(s.family,v.family) family,s.accession_number,s.cusip,s.permaticker,v.securitytype,
        s.source_lines,s.class_count,s.shared_lines,s.source_groups,s.sec_cash,s.sec_units,
        v.vendor_groups,v.vendor_cash,v.vendor_units,v.usable_as_hint
      from source_keys s full join vendor v on s.investorid=v.investorid and s.ticker=v.ticker
       and s.family=v.family and s.source_groups=1 and v.vendor_groups=1),
      matched as (
      select p.*,a.filings_here,a.submissiontype,a.sum_check,a.isconfidentialomitted,a.reporttype,a.filed,
        sec_cash-vendor_cash cash_delta,sec_units-vendor_units unit_delta,
        case when p.investorid is null then 'SEC_UNKNOWN_MANAGER'
         when p.ticker is null then 'SEC_UNKNOWN_CUSIP'
         when family in ('REVIEW','UNCLASSIFIED') then 'TYPE_REVIEW'
         when source_groups>1 then 'SEC_MULTIPLE'
         when vendor_groups>1 then 'VENDOR_MULTIPLE'
         when source_lines is null then case when coalesce(usable_as_hint,0)=0 then 'VENDOR_NO_IDENTIFIER'
          when exists(select 1 from filings f where p.investorid=f.investorid) then 'VENDOR_ONLY_KEY'
          else 'VENDOR_NO_FILING' end
         when securitytype is null then 'SEC_ONLY_KEY'
         when a.filings_here<>1 or a.submissiontype<>'13F-HR' or a.isamendment='Y'
            or a.amendmenttype<>'' then 'CHECK_VERSION'
         when a.report_day is distinct from a.cover_day or a.filed is null or a.filed<a.report_day then 'CHECK_DATE'
         when a.sum_check<>'SUM_MATCH' then 'CHECK_SUM'
         when a.isconfidentialomitted='Y' then 'CONFIDENTIAL'
         when a.reporttype<>'13F HOLDINGS REPORT' or shared_lines>0 then 'OTHER_MANAGER'
         when class_count<>1 then 'CLASS_REVIEW'
         when sec_cash is null or sec_units is null or vendor_units is null or vendor_cash is null then 'NUMBER_REVIEW'
         when abs(cash_delta)>50000 and abs(unit_delta)>50 then 'BOTH_OUTSIDE'
         when abs(cash_delta)>50000 then 'VALUE_OUTSIDE'
         when abs(unit_delta)>50 then 'UNITS_OUTSIDE'
         when abs(cash_delta)=50000 or abs(unit_delta)=50 then 'ON_EDGE'
         else 'WITHIN_DISPLAY' end diagnostic
        from pairs p left join filings a using(accession_number))
        select * from matched) to ? (format parquet,compression zstd)""",[str(file)])
    db.read_parquet(str(file),hive_partitioning=False).create_view('output')
    totals=db.sql("""select count(*),count(securitytype),count(accession_number),sum(source_lines),
      count(*) filter(securitytype is not null and accession_number is not null)
      from output""").fetchall()[0]
    sec=db.sql('select count(*) from info join filings using(accession_number)').fetchall()[0][0]
    vendor=db.sql('select count(*) from vendor').fetchall()[0][0]
    groups=db.sql('select count(*) from source_keys').fetchall()[0][0]
    check(totals==(groups+vendor-totals[-1],vendor,groups,sec,totals[-1]) and min(vendor,sec)>0,'row conservation')
    check(db.sql("""select count(*) from (
        select investorid,ticker,securitytype,vendor_cash,vendor_units from vendor except all
        select investorid,ticker,securitytype,vendor_cash,vendor_units from output where securitytype is not null
        )""").fetchall()==[(0,)],'vendor delta')
    check(db.sql("""select count(*) from (
        select accession_number,cusip,family,source_lines,sec_cash,sec_units from source_keys except all
        select accession_number,cusip,family,source_lines,sec_cash,sec_units from output where accession_number is not null
        )""").fetchall()==[(0,)],'source delta')
    status={k:dict(output=n,vendor=v,source=int(s or 0)) for k,n,v,s in
            db.sql('select diagnostic,count(*),count(securitytype),sum(source_lines) from output group by 1').fetchall()}
    check(sum(r['vendor'] for r in status.values())==vendor and sum(r['source'] for r in status.values())==sec,'diagnostic totals')
    return dict(sha256=sha(file),vendor=vendor,source=sec,groups=groups,paired=totals[-1],status=status)

def run(selected):
    guard(OUT,8<<30)
    cfg=binding()
    check(read(INDEX/'规则与范围.json')==cfg and len(RULES)==16,'inputs')
    src=acquisition()['tables']
    parts=checked_manifest('holdings',src)
    with connect() as db:
        identity=verify_master(db)
        db.read_parquet(list(parts),hive_partitioning=False).create_view('holdings')
        dates=dict(db.sql('select date::date,count(*) from holdings group by 1 order by 1').fetchall())
    check(sum(dates.values())==src['holdings']['rows'],'all vendor rows')
    jobs={}
    for day,count in dates.items():
        keys=[key for key in cfg['packages'] if window(key)[0]<=day+timedelta(days=1)<=window(key)[1]]
        check(len(keys)<=1,'ambiguous window')
        jobs[day.isoformat()]=dict(package=keys[0] if keys else None,rows=count)
    OUT.mkdir(parents=True,exist_ok=True)
    rule=save_new(OUT/'规则与范围.json',dict(program=sha(SCRIPT),plan=sha(PLAN),rule=RULES,version=RULE,
          snapshot=V,identity=identity,source=src['holdings'],index=sha(INDEX/'规则与范围.json'),schedule=jobs))
    check(not selected or set(selected)<={j['package'] for j in jobs.values()},'unknown package')
    done=0
    for ds,j in reversed(jobs.items()):
        key=j['package']
        if not key or (selected and key not in selected):
            continue
        folder=INDEX/key
        final=OUT/ds
        ref=folder/'原表回读.json'
        if not ref.exists():
            check(not selected and not final.exists(),'missing package')
            continue
        meta=receipt(ROOT/(key+'.zip'),cfg['packages'][key])
        verify(key,sha(INDEX/'规则与范围.json'),meta['sha256'])
        if not final.exists():
            guard(OUT,6<<30)
            with tempfile.TemporaryDirectory(dir=OUT) as tmp,connect() as db:
                temp=Path(tmp)
                check(verify_master(db)==identity,'master update')
                db.read_parquet([k for k in parts if 'year='+ds[:4]+'/' in k],hive_partitioning=False).create_view('holdings')
                prepare(db,folder,date.fromisoformat(ds))
                summary=compare(db,temp)
                check(summary['vendor']==j['rows'] and sha(SCRIPT)==read(OUT/'规则与范围.json')['program'],'scope drift')
                save_new(temp/'比对.json',dict(day=ds,source=sha(ref),policy=rule,stats=summary))
                temp.rename(final)
        record=read(final/'比对.json')
        check(record['policy']==rule and record['source']==sha(ref) and record['day']==ds and
             record['stats']['sha256']==sha(final/'逐键.parquet') and record['stats']['vendor']==j['rows'],'match receipt')
        stats=record['stats']
        print(ds,stats['vendor'],stats['source'],stats['paired'],stats['status'].get('WITHIN_DISPLAY'),flush=True)
        done+=1
    print('processed',done,'of',len(jobs),'no package',[ds for ds,j in jobs.items() if not j['package']])

if __name__=='__main__':
    with external_output_lock(M/'机构持仓逐键.lock'):
        run(sys.argv[1:])
