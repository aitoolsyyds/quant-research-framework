"""Read the actual SEC submissions ZIP. Preserve distinct historical filers and separate same-day leads from report matches."""
from pathlib import Path
from collections import defaultdict,Counter
from tempfile import TemporaryDirectory
from zipfile import ZipFile
import csv,json
from center import M,V,guard,check,read,sha,external_output_lock
from evidence import save_new
from governance import WORK,RULE,PLAN
from normalize import connect
from sec_snapshot import PACKAGE,RECEIPT
from asof_evidence import load_events
from fiscal_disclosures import SELECT
from research_gp_packages import REPORT as PACK,DEST as LOC,POLICY as BASE,VERSION,persist
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'未匹配申报'
REPORT=DEST/'历史原包实查.json'
POLICY=dict(BASE,目标='定位原先无精确申报的原因，先拆分登记日、表单、期末和申报主体。',
 范围='10018条原行。查当前主体在原SEC全包同日所有表单和同期间定期申报。对已有线索的其他主体另查申报号。',
 输入='冻结原始SEC submissions ZIP、第一阶段时钟、直接季包对账、未精确匹配的财报及其月末引用。',
 输出='定位到SEC文件、下标及主文档，每条输入的同日表单、期间差、是否早于首次引用、历史主体与其他疑点。',
 业务边界='不按近似日期拼接。表单同日、历史同名或其他主体同金额仅用于定位，日期更改不回填，非定期披露必须核对内容。无定位不等于无报表。',
 判断规则='候选类别按多主体、其他主体、同主体季包定期、同主体季包非定期、同主体无季包、同期间异日、其他依次分组。同时分列所有重叠线索。保留所有同日表单及同期间的定期申报，不按登记日猜测真实披露。',
 独立验收='以原始ZIP按主体读取所有相关成员，和第一阶段时钟双向比对定期申报号、期末与日期。原行及引用数不变。异常记录只限制相应用途。',
 完成条件='汇总与原始记录、SEC成员和引用数对账。保留身份、时钟与金额待核。')
KEYS=['accessionNumber','filingDate','reportDate','acceptanceDateTime','form','items','primaryDocument']
def collect(db,out):
    need=defaultdict(set);periods=defaultdict(set);other=defaultdict(set)
    for cik,d,r in db.execute("select cik,filed,reportperiod from gap").fetchall():
        need[cik].add(d);periods[cik].add(r)
    for cik,a in db.execute("select issuer,adsh from cand where via='DAY_ASSET_OTHER_CIK'").fetchall():other[cik].add(a)
    check(len(need)==2689 and len(other)==131,'主体清单')
    stats=Counter();missing=[]
    with ZipFile(PACKAGE) as z, out.open('x',encoding='utf-8',newline='') as f:
        writer=csv.writer(f);writer.writerow(['issuer','member','pos','accession','filed','period','stamp','form','items','document','periodic'])
        for cik in sorted(set(need)|set(other)):
            main='CIK'+cik+'.json'
            if main not in z.NameToInfo:
                check(cik not in need,'主档缺失');missing.append([cik,main]);continue
            obj=json.loads(z.read(main))
            check(int(obj['cik'])==int(cik),'主体不符')
            filings=obj['filings']
            members=[main]+[m['name'] for m in filings['files']]
            check(len(members)==len(set(members)),'重复成员')
            for name in members:
                if name not in z.NameToInfo:
                    missing.append([cik,name]);continue
                check(name.startswith('CIK'+cik),'历史主体错配')
                r=filings['recent'] if name==main else json.loads(z.read(name))
                stats['members']+=1
                n=len(r['form']);stats['examined']+=n
                check(all(len(r[k])==n for k in KEYS),'数组不齐')
                for i,day in enumerate(r['filingDate']):
                    form=r['form'][i]
                    if (day in need[cik] or (form in SELECT and r['reportDate'][i] in periods[cik])
                        or r['accessionNumber'][i] in other[cik]):
                        writer.writerow([cik,name,i,*[r[k][i] for k in KEYS],int(form in SELECT)])
                        stats['selected']+=1
    return dict(stats),missing
def diagnose(db,tmp):
    q=db.execute
    db.read_parquet(str(LOC/'输入与季包.parquet')).create_view('b')
    db.read_parquet(str(LOC/'申报定位.parquet')).create_view('cand')
    q("create temp table gap as select * from b where risk='NO_EXACT_LINK'")
    load_events(db)
    path=tmp/'original.csv'
    stats,missing=collect(db,path)
    q("""create temp table raw as select * from read_csv(?,header=true,all_varchar=true,nullstr='__NONE__',strict_mode=true)""",[str(path)])
    path.unlink()
    check(q("select count(*),count(distinct(issuer,member,pos)) from raw").fetchall()==[(stats['selected'],)*2],'原始定位')
    q("""create temp table edges as
       select g.idx,r.*,g.cik=r.issuer same_cik,g.filed=r.filed same_day,g.reportperiod=r.period same_end,
        r.filed::date-g.filed::date shift_days,try_cast(r.stamp as timestamptz) received,
        try_cast(r.stamp as timestamptz)>g.earliest after_first,
        try_cast(r.stamp as timestamptz)>g.first_used after_value,c.asset_check,c.gp_check,c.package,c.sub_line,c.via
       from gap g join raw r on g.cik=r.issuer and (g.filed=r.filed or (r.periodic='1' and g.reportperiod=r.period))
       left join cand c on g.idx=c.idx and r.accession=c.adsh and r.issuer=c.issuer
       union all select g.idx,r.*,false,g.filed=r.filed,g.reportperiod=r.period,r.filed::date-g.filed::date,
       try_cast(r.stamp as timestamptz),try_cast(r.stamp as timestamptz)>g.earliest,
       try_cast(r.stamp as timestamptz)>g.first_used,c.asset_check,c.gp_check,c.package,c.sub_line,c.via
       from gap g join cand c on g.idx=c.idx and c.via='DAY_ASSET_OTHER_CIK'
       join raw r on r.issuer=c.issuer and r.accession=c.adsh""")
    q("""create temp table sec_index as select g.idx,e.cik,e.member,e.ordinal,e.accession,e.form,e.filed,e.report_raw,e.raw_time
       from gap g join filing_events e on e.family='FISCAL' and e.cik=g.cik
       and (e.filed=g.filed or e.valid_from=g.reportperiod::date)""")
    q("""create temp table raw_index as select idx,issuer,member,pos,accession,form,filed,period,stamp from edges
       where same_cik and periodic='1'""")
    for a,b in [('raw_index','sec_index'),('sec_index','raw_index')]:
        check(not q(f'select * from {a} except all select * from {b} limit 1').fetchall(),'两套定期时钟差异')
    check(not q("select * from edges where same_cik and same_day and same_end and periodic='1' limit 1").fetchall(),'旧匹配重叠')
    q("""create temp table cases as with t as (
      select idx,countif(same_cik and same_day) all_day,countif(same_cik and same_day and periodic='1') per_day,
      countif(same_cik and same_end and periodic='1') other_day,
      countif(same_cik and same_day and form in ('8-K','8-K/A','6-K','6-K/A')) news,
      countif(same_cik and same_day and regexp_matches(form,'^(S-|F-|POS AM|424B)')) offer,
      countif(same_cik and same_day and via='DAY_CIK') sub_day,
      countif(same_cik and not same_day and via='DAY_CIK') sub_shift,
      countif(same_cik and same_day and periodic='1' and via='DAY_CIK') sub_periodic,
      countif(same_cik and same_day and via='DAY_CIK' and asset_check='EQUAL') sub_asset,
      countif(not same_cik) alternate,
      countif(same_cik and same_day and after_value) late_day,
      countif(same_cik and same_end and periodic='1' and after_value) late_period,
      countif(same_cik and same_end and periodic='1' and not after_value) before_period,
      countif(same_cik and same_end and periodic='1' and (received at time zone 'America/New_York')::date=g.filed::date) ny_day
      from edges e join (select idx,filed from gap) g using(idx) group by idx),
      data as(select g.*,t.* exclude(idx) from gap g left join t using(idx))
      select *,case when other_form>0 and other_issuer>0 then 'BOTH_ISSUERS'
       when other_issuer>0 then 'OTHER_ISSUER'
       when sub_shift>0 then 'FILING_DATE_CONFLICT'
       when sub_periodic>0 then 'PERIOD_REVIEW'
       when other_form>0 then 'OTHER_FORM'
       when per_day>0 then 'SAME_DAY_PERIODIC'
       when offer>0 and news>0 then 'OFFER_AND_NEWS'
       when offer>0 then 'OFFER' when news>0 then 'NEWS'
       when other_day>0 then 'OTHER_DATE' when all_day>0 then 'UNCLASSIFIED_DAY'
       else 'NO_LINK' end cause from data""")
    check(q("""select count(*),count(distinct idx),countif(used_count>0),sum(used_count),countif(eligible) from cases""").fetchall()
          ==[(10018,10018,6370,27645,0)],'覆盖')
    check(not q("""select idx from cases where coalesce(sub_day,0)+coalesce(sub_shift,0)!=other_form
             or coalesce(alternate,0)!=other_issuer limit 1""").fetchall(),'来源与申报主体核对')
    check(q("select idx from cases where cause='FILING_DATE_CONFLICT'").fetchall()==[(679557,)],'登记日冲突')
    check(q("""select count(*) from edges where idx in (1373653,1699453) and same_cik and
             accession='0001193125-19-077140' and via is null""").fetchall()==[(2,)],'共同申报错配')
    return stats,missing
def run():
    guard(OUT,5<<30);OUT.mkdir(parents=True,exist_ok=True)
    check(sha(PACK)=='0511fc47d2fb33314992583ce0da64831b0928583d8996fb5ea6c986fcb91d6b' and
        sha(RECEIPT)=='1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0','上游')
    pins={str(PACK):sha(PACK),str(PACKAGE):read(RECEIPT)['digest'],str(RECEIPT):sha(RECEIPT),
          **{str(LOC/k):h for k,h in read(PACK)['files'].items()}}
    check(all(sha(Path(k))==h for k,h in pins.items()),'原件变化')
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        stats,missing=diagnose(db,Path(tmp))
        files=persist(db,Path(tmp),[('全部线索','edges','idx,issuer,accession,member,pos'),('逐行分类','cases','idx')])
        groups=[list(x) for x in db.execute("""select cause,count(*),countif(used_count>0),sum(used_count),
         countif(used_count>0 and sub_asset>0) from cases group by 1 order by 1""").fetchall()]
        doc=dict(snapshot=V,program=sha(SCRIPT),manual=VERSION,plan=sha(PLAN),version=RULE,policy=POLICY,source=pins,files=files,
          archive=stats,missing=missing,supersedes='ad365ce74f23f4851e60cc32bc00c82174037b11872ff37cb13342549ef94a5c',
          revision='共同申报必须核对主体。季包登记日与原始SEC索引不同单列，不并入其他表单。',columns=['group','rows','finite_sources','uses','same_day_asset'],stats=groups,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==v for k,v in files.items()),'原件重跑')
        print(REPORT,sha(REPORT),groups,stats,len(missing))
if __name__=='__main__':
    with external_output_lock(M/'财报可见时钟.lock'):run()
