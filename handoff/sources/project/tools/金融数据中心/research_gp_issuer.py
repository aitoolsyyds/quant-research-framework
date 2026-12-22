"""Separate legal-issuer changes from calendar differences; preserve the original unlinked set."""
from pathlib import Path
from tempfile import TemporaryDirectory
from center import M,O,V,guard,check,read,sha,external_output_lock
from evidence import save_new
from governance import WORK,RULE,PLAN
from normalize import connect
from asof_evidence import load_events,CLOCK
from research_gp_package_check import REPORT as PROOF,LOC,BATCH,VERSION,POLICY as BASE
from research_gp_packages import persist
from research_span import MASTER
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'跨主体候选'
REPORT=DEST/'时钟与主体.json'
POLICY=dict(BASE,目标='按原始报告期核对跨公司申报，并追查旧全包完全未匹配的输入。只定位，不拼接不同主体。',
 范围='原10018条中有其他申报主体或无申报线索的全部原行。分开已出值和其他依赖，按永久证券号核对名册。',
 判断规则='同币种同非零合并资产，区分原始登记日、实际报告期、季包归一化日期和比较列。不同申报号、同日多份、迟到和共同主体均保留。现行行业只用于安排核验。',
 输入='SEC季包资产与定期申报原始日期、全部同日申报、永久号与证券名册、历史依赖和冻结核验结果。',
 输出='各个主体与日期证据、申报和原行，按唯一原行分组的待核原因。不同主体不自动获得历史研究资格。',
 独立验收='回查原先跨主体索引，逐行比对申报号。对未定位的候选用实际报告期与季包日期分别核验。期间相同的未来披露不得回填。',
 业务边界='相同名称、日期、金额和股票代码均无法单独证明会计主体连续。未查到线索不表示数值错误或公司未申报。',
 完成条件='全部既有目标及新候选按行可追溯，证据冲突留存。未改变原始数据和正式资格。')
def run():
    guard(OUT,4<<30);OUT.mkdir(parents=True,exist_ok=True)
    h='ee4ae05f415057c0c62126d5977b8488d110e2ed61a27fc9ad677a56aad3d28a'
    check(sha(PROOF)==h,'前置核验')
    tk=O/'02_标准化数据/tickers'/V/'data.parquet'
    pins={str(PROOF):h,str(tk):'951602af0f8b358005817a7f562b057c489ee9c13f0910fae9c3ded897938063',
        str(MASTER):'2690def0a70b0affd344cb4b38f5f5eba40f577b3bfee41253ffc0ae95fb63db',
        str(CLOCK/'全量时序.json'):'04e690e131727c70827fb62fb7fd36d1100b7fed836f92e19f03ee36d6b49e39'}
    paths=read(PROOF)['source']
    for k,v in paths.items():
        if k.endswith(('/hits.parquet','/filers.parquet')):pins[k]=v
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        for name,p in [('gap',LOC/'逐行分类.parquet'),('e',LOC/'全部线索.parquet'),('c',BATCH/'申报定位.parquet')]:
            pins[str(p)]=paths[str(p)];db.read_parquet(str(p)).create_view(name)
        check(all(sha(Path(k))==v for k,v in pins.items()),'证据变更')
        db.read_parquet(str(MASTER)).create_view('master')
        db.read_parquet(str(tk)).create_view('tk')
        for name,file in [('filers','filers.parquet'),('nums','hits.parquet')]:
            db.read_parquet(sorted(k for k in pins if k.endswith('/'+file)),filename=True).create_view(name)
        load_events(db)
        q=db.execute
        q("""create temp table focus as select g.*,t.name,t.industry,t.siccode,m.lo,m.hi,m.first_symbol,
          m.venue,m.retired from gap g join master m on m.security_id=g.security_id and g.cik=m.cik
          join tk t on t.permaticker=m.permaticker and t."table"='fundamentals'
          where g.cause in ('NO_LINK','OTHER_ISSUER','BOTH_ISSUERS')""")
        check(q("select count(*),count(distinct idx),countif(used_count>0),countif(cause='NO_LINK') from focus").fetchall()==[(2161,2161,1841,402)],'分母')
        q("""create temp table hits as select g.idx,g.cik,g.filed,g.reportperiod,g.first_used,g.earliest,g.cause,g.ticker,g.used_count,
          s.adsh,s.form,s.nciks,s.aciks,s.sub_line,lpad(s.cik,10,'0') issuer,s.period,s.filed sub_day,n.ddate,n.num_line,
          regexp_extract(s.filename,'/([0-9]{4}q[1-4])/filers.parquet$',1) package,n.version,n.value,n.uom
          from focus g join nums n on n.uom=g.currency and n.tag='Assets' and n.qtrs='0' and n.coreg='' and n.segments=''
          and split_part(n.version,'/',1) in ('us-gaap','ifrs') and try_cast(n.value as decimal(38,4))=try_cast(g.assets as decimal(38,4))
          join filers s on s.adsh=n.adsh and regexp_extract(n.filename,'/([0-9]{4}q[1-4])/hits.parquet$',1)=regexp_extract(s.filename,'/([0-9]{4}q[1-4])/filers.parquet$',1)
          where g.assets not in ('','0') and ((g.cause='NO_LINK' and (n.ddate=replace(g.reportperiod,'-','')
          or (n.ddate=s.period and s.filed=replace(g.filed,'-','')))) or (g.cause!='NO_LINK' and n.ddate=s.period and
          s.filed=replace(g.filed,'-','') and lpad(s.cik,10,'0')!=g.cik and s.period=replace(g.reportperiod,'-','')))""")
        for a,b in [("select distinct idx,issuer,adsh from hits where cause!='NO_LINK'","select idx,issuer,adsh from c where via='DAY_ASSET_OTHER_CIK'")]:
            for l,r in [(a,b),(b,a)]:check(not q(l+' except all '+r+' limit 1').fetchall(),'旧候选回放')
        q("""create temp table link as with a as (
          select h.*,coalesce(x.member,e.member) member,coalesce(x.ordinal,e.pos) row_index,
          coalesce(x.received_from,e.received) received,coalesce(x.report_raw,e.period) raw_period,
          coalesce(x.filed,e.filed) raw_day,x.clock_conflict,x.amended,x.subjects,c.gp_check,
          h.cik!=h.issuer other_id,h.ddate!=h.period comparative
          from hits h left join filing_events x on x.family='FISCAL' and x.accession=h.adsh and x.cik=h.issuer
          left join e on h.idx=e.idx and h.issuer=e.issuer and h.adsh=e.accession
          left join c on c.idx=h.idx and c.adsh=h.adsh)
          select *,raw_day=filed and raw_period=reportperiod and not comparative exact_dates,
          received<=first_used before_use,received<=earliest before_any,
          nciks!='1' or subjects>1 joint, false eligible from a""")
        q("""create temp table resolution as with counts as (
           select idx,count(distinct adsh) filings,count(distinct issuer) issuers_found,
             count(distinct adsh) filter(exact_dates and before_use) exact_early,
             count(distinct adsh) filter(exact_dates and before_use and other_id) different_early,
             countif(received>first_used) late,countif(comparative) comparatives,
             countif(joint) joint_count,countif(gp_check='EQUAL') direct_gp
           from link group by idx)
           select f.*,c.* exclude(idx),case when c.idx is null then 'NO_ASSET_LINK'
             when used_count=0 then 'OTHER_BRANCH'
             when exact_early>1 then 'MULTIPLE_EXACT'
             when exact_early=1 and different_early=1 then 'OTHER_ID_EXACT_DATES'
             when exact_early=1 then 'SAME_ID_REVIEW'
             when late>0 then 'TIME_REVIEW' else 'DATE_OR_FORM' end category
           from focus f left join counts c using(idx)""")
        check(q("select count(*),count(distinct idx),countif(eligible) from resolution").fetchall()==[(2161,2161,0)],'全体')
        stats=[list(r) for r in q("""select cause='NO_LINK',category,count(*),countif(used_count>0),sum(used_count),
            countif(used_count>0 and industry like 'Banks%'),countif(used_count>0 and joint_count>0)
            from resolution group by 1,2 order by 1,2""").fetchall()]
        files=persist(db,Path(tmp),[('申报候选','link','idx,issuer,adsh,num_line'),('身份核查','resolution','idx')])
        doc=dict(snapshot=V,version=RULE,manual=VERSION,program=sha(SCRIPT),plan=sha(PLAN),policy=POLICY,source=pins,files=files,
         columns=['no_link','category','rows','used','uses','bank_used','joint_used'],stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==v for k,v in files.items()),'读回')
        print(REPORT,save_new(REPORT,doc),stats)
if __name__=='__main__':
    with external_output_lock(M/'申报主体定位.lock'):run()
