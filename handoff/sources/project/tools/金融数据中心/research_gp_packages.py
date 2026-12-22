"""Reconcile the GP input universe with the existing SEC Financial Statement Data Sets, without new downloads."""
from pathlib import Path
from tempfile import TemporaryDirectory
from center import M,V,guard,check,read,sha,external_output_lock
from normalize import connect
from governance import WORK,RULE,PLAN
from evidence import save_new
from fiscal_numeric import OUT as NUM
from research_gp_guard import REPORT as DEP,FOLDER,DATA,inputs,VERSION,POLICY as BASE
from research_gp_annual import REPORT as ANNUAL,DEST as YEAR
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'批量原件'
REPORT=DEST/'关联对账.json'
POLICY=dict(BASE,目标='批量核对全部原行的资产与直接披露毛利。保留原表单、日期和原值，匹配仅表示有线索。',
 范围='155999条历史依赖，含10018条无精确申报链接。SEC所有已有季度包。多组线索不合并为单条。',
 输入='按源去重队列、原财务输入、SEC申报时序、SEC季包SUB及NUM字段与行号、第四季对账。',
 输出='按原行和申报号的对照表、原数字定位、按原行的引用数和差异原因。供历史时点和主体复核，不更新当前主档。',
 判断规则='先取同主体同申报号。无定位时查同登记日同主体，以及其他主体同登记日且本期总资产非零精确相同的候选。金额比对用同币种、无分部与共同登记维度的标准标签及季包当期期末，毛利用1或4季，年度申报不可替代季度流量。',
 业务边界='登记日期和期末按原值对照，SEC标准化期末可能不同于实际截止日。金额相等不能认定身份、单位换算、连续性或到达时间。缺少直接标签不能认定缺数。',
 容差='整数原值与四位小数精确比较。其他精度不舍入。不合并相同金额的多条披露。',
 独立验收='原行和引用数往返对账，对照原季包与SEC索引复验同日表单和单位。其他主体、修订、多值和分部均需单列。',
 异常分类='无申报定位、申报号未入季包、共同主体、同日其他主体、期末与日期差异、非定期表单、币种、多值、无标签、数值不合。',
 完成条件='全部原行覆盖，原字段与证券、期间、币种和来源回查，研究资格仍待另验。')
def sources():
    check(sha(DEP)=='601ab6bdb61aa572d790d4a7758a84d69d2b2af07202d7be76b1201722879338'
          and sha(ANNUAL)=='b0574d89c42441915d5ab8a40c3f2cfcf9b39c62a50ca6d24111f9d422d5a263','前次财报')
    binding=NUM/'金额原件.json'
    check(sha(binding)=='b705e11f907323365e643476258d803bd41d00cb7fe49724e645575bb5cfd403','季包回执')
    root=read(binding);cfg=NUM/'范围.json'
    refs={**read(ANNUAL)['source'],str(ANNUAL):sha(ANNUAL),str(YEAR/'季度年度关系.parquet'):read(ANNUAL)['files']['季度年度关系.parquet'],
          str(binding):sha(binding),str(cfg):root['binding']}
    check(set(root['parts'])==set(read(cfg)['sources']),'季度清单')
    for key,h in root['parts'].items():
        path=NUM/key[:-4];p=path/'回读.json'
        check(sha(p)==h and read(p)['binding']==root['binding'] and read(p)['package']==key,'季度变更')
        refs[str(p)]=h
        for f in ['filers.parquet','hits.parquet']:refs[str(path/f)]=read(p)['files'][f]
    check(all(sha(Path(k))==v for k,v in refs.items()),'上游变更')
    return refs
def prepare(db,pins):
    db.execute("set timezone='UTC'")
    for name,path in [('cl',FOLDER/'按源去重.parquet'),('ev',DATA/'原报时间引用.parquet'),('yr',YEAR/'季度年度关系.parquet')]:
        db.read_parquet(str(path)).create_view(name)
    db.read_parquet(inputs()[1]).create_view('facts')
    for name,file in [('filers','filers.parquet'),('hits','hits.parquet')]:
        db.read_parquet(sorted(k for k in pins if k.endswith('/'+file)),filename=True).create_view(name)
    q=db.execute
    q("""create temp table b as select c.*,f.fiscalperiod,f.currency,f.assets,f.gp,f.revenue,f.cor,f.multiple_versions,f.modeled_utc,
       y.finding q4,replace(c.filed,'-','') day8,replace(c.reportperiod,'-','') rp8,if(c.dimension='ARQ','1','4') duration
       from cl c join facts f on f.ordinal=c.idx and c.security_id=f.security_id and c.dimension=f.dimension and f.date=c.filed
       and f.reportperiod=c.reportperiod and f.ticker=c.ticker left join yr y using(idx)""")
    check(q("""select count(*),count(distinct idx),countif(used_count>0),countif(risk='NO_EXACT_LINK'),sum(used_count),
       countif(not regexp_full_match(assets,'-?[0-9]*') or not regexp_full_match(gp,'-?[0-9]*')) from b""").fetchall()==[(155999,155999,142487,10018,660964,0)],'原行核对')
    q("""create temp table sub as select regexp_extract(filename,'/([0-9]{4}q[1-4])/filers.parquet$',1) package,
       adsh,lpad(cik,10,'0') issuer,form,period,fy,fp,filed,accepted,nciks,aciks,prevrpt,sub_line from filers""")
    check(q("select count(*),count(distinct adsh),countif(package='') from sub").fetchall()==[(440233,440233,0)],'申报号')
    q("""create temp table n as select regexp_extract(filename,'/([0-9]{4}q[1-4])/hits.parquet$',1) package,
       adsh,tag,version,ddate,qtrs,uom,value,footnote,num_line,case when regexp_full_match(value,'-?[0-9]+([.][0-9]{1,4})?')
       then try_cast(value as decimal(38,4)) end amount from hits where tag in ('Assets','GrossProfit')
       and coalesce(segments,'')='' and coalesce(coreg,'')='' and split_part(version,'/',1) in ('us-gaap','ifrs')
       and ((tag='Assets' and qtrs='0') or (tag='GrossProfit' and qtrs in ('1','4')))""")
    check(not q("select 1 from n where package='' or (value!='' and amount is null) limit 1").fetchall(),'金额精度')
def match(db):
    q=db.execute
    q("""create temp table loc as
       select e.idx,e.accession adsh,'SEC_ID' via from ev e where e.accession is not null
       union all select b.idx,s.adsh,'DAY_CIK' from b join sub s on b.cik=s.issuer and b.day8=s.filed where risk='NO_EXACT_LINK'
       union all select distinct b.idx,s.adsh,'DAY_ASSET_OTHER_CIK' from b join sub s on b.day8=s.filed and b.cik!=s.issuer
       join n on n.package=s.package and n.adsh=s.adsh and n.ddate=s.period and n.tag='Assets' and n.uom=b.currency
       and n.amount=try_cast(b.assets as decimal(38,4)) and n.amount!=0
       where b.risk='NO_EXACT_LINK' and b.rp8=s.period""")
    check(not q("select idx,adsh from loc group by all having count(*)>1 limit 1").fetchall(),'候选重复')
    q("""create temp table links as select b.idx,l.adsh,l.via,s.package,s.sub_line,s.form,s.issuer,s.filed sub_day,
       s.period,s.accepted,s.fp,s.fy,s.prevrpt,s.nciks,s.aciks,s.issuer=b.cik same_cik,s.filed=b.day8 same_day,
       s.period=b.rp8 same_end,b.currency,b.duration,b.assets,b.gp,b.risk,b.used_count,b.q4
       from b join loc l using(idx) left join sub s using(adsh)""")
    q("""create temp table refs as select l.idx,n.package,n.adsh,n.num_line,n.tag,n.version,n.qtrs,n.uom,n.ddate,n.value,n.footnote,
       n.uom=l.currency same_unit,if(n.tag='Assets',l.assets,l.gp) input_value,n.amount=try_cast(input_value as decimal(38,4)) equal_amount
       from links l join n on l.adsh=n.adsh and l.package=n.package and n.ddate=l.period and (n.tag='Assets' or n.qtrs=l.duration)""")
    for name,tag,col in [('balance','Assets','assets'),('flow','GrossProfit','gp')]:
        q(f"""create temp table {name} as with agg as (
          select idx,adsh,count(*) n,countif(same_unit) units,countif(same_unit and equal_amount) equal_n,
           countif(same_unit and value='') empty_n from refs where tag='{tag}' group by all)
          select l.idx,l.adsh,case when l.package is null then 'NO_PACKAGE' when {col}='' then 'NO_INPUT'
          when n is null then 'NO_TAG' when units=0 then 'CURRENCY' when units>1 then 'MULTIPLE'
          when empty_n>0 then 'EMPTY' when equal_n=1 then 'EQUAL' else 'DIFFERENT' end finding
          from links l left join agg using(idx,adsh)""")
    q("""create temp table result as select l.*,a.finding asset_check,g.finding gp_check
       from links l join balance a using(idx,adsh) join flow g using(idx,adsh)""")
    q("""create temp table per_source as with agg as (
       select idx,count(*) candidates,count(package) packages,countif(via='DAY_ASSET_OTHER_CIK') other_issuer,
       countif(via='DAY_CIK') other_form,
       countif(same_cik and same_day and same_end and nciks='1' and via='SEC_ID' and asset_check='EQUAL') assets_agree,
       countif(same_cik and same_day and same_end and nciks='1' and via='SEC_ID' and gp_check='EQUAL') gross_agree
       from result group by idx)
       select b.* exclude (rp8,day8,duration),coalesce(candidates,0) candidates,coalesce(packages,0) packages,
       coalesce(other_issuer,0) other_issuer,coalesce(other_form,0) other_form,
       coalesce(candidates=1 and assets_agree=1,false) asset_aligned,coalesce(candidates=1 and gross_agree=1,false) gp_aligned
       from b left join agg using(idx)""")
    check(q("select count(*),count(distinct idx),sum(candidates),countif(eligible) from per_source").fetchall()==[(155999,155999,q("select count(*) from loc").fetchall()[0][0],0)],'汇总')
def persist(db,folder,registry):
    files={}
    for k,t,order in registry:
        p=folder/(k+'.parquet')
        db.execute(f"copy (select * from {t} order by {order}) to ? (format parquet,compression zstd)",[str(p)])
        db.read_parquet(str(p)).create_view('saved',replace=True)
        for a,b in [(t,'saved'),('saved',t)]:
            check(not db.execute(f'select * from {a} except all select * from {b} limit 1').fetchall(),'读回')
        files[p.name]=sha(p)
    return files
def run():
    guard(OUT,5<<30);OUT.mkdir(parents=True,exist_ok=True)
    pins=sources()
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        prepare(db,pins);match(db)
        files=persist(db,Path(tmp),[('输入与季包','per_source','idx'),('申报定位','result','idx,adsh'),('金额定位','refs','idx,adsh,num_line')])
        stats=[list(x) for x in db.execute("""select used_count>0,count(*),sum(used_count),countif(asset_aligned),
          countif(gp_aligned),countif(asset_aligned and gp_aligned),countif(other_issuer>0),countif(other_form>0)
          from per_source group by 1 order by 1""").fetchall()]
        doc=dict(program=sha(SCRIPT),manual=VERSION,snapshot=V,version=RULE,plan=sha(PLAN),source=pins,policy=POLICY,
         files=files,columns=['finite','sources','uses','asset','gp','both','other_cik_candidate','same_cik_candidate'],stats=stats,
         counts=list(db.execute("select (select count(*) from result),(select count(*) from refs)").fetchall()[0]),eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==v for k,v in files.items()),'核对批量回执')
        print(REPORT,sha(REPORT),stats,doc['counts'])
if __name__=='__main__':
    with external_output_lock(M/'财报可见时钟.lock'):run()
