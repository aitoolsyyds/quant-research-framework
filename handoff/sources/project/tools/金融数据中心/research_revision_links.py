"""Consolidate amendments against the full SEC filing index and exact SEC quarterly dataset locators."""
from research_window_raw import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,
 connect,VERSION,TemporaryDirectory,persist,POLICY as BASE,REPORT as RAW_PROOF,ORIGINAL,W,TABLES)
from fiscal_numeric import OUT as NUM
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'修订申报归并'
REPORT=DEST/'修订字段原件索引.json'
POLICY=dict(BASE,目标='按申报归并修订差异，使用季度包核对Companyfacts数值、主体与计量单位，逐档回查原引用。',
 范围='使用及备选合计148个档号，全部71季SUB，再按实存申报号选NUM包。季度包与Companyfacts同源，不能算两个独立来源。',
 判断规则='先匹配主体、档号、表单、登记日，再核对原标签、报告截止、季度数、币种、非分段、非联报、标准分类和十进制值。同档出现不同值保留，空值不作零。季包没有起始日，不能独立证明期间起点。',
 输出='SUB、NUM原行位置，完整修订范围与合并任务。缺件、同档分歧和多份版本不自动去重。主用备选分别记录。',
 业务边界='仅限历史质量审查，原始值保持不变，核对修订值不代表修订已送达或允许回填。',
 独立验收='逐个按SEC包内实际记录号复验修订金额。不得用同源确认替代实际证据。',
 完成条件='每个修订引用对应原行及复核分类。按实际企业和原表进一步查证适用范围。')
def bind(db):
    prior=NUM/'金额原件.json'
    pins={str(ORIGINAL):'4f9cfc3a4083dab4a439211df122fa6ad72f5add1253362a9b5352ec5c7c1f79',
        str(RAW_PROOF):'3f5fc55ad8490f2bae43c96278c30601a2649901e44e606f568cd83ba18412c4',
        str(prior):'b705e11f907323365e643476258d803bd41d00cb7fe49724e645575bb5cfd403'}
    check(all(sha(Path(p))==h for p,h in pins.items()),'前序复核')
    for n,k,_ in TABLES:
        p=W/(n+'.parquet');pins[str(p)]=read(ORIGINAL)['files'][p.name]
        check(sha(p)==pins[str(p)],'分区')
        db.read_parquet(str(p)).create_view(k)
    files=[]
    for name,h in sorted(read(prior)['parts'].items()):
        r=NUM/name[:-4]/'回读.json';f=r.parent/'filers.parquet'
        check(sha(r)==h and sha(f)==read(r)['files'][f.name],'申报目录')
        pins[str(r)]=h;pins[str(f)]=sha(f);files.append(str(f))
    db.read_parquet(files,filename=True).create_view('sub')
    q=db.execute
    q("""create temp table catalog as select d.*,s.filename package_file,s.sub_line,s.accepted,s.period,s.fp,s.prevrpt,
        s.cik::bigint=d.cik::bigint and s.form=d.form and s.filed=replace(d.filed,'-','') matching
        from docket d left join sub s on d.acc=s.adsh""")
    check(q('select count(*),count(distinct acc),countif(matching) from catalog').fetchall()==[(148,148,148)],'申报定位')
    hits=[]
    for key, in q('select distinct package_file from catalog order by 1').fetchall():
        p=Path(key).parent/'hits.parquet'
        h=read(p.parent/'回读.json')['files'][p.name]
        check(sha(p)==h,'金额目录');pins[str(p)]=h;hits.append(str(p))
    db.read_parquet(hits,filename=True).create_view('num')
    return pins
def scan(db):
    q=db.execute
    q("""create temp table expected as select acc,idx,field,cik,reportperiod,dim,begin_day,revised,
         case when field='Assets' then '0' when dim='ARY' then '4' else '1' end expected_qtrs,
         count(*) exposures,count(*) filter(where direct) primary_count,
         min(d) first_use,max(d) last_use from delta group by 1,2,3,4,5,6,7,8""")
    q("""create temp table relevant as select n.adsh acc,n.tag field,n.version,n.ddate,n.qtrs,n.uom,n.segments,n.coreg,n.value,
          n.num_line,n.filename,n.footnote from num n semi join docket d on n.adsh=d.acc where n.tag in ('GrossProfit','Assets')""")
    q("""create temp table locators as select e.*,n.* exclude(acc,field),c.sub_line,c.package_file,
         n.qtrs=expected_qtrs and n.uom='USD' and n.segments='' and n.coreg='' and starts_with(n.version,'us-gaap/')
         and n.filename=replace(c.package_file,'filers.parquet','hits.parquet') compatible,
         try_cast(nullif(n.value,'') as decimal(38,8))=e.revised::decimal(38,8) aligned
      from expected e join catalog c using(acc) left join relevant n on e.acc=n.acc and e.field=n.field
       and n.ddate=replace(e.reportperiod,'-','')""")
    q("""create temp table amounts as with r as (
       select acc,idx,field,count(num_line) n,
        count(*) filter(where compatible) usable,count(*) filter(where compatible and aligned) confirmed,
        count(*) filter(where compatible and not aligned) conflict,
        count(*) filter(where compatible and aligned is null) blanks
        from locators group by 1,2,3)
       select e.*,r.* exclude(acc,idx,field),case when conflict>0 then 'VALUE_CONFLICT'
         when n=0 then 'NO_EXACT_DATE_TAG' when usable=0 then 'CONTEXT_REVIEW'
         when blanks>0 then 'EMPTY_REVIEW' when confirmed=1 then 'MATCH'
         when confirmed>1 then 'MULTIPLE' else 'REVIEW' end flag from r join expected e using(acc,idx,field)""")
    q("""create temp table impacts as select d.*,a.flag,c.package_file,c.sub_line,false eligible from delta d
       join amounts a using(acc,idx,field) join catalog c using(acc)""")
    q("""create temp table groupings as select c.*,x.to_review,x.n,x.matching_fields,x.has_alt,false eligible
       from catalog c join (select acc,count(*) n,count(*) filter(where flag!='MATCH') to_review,
         count(*) filter(where flag='MATCH') matching_fields,bool_or(primary_count=0) has_alt
       from amounts group by 1) x using(acc)""")
    check(q('select count(*),count(distinct(acc,idx,field)) from expected').fetchall()[0][0]==
          q('select count(distinct(acc,idx,field)) from delta').fetchall()[0][0],'档号字段唯一')
    check(q("""select count(*),count(distinct acc),count(distinct(security_id,d)),count(distinct acc) filter(where direct),
        count(distinct(security_id,d)) filter(where direct),countif(eligible) from impacts""").fetchall()==[(501,148,320,145,316,0)],'原分母')
    return {name:[list(r) for r in q(sql).fetchall()] for name,sql in [
      ('fields','select field,flag,count(*),count(distinct acc),sum(exposures),sum(primary_count) from amounts group by all order by 1,2'),
      ('files','select count(*),count(distinct package_file),countif(to_review=0),countif(primary_keys>0) from groupings'),
      ('months','select direct,flag,count(*),count(distinct(security_id,d)),count(distinct acc) from impacts group by all order by 1,2')]}
REG=[('修订原始定位','locators','acc,idx,field,filename,num_line'),('字段对账','amounts','acc,idx,field'),
     ('按档核查','groupings','acc'),('月末关联','impacts','security_id,d,acc,idx,field,pos')]
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=bind(db);stats=scan(db)
        files=persist(db,Path(tmp),REG)
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,policy=POLICY,
          files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==v for k,v in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'试点原行回查.lock'):run()
