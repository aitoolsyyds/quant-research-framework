from issuer_spells_audit import (REPORT as AUD,M,O,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,VERSION,
    TemporaryDirectory,persist,POLICY as BASE)
from issuer_spells_clock import PACKAGE,RECEIPT
from research_gp_exposure import F,ROLES
from zipfile import ZipFile
from decimal import Decimal
from review_amounts import clean,rows
from datetime import datetime
import json,re
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
from research_gp_packages import REPORT as PACK,DEST as SRC
from issuer_quarter_basis import REPORT as RECON
DEST=OUT/'第四季全量对账'
REPORT=DEST/'原行与累计口径.json'
POLICY=dict(BASE,目标='扩查所有第四季研究输入，核对直接列示、全年与九个月差额，保留不能对照的分支。',
 范围='155999个原行中全部31024个 ARQ 第四季依赖，含未使用分支。使用中的150088个证券月逐项映射。',
 输入='SEC 季包的主体、申报和数字索引、原始字段及历史引用。包括修订、多主体与非标准表单。',
 判断规则='每个申报号分别定位。只认同一主体同财年单一第三季10-Q与全年10-K所列同币种合并 GrossProfit，不合并修订、不同会计体系或缺失值。记录日期不推定精确到达时间。',
 输出='每原行、每申报候选、前三季累计候选、各值出处、全部旧观察、不同版本冲突和无证清单。',
 业务边界='会计季度长度、SEC 季包标准日期和原件可能不同。仅核数字关系。不据此确认身份、单位可比性或直接修正。',
 容差='金额按原始四位小数精确对账，舍入另证。重列后差额不得覆盖原报。',独立验收='以原季包定位和逐行十进制复算核对，独立查全部观察分母。')
def init(db):
    pins={}
    def pin(p,h):
        check(sha(p)==h,'证据 '+p.name);pins[str(p)]=h
    pin(PACK,'0511fc47d2fb33314992583ce0da64831b0928583d8996fb5ea6c986fcb91d6b')
    pin(ROLES,'3b2056f2582991da063750c63a77ddcabe45b45ef7094ddf6fe931ee4b84ce0a')
    pin(RECON,'c95f09000dd35c148a1a7918d19e59bec03ac4ede42f67dcfabbce5f8296121b')
    db.execute("set timezone='UTC'")
    for k,doc,n in [('b',PACK,'输入与季包'),('l',PACK,'申报定位'),('u',ROLES,'原行用途'),('t',ROLES,'逐月字段')]:
        f=doc.parent/(n+'.parquet');pin(f,read(doc)['files'][f.name]);db.read_parquet(str(f)).create_view(k)
    for k,s in [('num','hits'),('sub','filers')]:
        files=[]
        for p,h in sorted(read(PACK)['source'].items()):
            if p.endswith('/'+s+'.parquet'):
                pin(Path(p),h);files.append(p)
        check(len(files)==71,'季包');db.read_parquet(files,filename=True).create_view(k)
    return pins
def assess(db):
    q=db.execute
    q("""create temp table base4 as select idx,security_id,cik,ticker,reportperiod,filed,fiscalperiod,currency,
        try_cast(gp as decimal(38,4)) vendor,used_count::int uses,first_used from b
        where dimension='ARQ' and right(fiscalperiod,3)='-Q4'""")
    q("""create temp table links as select x.*,l.adsh,l.via,l.form,l.fp,l.fy,l.period,l.package,l.issuer,l.sub_day,
        l.sub_line,l.gp_check,l.asset_check,l.nciks,l.same_cik,l.same_end,l.same_day
        from base4 x join l using(idx)""")
    q("""create temp table q3 as select distinct l.idx,l.adsh,s.adsh qdoc,s.period ending,s.form,s.filed,s.accepted,
        s.nciks,s.sub_line,split_part(s.filename,'/',-2) package
        from links l join sub s on l.issuer=lpad(s.cik,10,'0') and l.fy=s.fy
        where l.fy!='' and s.fp='Q3' and s.form in ('10-Q','10-Q/A','10-QT','10-QT/A')""")
    q("""create temp table demand as select idx,adsh,adsh doc,package,period ending,'1' qtrs,currency from links
        union all select idx,adsh,adsh,package,period,'4',currency from links
        union all select p.idx,p.adsh,p.qdoc,p.package,p.ending,'3',x.currency from q3 p join base4 x using(idx)""")
    q("""create temp table amounts as select d.*,n.version,n.num_line,n.uom,n.value,n.footnote,
        case when regexp_full_match(n.value,'-?[0-9]+([.][0-9]{1,4})?') then n.value::decimal(38,4) end amount
        from demand d join num n on d.doc=n.adsh and d.package=split_part(n.filename,'/',-2) and d.ending=n.ddate and d.qtrs=n.qtrs
        where n.tag='GrossProfit' and split_part(n.version,'/',1) in ('us-gaap','ifrs')
         and coalesce(n.coreg,'')='' and coalesce(n.segments,'')=''""")
    check(not q("select 1 from amounts where amount is null and value!='' limit 1").fetchall(),'精度')
    q("""create temp table comparison as with q3s as (
         select idx,adsh,count(*) qn,if(count(*)=1,min(qdoc),null) qdoc,min(form) qform,min(ending) qend,
           min(filed) qfiled,min(nciks) qissuers from q3 group by all),
        vals as (select idx,adsh,
          if(countif(qtrs='1')=1,min(amount) filter(qtrs='1'),null) direct,
          if(countif(qtrs='3')=1,min(amount) filter(qtrs='3'),null) nine,
          if(countif(qtrs='4')=1,min(amount) filter(qtrs='4'),null) annual,
          count(distinct split_part(version,'/',1)) filter(qtrs in ('3','4')) families
          from amounts where uom=currency group by all),
        checks as (select l.*,q3s.* exclude(idx,adsh),vals.* exclude(idx,adsh),
         case when l.package is null then 'NO_PACKAGE'
         when l.vendor is null then 'NO_INPUT'
         when l.form is distinct from '10-K' or l.fp is distinct from 'FY' then 'FORM'
         when l.nciks is distinct from '1' then 'JOINT'
         when qn is null then 'NO_Q3'
         when qn<>1 or qissuers is distinct from '1' or qform is distinct from '10-Q' then 'Q3_REVIEW'
         when not coalesce(qend<l.period and qfiled<l.sub_day and qend<=qfiled and l.period<=l.sub_day,false) then 'DATES'
         when annual is null or nine is null or families<>1 then 'NO_UNIQUE_AMOUNT'
         else 'COMPARABLE' end reason
         from links l left join q3s using(idx,adsh) left join vals using(idx,adsh))
        select *,case when reason='COMPARABLE' then annual-nine end implied,
          case when reason<>'COMPARABLE' then 'UNRESOLVED' when vendor=annual-nine then 'RESIDUAL_EQUALS_INPUT'
            when direct=annual-nine then 'RESIDUAL_EQUALS_DIRECT' else 'OTHER' end bridge,
          false eligible from checks""")
    check(not q("""select 1 from comparison where gp_check in ('EQUAL','DIFFERENT')
        and (direct is null or vendor is null or (direct=vendor)<>(gp_check='EQUAL')) limit 1""").fetchall(),'原直接标签')
    q("""create temp table by_key as with agg as (
        select idx,count(*) candidates,countif(gp_check='DIFFERENT') conflicts,
        countif(gp_check='EQUAL') direct_ok,countif(reason='COMPARABLE') paired,
        countif(bridge='RESIDUAL_EQUALS_INPUT') agrees,countif(bridge='RESIDUAL_EQUALS_DIRECT') equals_direct
        from comparison group by idx)
        select x.*,a.* exclude(idx),case when a.idx is null then 'NO_LINK' when candidates>1 then 'MULTIPLE'
        when conflicts=1 and agrees=1 then 'CONFLICT_RESIDUAL' when conflicts=1 and equals_direct=1 then 'CONFLICT_DIRECT'
        when conflicts=1 then 'CONFLICT_REVIEW' when direct_ok=1 then 'DIRECT_MATCH'
        when agrees=1 then 'RESIDUAL_ONLY' else 'UNRESOLVED' end outcome,false eligible
        from base4 x left join agg a using(idx)""")
    q("""create temp table positions as select u.security_id,u.d,u.idx,u.final_id,u.last_period,t.cutoff,b.outcome,
         coalesce(b.conflicts,0)>0 has_difference,false eligible from u join by_key b using(idx,security_id)
         join t using(security_id,d,route) where u.route='ARQ' and list_contains(t.ids,u.idx)""")
    def rows(sql):return [list(x) for x in q(sql).fetchall()]
    check(rows('select count(*),count(distinct idx),countif(uses>0),sum(uses) from by_key')==[[31024,31024,28252,150088]],'总体')
    check(rows('select count(*),count(distinct(idx,adsh)),countif(gp_check=\'DIFFERENT\') from comparison')==[[29519,29519,697]],'明细')
    check(rows('select count(*),count(distinct(security_id,d)),countif(eligible) from positions')==[[150088,150088,0]],'逐月')
    check(not q('select idx from by_key left join (select idx,count(*) n from positions group by idx) using(idx) where uses<>coalesce(n,0)').fetchall(),'用途')
    return dict(categories=rows('select outcome,count(*),sum(uses) from by_key group by 1 order by 1'),
       difference=rows("select count(*),countif(uses>0),count(distinct security_id),sum(uses) from by_key where conflicts>0")[0],
       primary=rows("select bridge,count(*),sum(uses) from comparison where gp_check='DIFFERENT' group by 1 order by 1"),
       joins=rows('select count(*),count(distinct idx),count(distinct (idx,adsh)) from q3')[0],
       numbers=rows('select count(*),count(distinct (package,num_line)) from amounts')[0])
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('累计申报','q3','idx,adsh,qdoc'),('原值定位','amounts','idx,adsh,doc,num_line'),('申报对账','comparison','idx,adsh'),('逐原行','by_key','idx'),('逐观察','positions','security_id,d')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
