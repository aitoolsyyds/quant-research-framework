"""Reconcile required GP_AT inputs with D005. Keep point-in-time, trailing and restated amounts separate."""
from center import O
from research_duration_documents import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,
 connect,VERSION,TemporaryDirectory,persist,POLICY as BASE,REPORT as DISPLAY,DEST as D)
from research_statement_review import PROOFS,FIELD,PERIOD
from research_gp_clock import inputs
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'四季度与修订版本'
REPORT=DEST/'窗口对账.json'
POLICY=dict(BASE,目标='逐项查清原试算依赖与D005同键原报及同日滚动披露之间的差异。按档号合并已触发的修订追查。',
 范围='全部210700个有值观察，必要季度另含年度分支的备选。保留季度原行、年度原行、必需备选、累计命中及全部原修订差异。',
 输入='冻结月末输入、D002及D005、实际字段版本和期间原件。按永久证券号、报告期、维度与申报日匹配原版本。',
 判断规则='逐期与ARQ或ARY对齐，再比较连续四季及同截止同日ART。季度空值不归零。原累计数可能覆盖完整前段，也可能包含窗外时段。单季替换仅作反例。MR只作独立版本线索，不回填，不作为第二来源。',
 输出='每个引用、观察、累计窗口及修订档案。源字段、币种标签、版本可回查。日期不晚于截止仍不等于当时可用。',
 业务边界='仅检验财务输入，不产出因子。币种来自主档不等于当期申报币种。相同金额、同日或同CIK均不能证明主体、可用及合格。',
 独立验收='按源数组顺序、原始金额、末期日和申报号独立回放。区分备选、早于窗口和窗口内。对主要差异回读原件。',
 完成条件='原分母与全部新映射可查。不能解释的差异、缺证和迟报均保留，不登记资格。')
def bind(db):
    paths,ref,pins=inputs()
    for p,h in PROOFS.items():
        doc=read(p)
        check(sha(p)==h and not doc['eligible'] and doc['manual']==VERSION and doc['snapshot']==V and doc['version']==RULE,'旧回执')
        pins[str(p)]=h
        for k,v in doc['files'].items():pins[str(p.parent/k)]=v
    for k,p in [('trial',paths),('facts',ref),('a',str(FIELD.parent/'实际字段.parquet')),('v',str(FIELD.parent/'申报值.parquet')),
        ('panel',str(PERIOD.parent/'观察.parquet')),('hit',str(D/'观察影响.parquet')),('can',str(PERIOD.parent/'累计错位候选.parquet'))]:
        db.read_parquet(p,hive_partitioning=False).create_view(k)
    for name,h in [('tickers','0398de923d6f3f23c590157d9543f3a8d59e288bfd178d336db27c4df8239fd8'),
                  ('fundamentals','c224e0d0465d9043c92a4d50a85ec922296b37838259e9a911a47ae208e1639c')]:
        p=O/'02_标准化数据'/name/V/'manifest.json'
        check(sha(p)==h,'原版本')
        meta=read(p);pins[str(p)]=h;pins.update(meta['files'])
        db.read_parquet(list(meta['files']),hive_partitioning=False).create_view(name)
    check(all(sha(Path(p))==h for p,h in pins.items()),'输入校验')
    return pins
def reconcile(db):
    q=db.execute
    q("""create temp table names as select 'SHARADAR:'||permaticker security_id,ticker,currency cur from tickers where "table"='fundamentals'""")
    check(q('select count(*),count(distinct ticker),count(distinct security_id) from names').fetchall()==[(17932,17932,17932)],'主档歧义')
    q("""create temp table req as select security_id,observation_date d,cutoff_utc cut,route,dim,route=dim direct,
        unnest(if(dim='ARY',annual_ordinals,quarter_ordinals)) idx from trial,unnest(required) r(dim) where numerical_state='FINITE'""")
    q("""create temp table cur as select n.security_id,n.cur,u.ticker,u.date day0,u.dimension dim,u.reportperiod,
          u.gp,u.revenue,u.cor,u.assets,u.fxusd,u.fiscalperiod,u.lastupdated
        from fundamentals u join names n using(ticker) where u.dimension in ('ARY','ARQ','ART','MRY','MRQ')
         and exists(select 1 from req r where r.security_id=n.security_id)""")
    q("""create temp table link as with f as (
       select f.ordinal idx,f.security_id,f.ticker,f.reportperiod,f.date day0,f.dimension dim,f.fiscalperiod,f.currency,
         f.gp,f.revenue,f.cor,f.assets,f.lastupdated from facts f join (select distinct idx,security_id,dim from req) r
        on f.ordinal=r.idx and f.security_id=r.security_id and f.dimension=r.dim)
       select f.*,a.cur,a.ticker d005_ticker,a.fxusd,a.lastupdated d005_updated,a.fiscalperiod d005_fp,
         a.gp ar_gp,a.revenue ar_revenue,a.cor ar_cor,a.assets ar_assets,
         a.gp is not distinct from f.gp and a.assets is not distinct from f.assets and a.revenue is not distinct from f.revenue
         and a.cor is not distinct from f.cor and a.fiscalperiod=f.fiscalperiod and a.day0 is not null same_values,
         f.currency is distinct from a.cur currency_review,m.day0 mr_date,m.gp mr_gp,m.assets mr_assets,m.fxusd mr_fx,m.lastupdated mr_updated
       from f left join cur a using(security_id,reportperiod,dim,day0)
       left join cur m on f.security_id=m.security_id and f.reportperiod=m.reportperiod
        and m.dim=if(f.dim='ARQ','MRQ','MRY')""")
    check(q("select count(*),count(distinct idx) from link").fetchall()==[(145113,145113)],'唯一原行')
    check(q("""select count(*),count(distinct (security_id,d,idx)),count(distinct (security_id,d)),countif(not direct)
        from req join link using(idx,dim,security_id)""").fetchall()==[(673392,673392,210700,12428)],'全部必要输入')
    q("""create temp table roll as with g as (
        select security_id,d,route,dim,direct,count(*) n,count(nullif(gp,'')) n_amount,min(reportperiod) first_end,
         max(reportperiod) last_end,arg_max(day0,reportperiod) end_file,max(day0) last_file,list(idx order by reportperiod) ids,
         bool_and(same_values) same_values,bool_or(currency_review) currency_review,
         case when count(nullif(gp,''))=count(*) then sum(nullif(gp,'')::decimal(30,4)) end total,
         case when count(nullif(mr_gp,''))=count(*) then sum(nullif(mr_gp,'')::decimal(30,4)) end mr_total,
         arg_max(assets,reportperiod) asset from req join link using(idx,dim,security_id) group by 1,2,3,4,5)
       select g.*,a.gp art_gp,a.assets art_assets,a.fiscalperiod art_fp,a.lastupdated art_updated,
        case when g.dim='ARY' then 'ANNUAL' when not g.same_values then 'SOURCE_REVIEW' when g.total is null then 'INCOMPLETE'
          when a.gp is null or a.gp='' then 'NO_ART' when g.end_file<>g.last_file then 'ASYNC'
          when g.total=a.gp::decimal(30,4) then 'EQUAL' else 'DIFFERENT' end result
        from g left join cur a on a.security_id=g.security_id and g.last_end=a.reportperiod and g.end_file=a.day0
            and g.dim='ARQ' and a.dim='ART'""")
    check(q("""select count(*),count(distinct (security_id,d,dim)),countif(dim='ARY' and n<>1),countif(dim='ARQ' and n<>4)
               from roll""").fetchall()==[(213807,213807,0,0)],'分支')
    q("""create temp table scoped as with p as (select distinct idx,q_start,long_start,reportperiod from can)
        select g.*,h.idx item,h.observed_by_cut,h.prior_notice,h.transition_risk,h.display_q,h.display_long,
        p.q_start,p.long_start,p.reportperiod,l.ticker,l.mr_gp,
        case when first_end::date< long_start::date then 'EARLIER_REQUIRED'
             when (first_end::date-long_start::date)>105 then 'CUMULATIVE_EXCEEDS_WINDOW'
             else 'FULL_PREFIX' end exposure,
        total-nullif(display_long,'')::decimal(30,4)+nullif(display_q,'')::decimal(30,4) isolated_change
        from roll g join hit h using(security_id,d) join p on p.idx=h.idx join link l on l.idx=h.idx
        where h.result='OLD_EQUALS_LONG_COLUMN' and g.dim='ARQ'""")
    check(q("""select count(*),count(distinct item),countif(direct),countif(list_contains(ids,item))
        from scoped""").fetchall()==[(146,26,143,146)],'累计追踪')
def revisions(db):
    q=db.execute
    q("""create temp table delta as with b as (
        select a.security_id,a.d,a.cut,a.ticker,a.idx,a.field,a.original,a.reportperiod,a.filed day0,a.direct,a.dim,
        v.v revised,v.acc,v.form,v.cik,v.filed,v.received,v.doc,v.pos,v.begin_day,
         if(a.field='Assets',l.mr_assets,l.mr_gp) restated,if(a.field='Assets',l.ar_assets,l.ar_gp) initial_value
        from a join v using(idx,field) join link l on l.idx=a.idx
        where v.linked and v.filed>a.filed and v.filed<=a.d and v.received::timestamptz<=a.cut::timestamptz
         and v.v::decimal(38,8)<>a.original::decimal(38,8) and ends_with(v.form,'/A'))
        select *,case when restated is null or restated='' then 'NO_MR' when restated::decimal(38,8)=revised::decimal(38,8)
          then 'MR_EQUALS_AMENDED' when restated::decimal(38,8)=original::decimal(38,8)
          then 'MR_EQUALS_ORIGINAL' else 'MR_OTHER' end mr_status from b""")
    check(q("""select count(*),count(distinct (security_id,d)),count(distinct acc),countif(original is distinct from initial_value),
      count(distinct acc) filter(where direct),count(distinct(security_id,d)) filter(where direct) from delta""").fetchall()==
           [(501,320,148,0,145,316)],'修订影响')
    q("""create temp table docket as select cik,acc,doc,form,received,filed,count(*) impacts,count(distinct (idx,field)) fields,
        count(distinct(security_id,d)) affected,count(distinct(security_id,d)) filter(where direct) primary_keys,
        count(*) filter(where mr_status='MR_OTHER') third_values,min(d) first_obs,max(d) last_obs
        from delta group by 1,2,3,4,5,6""")
    check(q('select count(*),count(distinct acc) from docket').fetchall()==[(148,148)],'档号')
    q("""create temp table watch as with d as (
      select security_id,d,bool_or(direct) amended,count(distinct acc) filings from delta group by 1,2)
      select p.*,r.same_values,r.currency_review,r.result,r.asset,r.art_assets,
        (r.dim='ARQ' and r.asset is distinct from r.art_assets) asset_review,
        coalesce(amended,false) amended,coalesce(filings,0) filings
      from panel p join roll r using(security_id,d) left join d using(security_id,d) where r.direct""")
    check(q("select count(*),count(distinct(security_id,d)),countif(eligible) from watch").fetchall()==[(210700,210700,0)],'月末覆盖')
    stats={}
    for k,s in [('links','select dim,count(*),countif(not same_values),countif(currency_review),countif(mr_date is null) from link group by 1 order by 1'),
       ('roll','select result,count(*),countif(currency_review),countif(asset_review),countif(amended),countif(prior_notice),countif(transition_risk),countif(duration_risk) from watch group by 1 order by 1'),
       ('exposure','select exposure,direct,count(*),countif(result=\'DIFFERENT\'),countif(isolated_change=nullif(art_gp,\'\')::decimal(30,4)),countif(observed_by_cut),countif(mr_total=total) from scoped group by 1,2 order by 1,2'),
       ('revisions','select direct,mr_status,count(*),count(distinct (idx,field)),count(distinct acc),count(distinct (security_id,d)) from delta group by 1,2 order by 1,2')]:
        stats[k]=[list(r) for r in q(s).fetchall()]
    return stats
TABLES=[('原报复用','link','idx'),('滚动核对','roll','security_id,d,dim'),('累计影响','scoped','security_id,d,item'),
        ('修订引用','delta','security_id,d,idx,field,acc,pos'),('修订任务','docket','acc'),('逐月控制','watch','security_id,d')]
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=bind(db);reconcile(db);stats=revisions(db)
        files=persist(db,Path(tmp),TABLES)
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,policy=POLICY,
          files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==v for k,v in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'试点原行回查.lock'):run()
