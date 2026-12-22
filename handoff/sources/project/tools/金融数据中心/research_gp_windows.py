"""Compare consumed financial inputs with annual and like-for-like interim disclosures. No signal or return."""
from tempfile import TemporaryDirectory
from center import M,V,guard,check,read,sha,external_output_lock,Path
from governance import WORK,RULE,PLAN
from evidence import save_new
from normalize import connect
from research_gp_packages import persist
from research_gp_exposure import DEST as E, REPORT as EX
from research_gp_exposure_check import REPORT as AUDIT
from research_gp_versions import REPORT as CASES
from research_gp_fields import BATCH,ORIGINAL,PROOF,REVENUE,COST,VERSION,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'同报告期交叉核对'
REPORT=DEST/'跨年观察.json'
REV=[r for r in REVENUE if r not in ('SalesRevenueGoodsNet','SalesRevenueServicesNet')]
POLICY=dict(BASE,目标='按既有输入核对完整年度及跨年度四季的毛利金额，识别季度分配差异对实际累计窗口的影响。',
 范围='全部210700个有数值的旧观察。年度取原毛利，季度取收入减成本。另136242未出值位置保留原回执。',
 输入='前序原件校验、SEC申报时间、冻结财报行、71个批量数值分区和原观察引用。只读，不产生因子。',
 判断规则='完整年度核对年报。跨年度核对上年年报加本期累计减同一份本期季报中的上年同期累计。对齐原实际财季、历史截止、身份、币种、合并口径、单一标签。独立比较直接毛利和收入减成本。跨表收入口径不同或签名缺失不拼接。',
 输出='保留全部有数值观察的限制、版本和原始金额差额。按报告与期间索引原始证据。金额对照不放行。',
 业务边界='不人为构造去年同日，不把本次季报比较数提前至该季报公开之前。可复算线索受主体、许可、首次可得、标签及重列口径限制。',
 独立验收='从源行、各份申报和数值分区逆查窗口，用独立十进制算术复算金额与冲突分布。缺证及不同口径分列。',
 完成条件='原分母不减，无未来季报参与，缺证不计入一致，不产生正式更正。')
def inputs(db):
    db.execute("set timezone='UTC'")
    refs={str(EX):'511f9abe7e8640d7e9b431a143c8bdbe16e552496f4729a2c50df977d9963d14',
          str(PROOF):'ee4ae05f415057c0c62126d5977b8488d110e2ed61a27fc9ad677a56aad3d28a',
          str(AUDIT):'0375ee13260602d888c072a16c52c45a683f75d956c805f2d86abe9085563052',
          str(CASES):'e6215c5bbae81ae7bc36629da28817ae6d0b590fb51f0a39c34970d0b3c97158'}
    pins=read(PROOF)['source']
    for name,path in [('w',E/'全观察限制.parquet'),('b',BATCH/'输入与季包.parquet'),
                      ('l',BATCH/'申报定位.parquet'),('ev',ORIGINAL/'原报时间引用.parquet')]:
        refs[str(path)]=read(EX)['files'][path.name] if name=='w' else pins[str(path)]
        db.read_parquet(str(path)).create_view(name)
    files=sorted(k for k in pins if k.endswith('/hits.parquet'))
    for k in files:refs[k]=pins[k]
    check(len(files)==71 and all(sha(Path(k))==v for k,v in refs.items()),'上游绑定')
    db.read_parquet(files,filename=True).create_view('num')
    return refs
def assemble(db):
    q=db.execute
    q("""create temp table links as select b.idx,l.adsh,l.package,l.period,l.fy,l.fp,l.form,e.received_from
        from b join l using(idx) join ev e on b.idx=e.idx and l.adsh=e.accession and e.form=l.form
        where l.via='SEC_ID' and l.same_cik and l.same_day and l.same_end and l.nciks='1' and l.issuer=b.cik
          and b.candidates=1 and b.cik!='' and b.currency!='' and not e.amended and not e.clock_conflict
          and not e.multiple_versions and e.subjects=1 and e.received_from is not null
          and l.period=replace(b.reportperiod,'-','') and l.fy=left(b.fiscalperiod,4)
          and ((l.form='10-K' and l.fp='FY' and right(b.fiscalperiod,2) in ('Q4','FY'))
            or (l.form='10-Q' and l.fp=right(b.fiscalperiod,2) and l.fp in ('Q1','Q2','Q3')))
        qualify count(*) over(partition by b.idx)=1""")
    q("""create temp table per as select security_id,fiscalperiod,count(*) n,min(idx) idx from b
         where dimension='ARQ' group by 1,2""")
    q("""create temp table components as with parts as (
        select security_id,d,route,cutoff,unnest(ids) idx,generate_subscripts(ids,1) pos from w where phase='FINITE')
        select p.*,b.cik,b.currency,b.reportperiod,b.fiscalperiod,b.asset_aligned,l.adsh,l.received_from,
          case when route='ARQ' then b.revenue::hugeint-b.cor::hugeint else b.gp::hugeint end consumed,
          if(route='ARY',4,right(b.fiscalperiod,1)::int) qtr,
          left(b.fiscalperiod,4)::int*4+qtr fpnum
        from parts p join b on b.idx=p.idx and b.dimension=p.route and b.security_id=p.security_id
        left join links l on l.idx=p.idx""")
    q("""create temp table scope as with roll as (
        select security_id,d,count(*) n,min(cik) cik,min(currency) currency,
          count(distinct cik)=1 and count(distinct currency)=1 and count(currency)=count(*) and count(cik)=count(*) same_entity,
          count(distinct fpnum-pos)=1 and list(reportperiod order by pos)=list_sort(list(reportperiod)) and
          count(distinct reportperiod)=count(*) ordered,
          countif(received_from is null) no_clock,countif(received_from>=cutoff) late,
          max(idx) filter(qtr=4) annual_id,countif(qtr=4) n_year, arg_max(idx,pos) end_id,
          max(qtr) filter(pos=4) as interim,sum(consumed) original,
          arg_max(asset_aligned,pos) last_asset
        from components group by 1,2),
        spine as (select r.*,w.amount_state,w.route,w.cutoff,w.ids,coalesce(nullif(r.interim,4),0) k,
          f.adsh fy_doc,f.package fy_pkg,f.period fy_end,f.received_from fy_time,
          i.adsh now_doc,i.package now_pkg,i.period now_end,i.received_from now_time,
          p.n prior_count,p.idx prior_id,j.period prior_end,j.received_from prior_time,j.adsh prior_doc
          from roll r join w using(security_id,d)
          left join links f on r.annual_id=f.idx left join links i on r.end_id=i.idx
          left join per p on r.security_id=p.security_id and p.fiscalperiod=f.fy||'-'||i.fp and i.form='10-Q'
          left join b y on y.idx=p.idx and y.cik=r.cik and y.currency=r.currency
          left join links j on j.idx=y.idx)
        select *,case when not same_entity then 'ENTITY'
          when not ordered or n_year!=1 then 'SEQUENCE'
          when no_clock>0 then 'NO_SINGLE_LINK'
          when late>0 then 'RECEIVED_LATE'
          when k>0 and (prior_count is distinct from 1 or prior_end is null) then 'NO_PRIOR_ANCHOR'
          when k>0 and not(prior_end<fy_end and fy_end<now_end and prior_time<fy_time and fy_time<now_time)
             then 'ORDER_REVIEW'
          else 'LINKED' end scope_status from spine""")
    check(q("""select count(*),count(distinct(security_id,d)),sum(n),countif(n!=len(ids) or original is null),
       countif(scope_status='LINKED' and (fy_time>=cutoff or now_time>=cutoff)) from scope""").fetchone()
       ==(210700,210700,660964,0,0),'范围')
def extract(db):
    q=db.execute
    q("""create temp table requests as
       select distinct fy_doc adsh,fy_pkg package,fy_end ddate,'4' qtrs,currency from scope where scope_status='LINKED'
       union select now_doc,now_pkg,now_end,k::varchar,currency from scope where k>0 and scope_status='LINKED'
       union select now_doc,now_pkg,prior_end,k::varchar,currency from scope where k>0 and scope_status='LINKED'""")
    q("""create temp table candidates as with filtered as (
       select regexp_extract(filename,'/([0-9]{4}q[1-4])/hits.parquet$',1) package,adsh,ddate,qtrs,uom,num_line,version,tag,value,footnote,
        case when tag='GrossProfit' then 'gp' when tag in ? then 'rev' else 'cost' end component
       from num where tag in ? and coalesce(segments,'')='' and coalesce(coreg,'')='' and starts_with(version,'us-gaap/'))
       select r.*,f.num_line,f.version,f.tag,f.value,f.footnote,f.component,
       case when regexp_full_match(value,'-?[0-9]+([.][0-9]{1,4})?') then value::decimal(35,4) end val
       from filtered f join requests r using(adsh,package,ddate,qtrs) where f.uom=r.currency""",[REV,REV+COST+['GrossProfit']])
    check(not q("select 1 from candidates where val is null and coalesce(value,'')!='' limit 1").fetchall(),'原件精度')
    q("""create temp table amounts as select r.*,
        if(countif(component='gp')=1,max(val) filter(component='gp'),null) gp,
        if(countif(component='rev')=1,max(val) filter(component='rev'),null) rev,
        if(countif(component='cost')=1,max(val) filter(component='cost'),null) cost,
        max(tag) filter(component='rev') rtag,max(tag) filter(component='cost') ctag,
        max(version) filter(component='gp') gv,max(version) filter(component='rev') rv,max(version) filter(component='cost') cv,
        countif(component='gp') ng,countif(component='rev') nr,countif(component='cost') nc
        from requests r left join candidates using(adsh,package,ddate,qtrs,currency) group by all""")
def compare(db):
    db.execute("""create temp table results as with vals as (
        select s.*,f.gp annual_gp,i.gp current_gp,j.gp comparative_gp,
          f.rev-f.cost annual_flow,i.rev-i.cost current_flow,j.rev-j.cost comparative_flow,
          case when k=0 then f.gp when i.gv=j.gv then f.gp+i.gp-j.gp end reported,
          case when k=0 then annual_flow when i.rv=j.rv and i.cv=j.cv and
           i.rtag=j.rtag and i.ctag=j.ctag and f.rtag=i.rtag and f.ctag=i.ctag then
           annual_flow+current_flow-comparative_flow end derived,
          coalesce(f.gp!=annual_flow,false) or coalesce(i.gp!=current_flow,false) or
          coalesce(j.gp!=comparative_flow,false) leg_conflict
         from scope s left join amounts f on s.scope_status='LINKED' and f.adsh=s.fy_doc and f.package=s.fy_pkg and
           f.ddate=s.fy_end and f.qtrs='4' and f.currency=s.currency
         left join amounts i on s.scope_status='LINKED' and i.adsh=s.now_doc and i.package=s.now_pkg and
           i.ddate=s.now_end and i.qtrs=s.k::varchar and i.currency=s.currency and k>0
         left join amounts j on s.scope_status='LINKED' and j.adsh=s.now_doc and j.package=s.now_pkg and
           j.ddate=s.prior_end and j.qtrs=s.k::varchar and j.currency=s.currency and k>0)
        select *,original-reported direct_delta,original-derived derived_delta,
          case when scope_status!='LINKED' then 'NOT_LINKED'
          when leg_conflict or reported!=derived then 'BASIS_CONFLICT'
          when reported is null and derived is null then 'NO_AMOUNT'
          when coalesce(reported,derived)!=original then 'DIFFERENCE'
          when reported is not null and derived is not null then 'BOTH_EQUAL'
          when reported is not null then 'REPORTED_EQUAL' else 'DERIVED_EQUAL' end outcome,false eligible
          from vals""")
    check(db.execute("""select count(*),count(distinct (security_id,d)),countif(eligible),
      countif(amount_state='BRIDGE_CONFLICT') from results""").fetchone()==(210700,210700,0,196),'回查')
def run():
    guard(OUT,6<<30);OUT.mkdir(parents=True,exist_ok=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        refs=inputs(db);assemble(db);extract(db);compare(db)
        summary=[list(r) for r in db.execute("""select amount_state,outcome,count(*),count(distinct ids),
          countif(last_asset),countif(k=0) from results group by 1,2 order by 1,2""").fetchall()]
        files=persist(db,Path(tmp),[('期间金额','amounts','package,adsh,ddate,qtrs,currency'),
           ('参考行','candidates','package,adsh,ddate,qtrs,currency,num_line'),('历史窗口','results','security_id,d')])
        doc=dict(snapshot=V,manual=VERSION,program=sha(SCRIPT),plan=sha(PLAN),version=RULE,source=refs,policy=POLICY,files=files,
             columns=['amount_state','outcome','observations','distinct_windows','asset_match','annual_only'],summary=summary,
             applied=0,eligible=False)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==v for k,v in files.items()),'独立读回')
        print(REPORT,sha(REPORT),[r for r in summary if r[0]=='BRIDGE_CONFLICT'])
if __name__=='__main__':
    with external_output_lock(M/'财报可见时钟.lock'):run()
