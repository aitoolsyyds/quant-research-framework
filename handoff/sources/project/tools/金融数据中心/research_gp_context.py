"""Bounded accounting hypotheses: bank presentation, distinct sales and cost lines, and gross margin conflict."""
from tempfile import TemporaryDirectory
from center import M,V,guard,check,read,sha,external_output_lock,Path
from evidence import save_new
from governance import WORK,RULE,PLAN
from normalize import connect
from research_gp_presentation import VERSION,INDEX,OUT as P,REPORT as SOURCE,F,BATCH,PROOF,ROLES,POLICY as BASE
from research_gp_presentation_check import OUT as AUD
from research_gp_packages import persist
from research_gp_issuer import REPORT as IDS
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'列报归因'
REPORT=DEST/'收入成本及零值.json'
COST=['CostOfServices','OtherCostOfOperatingRevenue','RoyaltyExpense','CostOfGoodsSoldAmortization',
      'ContractRevenueCost','DirectOperatingCostRoyaltyExpense','DirectOperatingCosts']
REV=['RevenueFromRelatedParties','LicensesRevenue','DevelopmentRevenues','RevenueNotFromContractWithCustomer',
     'RevenueNotFromContractWithCustomerOther','RevenueFromCollaboration']
BANK=['InterestIncomeExpenseAfterProvisionForLoanLoss','NoninterestIncome','InterestIncomeExpenseNet']
POLICY=dict(BASE,目标='区分同表可核实的差额关系、银行收入列报、零成本和未解冲突。不把不等的字段一律当作错误。',
 范围='已出值分支142487个原行，重点为3772个季度差异原行和全部零成本。其余原行作对照。按观察键回查实际使用。',
 输入='原申报、当期合并利润表列报及原数、已有金额核查和引用。保留原版源与程序摘要。',
 判断规则='只有同一申报同一利润表、当期同币种、无分部、可唯一定位的行参与。只看列明的收入成本组成项及扣除拨备前后净利息与非利息收入，精确对照并列出多解。还要查直接毛利。金额相同仅支持差额线索。',
 业务边界='禁止按金额寻找任意组合。无成本标签不能推断经济成本为零，银行收入不能自动视同工业企业毛利。直接毛利冲突单列，保留各口径，未经复核不得覆盖。',
 输出='原行和观察位置、字段与SEC行名、比较金额、差额定位、独立毛利状态、冲突与待核原因。所有结论仅供追查。',
 独立验收='按原件序号复算差异，验证替代关系并用正常对照检验误报。保留不符、零金额、多解、分期和实际时点限制。',
 完成条件='原行唯一，所有旧观察键保留，候选与直接毛利冲突分别披露，全部金额可定位。')
def sources():
    refs={SOURCE:'11894c03a62fd7bdc919f63814c087fd8d2f77f53a8f935988d70c207cf8f3b3',
          INDEX:'106cddac14139536447f826ff8fb9d6f185bc52a7ef001223c99e925add4c498',
          IDS:'bf145828bdb73c7590cfe767f829561d65fe154622aeb7b686f493c8cb2fd9aa'}
    check(all(sha(k)==v for k,v in refs.items()),'来源')
    cfg=read(INDEX);root=read(SOURCE)
    check(root['binding']==sha(INDEX) and set(root['parts'])==set(cfg['targets']),'季包')
    for k,h in root['parts'].items():
        folder=P/k;doc=folder/'回读.json'
        check(sha(doc)==h and read(doc)['binding']==root['binding'],'分区')
        refs[doc]=h
        for n,v in read(doc)['files'].items():refs[folder/n]=v
    for k in ('2013q3','2025q3','2025q4'):
        p=AUD/(k+'.json');a=read(p)
        check(a['source']==root['parts'][k] and a['binding']==sha(INDEX) and not a['applied'],'抽查')
        refs[p]=sha(p)
    for p in [BATCH/'输入与季包.parquet',BATCH/'申报定位.parquet']:
        refs[p]=read(PROOF)['source'][str(p)]
    for k,v in read(ROLES)['files'].items():refs[F/k]=v
    check(all(sha(k)==v for k,v in refs.items()),'原件变化')
    return {str(k):v for k,v in refs.items()}
def tables(db,refs):
    for name,path in [('b',BATCH/'输入与季包.parquet'),('c',BATCH/'申报定位.parquet'),('u',F/'原行用途.parquet'),
                      ('fr',F/'字段与申报.parquet'),('t',F/'逐月字段.parquet')]:
        db.read_parquet(str(path)).create_view(name)
    for name,file in [('pre','列报'),('nums','原数')]:
        db.read_parquet(sorted(k for k in refs if k.endswith('/'+file+'.parquet')),filename=True).create_view(name)
    q=db.execute
    q("""create temp table src as select b.idx,b.ticker,b.security_id,b.cik,b.reportperiod,b.fiscalperiod,b.filed,b.dimension,
        b.revenue::bigint revenue,b.cor::bigint cor,b.gp::bigint gp,b.gp_aligned,b.used_count,b.currency,c.adsh,c.period,c.package,
        c.form,c.gp_check,b.risk,h.rev,h.cost from b join c using(idx) join
        (select distinct idx,rev,cost from u) h using(idx) where b.used_count>0 and b.candidates=1 and c.same_cik
        and c.same_day and c.same_end and c.nciks='1' and c.via='SEC_ID'""")
    q("""create temp table rows_is as select s.idx,s.adsh,p.report,p.line,p.plabel,p.tag,p.version,p.negating,p.ordinality row_p,
         n.ordinality row_n,n.uom,n.value,case when regexp_full_match(n.value,'-?[0-9]+([.][0-9]{1,4})?')
          then n.value::decimal(38,4) end v
         from src s join pre p on s.adsh=p.adsh and p.stmt='IS' and p.inpth='0' and p.period=s.period
          and ends_with(p.filename,'/'||s.package||'/列报.parquet')
         join nums n on n.adsh=s.adsh and n.ddate=s.period and n.tag=p.tag and n.version=p.version
          and s.currency=n.uom and n.qtrs=if(s.dimension='ARQ','1','4') and ends_with(n.filename,'/'||s.package||'/原数.parquet')""")
    check(not q("select 1 from rows_is where value!='' and v is null limit 1").fetchall(),'精度变化')
    q("""create temp table changes as select s.idx,s.adsh,s.ticker,s.gp_check,s.reportperiod,s.package,
         f.component,f.num_line,f.tag,f.version,f.original::bigint original,f.value::decimal(38,4) sec_amount,
         f.original::bigint-f.value::decimal(38,4) delta from src s join fr f using(idx,adsh)
         where f.same_context and f.same_unit and f.total_candidate and ((f.component='cor' and s.cost='DIFFERENT')
           or (f.component='revenue' and s.rev='DIFFERENT'))""")
    check(q("""select count(*),count(distinct (idx,component)),count(distinct idx),countif(delta=0) from changes""").fetchall()
        ==[(3888,3888,3772,0)],'差异分母')
    q("""create temp table named as select x.*,r.report,r.line,r.row_p,r.plabel,r.negating,
       count(r.row_p) over(partition by x.idx,x.component) locators from changes x left join rows_is r on r.idx=x.idx
        and r.row_n+1=x.num_line and r.tag=x.tag and r.version=x.version and r.v=x.sec_amount""")
    q("""create temp table components as select a.idx,a.component,a.report,a.num_line,a.tag,a.plabel,a.original,a.sec_amount,a.delta,
       w.tag extra_tag,w.version,w.plabel extra_label,w.line,w.row_n+1 extra_num_line,w.row_p+1 extra_pre_line,w.v extra_value,
       a.delta=w.v identical, count(*) over(partition by a.idx,a.component,w.tag) multiplicity
       from named a join rows_is w using(idx,report)
       where a.locators=1 and a.negating='0' and w.negating='0' and w.row_n+1!=a.num_line and w.tag!=a.tag
         and a.sec_amount>0 and a.original>0 and w.v>0 and
         ((a.component='cor' and w.tag in ?) or (a.component='revenue' and w.tag in ?))""",[COST,REV])
    q("""create temp table banks as with z as (
        select idx,report,count(*) n,count(distinct tag) tags,
          max(v) filter(tag='InterestIncomeExpenseAfterProvisionForLoanLoss') post_interest,
          max(v) filter(tag='NoninterestIncome') other_income,max(v) filter(tag='InterestIncomeExpenseNet') net_interest,
          list(row_n+1 order by tag,row_n) num_lines,list(row_p+1 order by tag,row_p) pre_lines
        from rows_is where tag in ? and negating='0' and version like 'us-gaap/%' group by 1,2)
        select z.*,s.revenue,s.cor,s.gp,s.package,s.adsh,s.used_count,s.dimension,
          coalesce(n=tags and s.revenue=post_interest+other_income and s.revenue!=0 and other_income!=0 and post_interest!=0,false) post,
          coalesce(n=tags and s.revenue=net_interest+other_income and s.revenue!=0 and other_income!=0 and net_interest!=0,false) before_provision
        from z join src s using(idx)""",[BANK])
    q("""create temp table summary as with banks_by_key as (
        select idx,count(*)=1 and bool_or(post) post,count(*)=1 and bool_or(before_provision) pre_prov from banks group by idx),
        expense as (select idx, countif(identical and multiplicity=1 and component='cor')=1 cost_bridge,
          countif(identical and multiplicity=1 and component='revenue')=1 sales_bridge from components group by idx),
        account as (select idx,countif(tag='GrossProfit' and negating='0' and version like 'us-gaap/%') gp_labels,
          max(v) filter(tag='GrossProfit' and negating='0' and version like 'us-gaap/%') statement_gp,
          countif(tag in ? and v is not null) direct_costs from rows_is group by idx),
        marks as (select b.idx,b.security_id,b.ticker,b.dimension,b.reportperiod,b.fiscalperiod,b.cik,b.currency,b.used_count,
          b.revenue::bigint revenue,b.cor::bigint cor,b.gp::bigint gp,b.risk,s.adsh,s.package,s.rev,s.cost,s.gp_check,
          coalesce(s.rev='DIFFERENT',false) sales_diff,coalesce(s.cost='DIFFERENT',false) cost_diff,
          coalesce(post,false) post,coalesce(pre_prov,false) pre_prov,
          coalesce(cost_bridge,false) cost_bridge,coalesce(sales_bridge,false) sales_bridge,
          gp_labels,statement_gp,direct_costs from b left join src s using(idx) left join banks_by_key using(idx)
          left join expense using(idx) left join account using(idx) where b.used_count>0)
        select *,sales_diff or cost_diff has_gap,
          sales_diff and (post or pre_prov or sales_bridge) named_sales,
          cost_diff and cost_bridge named_cost,
          coalesce(gp_labels=1 and statement_gp!=gp,false) gross_conflict,
          case when cor!=0 then 'NONZERO' when revenue=0 then 'ZERO_REVENUE'
            when post or pre_prov then 'INTEREST_PRESENTATION'
            when cost_diff then 'COST_DISCLOSED_DIFFERENT'
            when direct_costs>0 then 'COST_LINE_REVIEW'
            else 'NO_DECISION' end zero_state,false eligible
          from marks""",[['CostOfSales','CostOfGoodsSold','CostOfRevenue','CostOfGoodsAndServicesSold']])
    q("""create temp table windows as select u.security_id,u.d,u.route,count(*) n,
       countif(s.has_gap) flow_differences,countif(s.named_sales or s.named_cost) named_count,
       countif(s.gross_conflict) gross_conflicts,countif(s.zero_state='INTEREST_PRESENTATION') interest_count,
       countif(s.cor=0 and u.route='ARQ') quarter_zeros,false eligible from u join summary s using(idx,security_id)
       group by 1,2,3""")
    check(q("""select count(*),count(distinct idx),sum(used_count),countif(has_gap),countif(dimension='ARQ' and cor=0)
       from summary""").fetchall()==[(142487,142487,660964,3772,38758)],'原行')
    check(q("""select count(*),count(distinct(w.security_id,w.d)),sum(w.n),countif(w.flow_differences>0),
       countif(w.flow_differences!=coalesce(t.flow_diff,0) or w.quarter_zeros!=t.zero_costs or w.eligible)
       from windows w join t using(security_id,d,route)""").fetchall()==[(210700,210700,660964,11046,0)],'观察键')
def run():
    guard(OUT,6<<30);OUT.mkdir(parents=True,exist_ok=True);refs=sources()
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        tables(db,refs)
        q=lambda s:[list(x) for x in db.execute(s).fetchall()]
        stats=q("""select sales_diff,cost_diff,count(*),countif(post or pre_prov),countif(named_sales),countif(named_cost),
         countif(gross_conflict),countif(gp_check='EQUAL') from summary where has_gap group by 1,2 order by 1,2""")
        zeros=q("select dimension,zero_state,count(*) from summary where cor=0 group by 1,2 order by 1,2")
        patterns=q("""select component,extra_tag,count(*),countif(identical),count(distinct idx) filter(identical) from components
           where multiplicity=1 group by 1,2 order by 1,2""")
        files=persist(db,Path(tmp),[('字段与列报','named','idx,component,row_p'),('成本收入分项','components','idx,component,extra_pre_line,extra_num_line'),
           ('净利息与非息','banks','idx,report'),('原行分组','summary','idx'),('观察依赖','windows','security_id,d')])
        doc=dict(snapshot=V,manual=VERSION,plan=sha(PLAN),version=RULE,program=sha(SCRIPT),policy=POLICY,source=refs,files=files,
           rules=dict(cost=COST,revenue=REV,bank=BANK),stats=stats,zeros=zeros,patterns=patterns,
           columns=['revenue_diff','cost_diff','rows','interest','sales_relation','cost_relation','gp_conflict','gp_equal'],applied=0,eligible=False)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'证据复跑')
        print(REPORT,sha(REPORT),stats,zeros,patterns)
if __name__=='__main__':
    with external_output_lock(M/'财报可见时钟.lock'):run()
