"""Trace the actual GP input roles, retaining SEC tag choices. Never compute a ratio or issue release eligibility."""
from collections import Counter
from tempfile import TemporaryDirectory
from center import M,V,guard,check,read,sha,external_output_lock,Path
from evidence import save_new
from governance import WORK,RULE,PLAN
from normalize import connect
from research_gp_packages import persist
from research_gp_early import REPORT as EARLY
from research_gp_package_check import REPORT as PROOF,LOC,BATCH,ORIGINAL,VERSION,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'真实读取字段'
REPORT=DEST/'分支字段对账.json'
REVENUE=['Revenue','RevenueFromContractWithCustomerExcludingAssessedTax','RevenueFromContractWithCustomerIncludingAssessedTax',
         'Revenues','SalesRevenueNet','SalesRevenueGoodsNet','SalesRevenueServicesNet']
COST=['CostOfGoodsAndServicesSold','CostOfGoodsSold','CostOfRevenue','CostOfSales']
POLICY=dict(BASE,目标='按已存在的年度和季度分支追踪实际读取的字段，保留候选明细和所有限制。',
 范围='仅对210700个有数值的旧观察键检查输入。其余136242个观察键和较早备选见前置核验，资格与时点仍单独核验。',
 输入='实际使用的版本脚本与公式、分支序号、冻结财报原行、SEC申报与季度资料。未运行历史公式。',
 判断规则='年度读取当期毛利与资产。季度读取四季的收入和成本，仅读取末季资产。只对同一申报、同币种、匹配期间的直接标签计数。分部及组成项不替代报告合计。保留全部多值候选，不挑相同值凑通过。',
 输出='按原行、申报号标记报告标签和实际金额，另按观察键保存所有依赖与直接比对状态。原行与复用引用次数分开。',
 业务边界='金额相同不证明定义、会计主体、时点、许可或可用于研究。合并、跨期、标签不同、无直接披露与数值冲突另计。第四季无直接标签时保留追查。',
 独立验收='按Python遍历对应回查季度顺序、原行、字段角色、资产位置与覆盖，核对两版时钟风险及晚到原件。旧试算仅供证明依赖，不用于训练。',
 完成条件='原引用、原行和观察键全覆盖，无遗漏和多计。独立验收与授权另行判断。')
def sources():
    root=SCRIPT.resolve().parents[2]
    stage=root/'因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
    op=stage/'D_JKP流量比率算子_v10'
    refs={root/'tools/历史因子批次/gp_history.py':'e1270f1a3829a45117b4139156664dcc2007001c47857e72a6f1280e3fb6c78d',
          op/'flow_context.py':'20685b81e59a704176fac3775825835cb052d926063d022cc16497c74479cc06',
          op/'operators.py':'2cd58ba8b85cc3b2ea5d19b84779648f4d1d4bb2c290d06b05988199ca8bb938',
          stage/'D_JKP共享余额算子_v5/context_v5_1.py':'51ac338d642fd74d230e5f4ea968b72e3338ebf7617ce35adfebc384d08f3ae1',
          PROOF:'ee4ae05f415057c0c62126d5977b8488d110e2ed61a27fc9ad677a56aad3d28a',
          EARLY:'1d87cf7f756af9e7c6a3b381f5d246492ff62bc5ce4a632582d05d1fa9e27eaf'}
    check(all(sha(k)==v for k,v in refs.items()),'实际公式或回执变化')
    return {str(k):v for k,v in refs.items()}
def create(db):
    paths=read(PROOF)['source']
    q=db.execute
    q("set timezone='UTC'")
    for name,p in [('b',BATCH/'输入与季包.parquet'),('l',BATCH/'申报定位.parquet'),('o',ORIGINAL/'观察与限制.parquet')]:
        check(sha(p)==paths[str(p)],'来源')
        db.read_parquet(str(p)).create_view(name)
    files=sorted(k for k in paths if k.endswith('/hits.parquet'))
    check(len(files)==71 and all(sha(Path(k))==paths[k] for k in files),'季度包')
    db.read_parquet(files,filename=True).create_view('num')
    q("""create temp table observed as select security_id,d,cutoff,route,ids,disputed,missing_count,ambiguous,versions,
       revisions,joint,form_review,has_late,input_mask,venue_hold from o where phase='FINITE'""")
    q("""create temp table slots as select security_id,d,route,ids[-1] final_id,unnest(ids) idx from observed""")
    q("""create temp table relevant as select b.idx,b.risk,l.adsh,l.package,l.period,b.cik,b.currency,b.revenue,b.cor,
       b.fiscalperiod,b.ticker,b.reportperiod,b.filed,b.used_count,b.candidates,l.same_cik,l.same_day,l.same_end,l.nciks,l.form
       from b join l using(idx) where b.used_count>0 and b.dimension='ARQ' and l.via='SEC_ID' and l.package is not null""")
    q("""create temp table facts as with flat as (
       select regexp_extract(filename,'/([0-9]{4}q[1-4])/hits.parquet$',1) package,adsh,num_line,tag,version,ddate,uom,qtrs,
        value,footnote,if(tag in ?,'revenue','cor') component
       from num where tag in ? and qtrs='1' and coalesce(segments,'')='' and coalesce(coreg,'')=''
        and split_part(version,'/',1) in ('us-gaap','ifrs'))
       select x.idx,x.currency,n.*,if(component='revenue',x.revenue,x.cor) original,
        tag not in ('SalesRevenueGoodsNet','SalesRevenueServicesNet') total_candidate,
        x.candidates=1 and x.same_cik and x.same_day and x.same_end and x.nciks='1' same_context,
        n.uom=x.currency same_unit,
        case when regexp_full_match(n.value,'-?[0-9]+([.][0-9]{1,4})?') then
           n.value::decimal(38,4)=original::decimal(38,4) end matches_value
       from relevant x join flat n on x.adsh=n.adsh and x.package=n.package and n.ddate=x.period""",[REVENUE,REVENUE+COST])
    check(not q("select idx from facts where value!='' and matches_value is null limit 1").fetchall(),'金额精度')
    q("""create temp table comparison as with agg as (select idx,component,count(*) tags,
       countif(same_context and total_candidate and same_unit) comparable,
       countif(same_context and total_candidate and same_unit and matches_value) consistent,
       countif(same_context and total_candidate and same_unit and not matches_value) different
       from facts group by idx,component)
       select idx,component,tags,case when comparable=0 then 'OTHER_CONTEXT' when comparable>1 then 'MULTIPLE'
         when consistent=1 then 'EQUAL' when different=1 then 'DIFFERENT' else 'EMPTY' end result from agg""")
    q("""create temp table uses as select s.*,b.reportperiod,b.fiscalperiod,b.asset_aligned,b.gp_aligned,b.q4,
       s.idx=s.final_id last_period,b.risk,b.used_count,b.cor='0' zero_cost,
       case when route='ARQ' then coalesce(r.result,'NO_DIRECT_TAG') end rev,
       case when route='ARQ' then coalesce(c.result,'NO_DIRECT_TAG') end cost,
       case when route='ARY' then b.gp_aligned else coalesce(r.result='EQUAL' and c.result='EQUAL',false) end flow_match
       from slots s join b on s.idx=b.idx and b.security_id=s.security_id and s.route=b.dimension
       and if(s.route='ARY',b.gp!='',b.revenue!='' and b.cor!='')
       left join comparison r on r.idx=s.idx and r.component='revenue'
       left join comparison c on c.idx=s.idx and c.component='cor'""")
    q("""create temp table trace as with checks as (select security_id,d,count(*) n,bool_and(flow_match) flow_all,
       bool_and(asset_aligned) filter(last_period) last_asset,countif(zero_cost and route='ARQ') zero_costs,
       countif(rev='DIFFERENT' or cost='DIFFERENT') flow_diff,
       countif(risk!='BATCH') priority,
       countif(idx in (1510226,3117536)) digihost_q4
       from uses group by 1,2)
       select *,flow_all and last_asset direct_match,false eligible from observed join checks using(security_id,d)""")
def verify(db):
    q=lambda s:db.execute(s).fetchall()
    check(q("""select count(*),count(distinct (security_id,d)),sum(n),countif(n!=len(ids)),countif(eligible)
      from trace""")==[(210700,210700,660964,0,0)],'分母')
    check(not q("""select idx from uses group by idx having count(*)!=max(used_count) limit 1"""),'用量')
    facts={idx:(sid,dim,period,fp,a,g) for idx,sid,dim,period,fp,a,g in q("""select idx,security_id,dimension,reportperiod,
        fiscalperiod,asset_aligned,gp_aligned from b where used_count>0""")}
    comp={(idx,k):s for idx,k,s in q("select idx,component,result from comparison")}
    used=Counter();summary=Counter()
    for sid,route,ids,flow,asset in q('select security_id,route,ids,flow_all,last_asset from trace'):
        rows=[facts[i] for i in ids]
        check(all(v[0]==sid and v[1]==route for v in rows) and rows[-1][4]==asset,'期末资产')
        used.update(ids)
        if route=='ARY':
            check(len(rows)==1 and rows[0][5]==flow,'年度来源')
        else:
            seq=[int(v[3][:4])*4+int(v[3][-1]) for v in rows]
            check(len(rows)==4 and seq==list(range(seq[0],seq[0]+4)) and all(x[2]<y[2] for x,y in zip(rows,rows[1:])),'四季顺序')
            check(flow==all(comp.get((i,k))=='EQUAL' for i in ids for k in ('revenue','cor')),'季度引用')
        summary[route]+=1
    check(set(used)==set(facts) and summary=={'ARQ':150088,'ARY':60612},'全原行')
    return [list(r) for r in q("""select route,count(*),sum(n),countif(last_asset),countif(flow_all),countif(direct_match),
      countif(flow_diff>0),countif(zero_costs>0),countif(digihost_q4>0) from trace group by 1 order by 1""")]
def run():
    guard(OUT,4<<30);OUT.mkdir(parents=True,exist_ok=True)
    refs=sources()
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        create(db);stats=verify(db)
        files=persist(db,Path(tmp),[('字段与申报','facts','idx,adsh,num_line'),('原行用途','uses','security_id,d,idx'),('逐月字段','trace','security_id,d')])
        checks=[list(x) for x in db.execute('select component,result,count(*) from comparison group by all order by 1,2').fetchall()]
        doc=dict(snapshot=V,manual=VERSION,program=sha(SCRIPT),plan=sha(PLAN),version=RULE,policy=POLICY,source=refs,files=files,
          columns=['branch','keys','uses','last_asset','flow','both','flow_amount_difference','any_zero_cost','dgxx_q4'],stats=stats,
          checks=checks,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'读回')
        print(REPORT,sha(REPORT),stats,checks)
if __name__=='__main__':
    with external_output_lock(M/'财报可见时钟.lock'):run()
