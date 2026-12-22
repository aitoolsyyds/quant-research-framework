"""Separate date, competing line items, cumulative matches and arithmetic leads for every original gap."""
from collections import Counter
from pathlib import Path
from center import M,V,guard,read,sha,check,external_output_lock
from governance import WORK,PLAN,RULE
from normalize import connect
from evidence import save_new
from filing_flow_links import INDEX,USES,REPORT as ORIGINAL,SCOPE
from filing_flow_link_check import PROOF,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'差异科目期间与时间归因线索'/sha(SCRIPT)[:16]
MATCH=OUT/'逐个匹配.parquet'
ROWS=OUT/'逐字段.parquet'
REPORT=OUT/'汇总.json'
POLICY=dict(BASE,目标='逐字段检验同报表累计数、同一期间业务分项、另列项目、早期或后期的同名金额和历史引用。',
 判断规则='同注册号、命名空间、币种和期末。只把同号同日同表单同起点其他科目视作分项线索。差额、原值和候选必须非零才作金额分解。同一标签同期间不同申报号按日期分开。同日顺序未知。保留所有重叠线索。标识商品销售成本加服务成本、合同收入加合同外收入两种预先定义的组合。',
 独立验收='以十进制按原件定位键复算所有关系，核对全部字段包含未匹配项、披露版本方向及历史使用。全部只作核验线索。')
def prepare(db):
    verify=read(PROOF)
    check(sha(PROOF)=='08562a8ae1f65caa7cddffc29b72529da15cc47bb687888d65a4a2e5bb6baa36' and
        verify['source']==sha(ORIGINAL) and sha(SCOPE)==read(ORIGINAL)['binding'] and read(SCOPE)['index']==sha(INDEX) and
        read(SCOPE)['uses']==sha(USES) and all(sha(Path(p))==h for p,h in verify['parts'].items()),'来源')
    for name,file in [('i',str(INDEX)),('u',str(USES)),('f',list(verify['parts']))]:
        db.read_parquet(file,hive_partitioning=False).create_view(name)
def run():
    import tempfile,os
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,tempfile.TemporaryDirectory(dir=OUT) as tmp:
        q=db.execute;prepare(db)
        check(q("select count(*) from f where not regexp_full_match(val,'[-+]?[0-9]+(\\.[0-9]{1,8})?')").fetchall()[0]==(0,),'精度')
        q("""create temp table matches as
         with facts as (select i.ticker,i.dimension,i.date,i.reportperiod,i.item,i.ar,i.mr,i.amount,i.tag original_tag,
           f.cik,f.ns,f.currency,f.tag,f.pos,f.acc,f.pub,f.form,f.begin_day,f.val, f.val::decimal(38,8) x,
           case when i.acc<>f.acc and i.tag=f.tag and i.begin_day=f.begin_day then
              case when f.pub>i.date then 'LATER' when f.pub<i.date then 'EARLIER' when f.pub=i.date then 'SAME_DAY' end
             when i.acc=f.acc and i.date=f.pub and i.original_form=f.form then
               case when i.tag=f.tag and f.begin_day<i.begin_day then 'LONGER'
                    when i.tag<>f.tag and f.begin_day=i.begin_day then 'COMPANION'
                    when i.tag=f.tag and f.pos=i.pos and i.begin_day=f.begin_day then 'ANCHOR' end end rel
          from i join f using(cik,ns,currency,reportperiod)),
         marked as (select *,x=ar equals_ar,x=amount equals_sec,coalesce(x=mr,false) equals_mr,
            rel='COMPANION' and ar<>0 and amount<>0 and x=ar-amount add_to_sec,
            rel='COMPANION' and ar<>0 and amount<>0 and x=amount-ar subtract_from_sec
          from facts where rel is not null)
         select * exclude(ar,mr,x,amount,original_tag),
           case when add_to_sec and original_tag='CostOfGoodsSold' and tag='CostOfServices' then 'GOODS_SERVICES'
             when add_to_sec and original_tag='RevenueFromContractWithCustomerExcludingAssessedTax'
                    and tag='RevenueNotFromContractWithCustomer' then 'CONTRACT_OTHER' end composition
         from marked where rel<>'COMPANION' or (equals_ar and ar<>0) or add_to_sec or subtract_from_sec""")
        q("""create temp table rollup as
          with m as (select ticker,dimension,date,reportperiod,item,
           countif(rel='ANCHOR' and equals_sec and not equals_ar) anchors,
           countif(rel='LATER') later,countif(rel='LATER' and equals_ar) later_ar,
           countif(rel='LATER' and equals_sec) later_sec,countif(rel='LATER' and equals_mr) later_mr,
           min(pub) filter(rel='LATER' and equals_ar) first_later_ar,
           countif(rel='EARLIER') earlier,countif(rel='SAME_DAY') same_day,
           countif(rel='LONGER') longer,countif(rel='LONGER' and equals_ar) longer_ar,
           countif(rel='COMPANION' and equals_ar) companion_ar,countif(add_to_sec) additions,
           countif(subtract_from_sec) subtractions,count(composition) defined_pair
           from matches group by 1,2,3,4,5),
          h as (select ticker,dimension,date,reportperiod,item,count(*) n from u group by 1,2,3,4,5)
          select i.*,m.* exclude(ticker,dimension,date,reportperiod,item),coalesce(h.n,0) historic_reads,
            (later_ar>0)::int+(longer_ar>0)::int+(companion_ar>0)::int+(additions+subtractions>0)::int lead_types
          from i join m using(ticker,dimension,date,reportperiod,item) left join h using(ticker,dimension,date,reportperiod,item)""")
        check(q("""select count(*),sum(historic_reads),countif(anchors<>1),countif(later_ar>0 and first_later_ar<=date)
          from rollup""").fetchall()[0]==(28153,30200,0,0),'复核范围')
        counts=dict(q("select rel,count(*) from matches group by 1").fetchall())
        sums={k:q("select count(*) from rollup where "+cond).fetchall()[0][0] for k,cond in
          dict(usage='historic_reads>0',defined='defined_pair>0',later_ar='later_ar>0',later_sec='later_sec>0',both='later_sec>0 and later_ar>0',
            earlier='earlier>0',same_day='same_day>0',longer_ar='longer_ar>0',alt='companion_ar>0',delta='additions+subtractions>0',
            multi='lead_types>1',none='lead_types=0',priority='priority is not null',used_priority='priority is not null and historic_reads>0').items()}
        files={}
        for table,out,keys in [('matches',MATCH,'ticker,dimension,date,reportperiod,item,rel,tag,pos'),('rollup',ROWS,'ticker,dimension,date,reportperiod,item')]:
            if not out.exists():
                p=Path(tmp)/out.name
                q('copy (select * from '+table+' order by '+keys+') to ? (format parquet,compression zstd)',[str(p)]).fetchall()
                os.rename(p,out)
            check(q('select count(*) from ((select * from '+table+' except all select * from read_parquet(?)) union all (select * from read_parquet(?) except all select * from '+table+'))',
                [str(out)]*2).fetchall()[0][0]==0,'回读')
            files[str(out)]=sha(out)
    result=dict(version=RULE,snapshot=V,plan=sha(PLAN),policy=POLICY,source=sha(PROOF),program=sha(SCRIPT),files=files,
       counts=counts,summary=sums,eligible=False,corrected=0)
    print(save_new(REPORT,result),counts,sums)
    check(read(REPORT)==result,'汇总')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
