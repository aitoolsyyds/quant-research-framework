"""Find same-period SEC support for the actual original inputs and later reporting variants."""
import tempfile,os
from pathlib import Path
from center import V,M,guard,read,sha,external_output_lock,check
from governance import WORK,RULE,PLAN
from evidence import save_new
from normalize import connect
from filing_versions_used import ROWS,MONTH,REPORT,BIND,REF
from filing_versions_replay import PROOF as BASE_CHECK,POLICY as BASE
from filing_period_audit import files,INDEX as PERIOD,PROOF as REVIEW
from filing_period_index import Z
SCRIPT=Path(__file__)
OUT=WORK/'原披露与后续同项证据'/sha(SCRIPT)[:16]
BINDING=OUT/'字段口径.json'
DIR=OUT/'证据'
FIELDS=DIR/'字段.parquet'
PAIRS=DIR/'同项.parquet'
STATS=DIR/'汇总.json'
TAGS={'assets':['Assets'],'gp':['GrossProfit'],'revenue':['Revenue','Revenues','SalesRevenueNet',
 'RevenueFromContractWithCustomerIncludingAssessedTax','RevenueFromContractWithCustomerExcludingAssessedTax'],
 'cor':['CostOfGoodsAndServicesSold','CostOfGoodsSold','CostOfSales','CostOfRevenue']}
POLICY=dict(BASE,目标='核查实际用到的每个原字段，区分原申报同项证据与后续同一期间的不同金额。',
 范围='全部 142487 个旧试算输入。只查实际用到的季度收入和成本、年度毛利、年度及季度期末资产。直接公司事实仅限已有完整复查的 16 个定位分区。',
 输入='AR 归档、同键快照、MR 同期、SEC 已复验 Companyfacts、原始季包申报号和原始表单。',
 判断规则='原报按 CIK、申报号、实际日期、表单、期末、起始日、币种与数字定位，季 75–105 天、年 350–380 天仅为对照范围。仅当同类匹配项唯一时，再按同标签、同命名空间、相同起止日期及币种查严格更晚且不同申报号的金额。竞争标签及同日不同申报均不直接归因。分项销售不当总收入。',
 业务边界='标签是候选。公司事实及季包同源。历史名称、主体、原始单位、期末重分类、历史真实可见时间与供应商收件时间仍需另证。后续文件不加入历史输入。未找到不证明未披露。',
 容差='原值整数，来源十进制，无宽限。分开记录其他精度、期间与币种。无直接披露的第四季禁止差额补入。',
 输出='逐字段分类，原始与后续候选原文引用、实际旧输入、重述值、附加身份风险及可定位的原始数组位置。',
 独立验收='原始定位记录按 CIK 及期末分组，Python 按申报号、期间、单位和原值逐项重建，按原始位置比对后续明细。',
 完成条件='分母及各字段映射数准确，所有标签和证据状态独立一致。证据定位完成不授予正式资格。')
def config():
    check(sha(BASE_CHECK)=='7ef147bb6d61c09af8ea8af5a325e19d2097ab0bdc743ef21a9a562b17e6fba3'
        and read(BASE_CHECK)['source']==sha(REPORT) and read(REPORT)['rows']==sha(ROWS) and read(REPORT)['months']==sha(MONTH)
        and sha(REVIEW)=='26bbdfde60401408994f9f377fc7f5906e3f47eb1f2c61f63d2f2a41dffc349e' and
        read(REVIEW)['source']==sha(PERIOD),'原件')
    _,cfg,parts=files()
    check(len(parts)==16 and read(REVIEW)['stats']['rows']==3942315,'依据')
    return dict(plan=sha(PLAN),version=RULE,snapshot=V,program=sha(SCRIPT),policy=POLICY,source=sha(BASE_CHECK),
        period=sha(REVIEW),index=sha(Z),archive=cfg['archive'],tags=TAGS,loc=parts,eligible=False)
def build(db,cfg):
    q=db.execute
    for name,p in [('r',str(ROWS)),('loc',list(cfg['loc'].values())),('z',list(read(Z)['parts']))]:
        db.read_parquet(p,hive_partitioning=False).create_view(name)
    q("""create temp table refs as select distinct ordinal,security_id,code,ticker,dimension,date,reportperiod,fiscalperiod,mr_fp,
            currency,issuer_currency,cik,acc,previous_period,span_days,link_state,category,assets,gp,revenue,cor,mr_assets,mr_gp,mr_rev,mr_cor,
            bool_or(reads_assets) over(partition by ordinal) need_balance from r""")
    q("""create temp table base as select a.*,z.original_form,z.amendments,z.possible_id,z.cik zcik,z.security_id zid
        from refs a left join z on z.ticker=a.code and a.date=z.date and a.dimension=z.dimension and a.reportperiod=z.reportperiod and z.field='assets'""")
    check(q("""select count(*),count(distinct ordinal),countif(cik is distinct from zcik or acc is distinct from possible_id
        or security_id is distinct from zid) from base""").fetchone()==(142487,142487,0),'原件索引')
    pieces=[]
    for name,col,condition in [('assets','mr_assets','need_balance'),('gp','mr_gp',"dimension='ARY'"),
                                ('revenue','mr_rev',"dimension='ARQ'"),('cor','mr_cor',"dimension='ARQ'")]:
        pieces.append(f"""select ordinal,security_id,code,ticker,dimension,date,reportperiod,fiscalperiod,mr_fp,
            currency,issuer_currency,cik,acc,original_form,previous_period,span_days,link_state,category,amendments,
            '{name}' item,{name}::bigint old_value,nullif({col},'')::bigint mr_value from base where {condition}""")
    q("create temp table needs as select *,case when item<>'assets' then cast(cast(previous_period as date)+1 as varchar) end begin_day,"
      "case when item='assets' then true when dimension='ARY' then span_days between 350 and 380 else span_days between 75 and 105 end span_ok,"
      "case when mr_fp is null then 'MISSING_KEY' when mr_fp<>fiscalperiod then 'FISCAL_LABEL' when mr_value is null then 'MISSING_FIELD' "
      "when old_value=mr_value then 'SAME' else 'DIFFERENT' end version_status from ("+' union all '.join(pieces)+")")
    q("create temp table tags(item varchar,tag varchar)")
    db.executemany("insert into tags values (?,?)",[(k,v) for k,vs in TAGS.items() for v in vs])
    q("""create temp table eligible_tags as select l.*,t.item,raw_value::decimal(38,8) amount from loc l join tags t using(tag)""")
    q("""create temp table exact_scope as select a.ordinal,a.item,a.old_value,a.mr_value,b.* exclude(item),
         b.filed_day=a.date and b.form_name=a.original_form correct_form,b.unit=a.issuer_currency unit_ok
         from needs a join eligible_tags b using(cik,acc,item)
         where b.end_day=a.reportperiod and b.start_day is not distinct from a.begin_day and a.span_ok""")
    q("""create temp table candidates as select ordinal,item,count(*) same_period,countif(correct_form) correct_report,
        countif(correct_form and unit_ok) in_unit from exact_scope group by 1,2""")
    q("""create temp table single_hit as select v.* from exact_scope v join candidates using(ordinal,item)
         where v.correct_form and v.unit_ok and correct_report=1""")
    q("""create temp table later as select s.ordinal,s.item,b.cik,b.acc,b.filed_day,b.form_name,b.taxonomy_ns,b.tag,b.unit,
        b.position_idx,b.start_day,b.end_day,b.raw_value,b.amount=s.old_value keeps_original,b.amount=s.mr_value matches_mr
        from single_hit s join eligible_tags b using(cik,item,tag,taxonomy_ns,unit,end_day)
        where b.start_day is not distinct from s.start_day and b.filed_day>s.filed_day and b.acc<>s.acc""")
    q("""create temp table evidence as with followup as (
         select ordinal,item,count(*) later_rows,count(distinct acc) later_filings,count(distinct raw_value::decimal(38,8)) later_values,
         countif(matches_mr) new_hits,countif(keeps_original) old_hits,min(filed_day) filter(matches_mr) first_observed
         from later group by 1,2)
         select a.*,coalesce(c.same_period,0) same_period,coalesce(c.correct_report,0) correct_report,coalesce(c.in_unit,0) in_unit,
         s.taxonomy_ns,s.tag,s.unit,s.position_idx,s.raw_value,
         coalesce(b.later_rows,0) later_rows,coalesce(b.later_filings,0) later_filings,coalesce(b.later_values,0) later_values,
         coalesce(b.new_hits,0) new_hits,coalesce(b.old_hits,0) old_hits,b.first_observed,
         case when a.acc is null then 'NO_FILING' when a.span_ok is not true then 'PERIOD_REVIEW'
           when c.same_period is null then 'NO_PERIOD_TAG' when c.correct_report=0 then 'FORM_OR_DATE'
           when c.correct_report>1 then 'MULTIPLE' when c.in_unit=0 then 'UNIT'
           when s.amount=a.old_value then 'ORIGINAL' when a.version_status='DIFFERENT' and s.amount=a.mr_value then 'MR_ONLY'
           else 'AMOUNT_REVIEW' end as support,
         case when a.category is not null or a.link_state<>'P' or a.currency is distinct from a.issuer_currency then true else false end as caution
         from needs a left join candidates c using(ordinal,item) left join single_hit s using(ordinal,item)
         left join followup b using(ordinal,item)""")
def run():
    guard(OUT,5<<30)
    cfg=config();OUT.mkdir(exist_ok=True,parents=True)
    binding=save_new(BINDING,cfg)
    with connect() as db:
        q=db.execute
        build(db,cfg)
        def table(sql):return [list(x) for x in q(sql).fetchall()]
        keys=dict(q("select item,count(*) from evidence group by 1").fetchall())
        check(keys==dict(assets=103376,gp=28538,revenue=113949,cor=113949) and
           q("select count(distinct (ordinal,item)),countif(old_value is null) from evidence").fetchone()==(359812,0),'字段范围')
        by=table("""select item,version_status,support,count(*),countif(caution),countif(new_hits>0),countif(later_values>1)
            from evidence group by 1,2,3 order by 1,2,3""")
        shift=table("""select item,count(*),countif(support='ORIGINAL'),countif(support='ORIGINAL' and new_hits>0),
             countif(support='MR_ONLY'),countif(caution),countif(support='ORIGINAL' and new_hits>0 and later_values=1 and not caution)
             from evidence where version_status='DIFFERENT' group by 1 order by 1""")
        summary=dict(q("select support,count(*) from evidence group by 1").fetchall())
        n=q("select count(*) from later").fetchone()[0]
        check(n==q('select sum(later_rows) from evidence').fetchone()[0] and
              not q('select 1 from evidence where first_observed<=date limit 1').fetchone(),'先后')
        if not DIR.exists():
            with tempfile.TemporaryDirectory(dir=OUT) as tmp:
                stage=Path(tmp)/'stage';stage.mkdir()
                for t,p,order in [('evidence',FIELDS,'ordinal,item'),('later',PAIRS,'ordinal,item,acc,position_idx')]:
                    q(f"copy (select * from {t} order by {order}) to '{stage/p.name}' (format parquet,compression zstd)").fetchall()
                doc=dict(program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,binding=binding,fields=sha(stage/FIELDS.name),
                    pairs=sha(stage/PAIRS.name),keys=keys,counts=by,shift=shift,summary=summary,later=n,eligible=False,corrected=0)
                save_new(stage/STATS.name,doc);guard(OUT,4<<30);os.rename(stage,DIR)
        d=read(STATS)
        check(d['binding']==binding and d['counts']==by and d['keys']==keys and d['shift']==shift and d['summary']==summary and d['later']==n,'汇总')
        for t,p,k in [('evidence',FIELDS,'fields'),('later',PAIRS,'pairs')]:
            check(sha(p)==d[k] and q(f"""select count(*) from ((select * from {t} except all select * from read_parquet(?))
                union all (select * from read_parquet(?) except all select * from {t}))""",[str(p),str(p)]).fetchone()==(0,),'明细')
        print(sha(STATS),keys,summary,n,shift,flush=True)
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
