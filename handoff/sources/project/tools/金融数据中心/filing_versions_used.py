"""Reconcile the complete set of used filing inputs. Never calculate a score or substitute a later version."""
import tempfile,os
from pathlib import Path
from center import V,M,guard,read,sha,external_output_lock,check
from governance import WORK,RULE,PLAN
from evidence import save_new
from normalize import connect
from filing_quarter_links import DATA as LINKS, PROOF as CHECK, HIST,RESULT,SCOPE,REF,POLICY as BASE
from filing_gp_checks import PROOF as GP_PROOF,DATA as GP,REPORT as GP_DOC
from filing_actual_check import PROOF as REPLAY
SCRIPT=Path(__file__)
OUT=WORK/'全归档披露与重述输入对照'/sha(SCRIPT)[:16]
BIND=OUT/'范围.json'
DIR=OUT/'证据'
ROWS=DIR/'输入行.parquet'
MONTH=DIR/'证券月.parquet'
REPORT=DIR/'汇总.json'
POLICY=dict(BASE,目标='对全部有值的归档输入逐次比较原包及快照同一披露键、再与重述字段对照。核对历史报告期的资产与实际毛利构成。',
 范围='132 月、210700 个旧试算有值证券月、660964 次使用、142487 个原始输入序号。包括 7y 条件范围以外的所有季度、年报、资产与改名线索。',
 输入='冻结原包四键、版本映射、逐月输入及独立复核、全部财报分区、毛利索引、7y 已定位字段。',
 判断规则='先按原披露日期和期末核对四项原字段。改名通过主档只作为候选。按相同期末和财季比较重述数据。对年度只读毛利，季度分别读收入、成本。毛利差额按年度或四季汇总。期末资产独立对照。金额用整数，财季、币种、主体、缺键及无值分开。',
 业务边界='金额差额仅作版本敏感性核查。无实际时点、币种或历史主体确证，不据此认定原披露错误或改算结果。重述数据绝不回填旧记录。',
 输出='逐次原始输入、月度归并、同键四字段差别、旧筛查分组、改名与名册币种差别。',
 独立验收='从旧归档输入列表、快照和原始值重新拼装每月的年度或四个季度及期末资产，按字段核对选择和月度差额。',
 完成条件='逐次、逐月计数相等，四字段和同键差别可回查，未知明确隔离，不授予资格。')
def scope():
    meta=read(REF)
    check(sha(CHECK)=='5b3bb10ad1a7b5959b03a01033f92a466b1202bb45f1a39bbbd6c48390a7fd3a'
        and read(CHECK)['data']==sha(LINKS) and read(CHECK)['ref']==sha(REF)
        and sha(REPLAY)=='71210a7cf75a631d9be115e6521709915af442e2faf279c12fe18b6b969d3c24'
        and read(REPLAY)['source']==sha(RESULT) and read(RESULT)['data']==sha(HIST)==read(CHECK)['archive']
        and sha(GP_PROOF)=='36e0d4cda78258039470574455a24d7358960b42c8ac572bcb7b6592d6384968'
        and read(GP_PROOF)['source']==sha(GP_DOC) and read(GP_DOC)['data']==sha(GP),'复验')
    parts=read(SCOPE)['parts']
    check(len(meta['months'])==132 and len(parts)==37 and sha(Path(meta['fact']['path']))==meta['fact']['sha256']
          and all(sha(Path(k))==v for k,v in {**parts,**meta['months']}.items()),'依赖')
    return dict(program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,policy=POLICY,source=sha(CHECK),
        gp=sha(GP_PROOF),scope=sha(SCOPE),actual=sha(REPLAY),parts=parts,eligible=False)
def build(db):
    q=db.execute
    for name,paths in [('links',str(LINKS)),('h',str(HIST)),('gp_ref',str(GP)),('old',read(REF)['fact']['path']),('f',list(read(SCOPE)['parts']))]:
        db.read_parquet(paths,hive_partitioning=False).create_view(name)

    q("""create temp table needed as select distinct h.ordinal, h.security_id, h.category, coalesce(h.candidate,old.ticker) code,old.ticker,old.dimension,old.reportperiod, old.date, old.fiscalperiod,old.gp,old.revenue,old.cor,old.assets,old.currency
    from h join old using(ordinal,security_id) where reads_gp or reads_revenue_cor""")
    q("""create temp table paired as select n.*,a.ticker matched, a.fiscalperiod current_fp,a.gp current_gp,a.revenue current_rev,a.cor current_cor,a.assets current_assets,
    m.ticker mr_ticker,m.date mr_date,m.fiscalperiod mr_fp,m.gp mr_gp,m.revenue mr_rev,m.cor mr_cor,m.assets mr_assets,
    g.state,g.security_id issuer_id,g.currency issuer_currency,g.cik,g.acc,g.previous_period,g.span_days,g.link_state from needed n
    left join f a on n.code=a.ticker and n.dimension=a.dimension and n.date=a.date and n.reportperiod=a.reportperiod
    left join f m on n.code=m.ticker and m.dimension=if(n.dimension='ARQ','MRQ','MRY') and m.reportperiod=n.reportperiod
    left join gp_ref g on n.code=g.ticker and n.dimension=g.dimension and n.date=g.date and n.reportperiod=g.reportperiod""")

    q("""create temp table delta as
    select h.observation_date,h.dependency,h.reads_assets,h.reads_gp,h.reads_revenue_cor,p.*,
    l.comparison prior_flag,
    case when mr_ticker is null then 'MISSING_KEY' when mr_fp<>p.fiscalperiod then 'FISCAL_LABEL'
     when reads_gp and mr_gp='' or reads_revenue_cor and (mr_rev='' or mr_cor='') then 'MISSING_FIELD'
     when reads_gp and p.gp<>p.mr_gp or reads_revenue_cor and (p.revenue<>mr_rev or p.cor<>mr_cor) then 'DIFFERENT' else 'SAME' end as flow,
    case when not reads_assets then 'NOT_USED' when mr_ticker is null then 'MISSING_KEY' when mr_fp<>p.fiscalperiod then 'FISCAL_LABEL'
     when mr_assets='' then 'MISSING_FIELD' when p.assets<>p.mr_assets then 'DIFFERENT' else 'SAME' end as balance,
    case when reads_gp then nullif(p.gp,'')::bigint-nullif(mr_gp,'')::bigint else
      (nullif(p.revenue,'')::bigint-nullif(mr_rev,'')::bigint)-(nullif(p.cor,'')::bigint-nullif(mr_cor,'')::bigint) end as gp_diff
    from h join paired p using(security_id,ordinal) left join (select security_id,ordinal,observation_date,comparison from links) l using(security_id,ordinal,observation_date)
    where h.reads_gp or h.reads_revenue_cor""")

    q("""create temp table month_summary as select security_id,observation_date,min(dimension) as branch,
    case when bool_or(prior_flag='DIFFERENT') then 'DIFF' when bool_or(prior_flag='FISCAL_LABEL') then 'FP' when count(prior_flag)>0 then 'SAME' else 'OUT' end prior_group,
    case when bool_or(flow not in ('SAME','DIFFERENT')) then 'HOLD' when sum(gp_diff)<>0 then 'CHANGED' when bool_or(flow='DIFFERENT') then 'CANCEL' else 'SAME' end kind,
    max(balance) filter(reads_assets) as asset_status, bool_or(category is not null) as alias_flag,bool_or(currency is distinct from issuer_currency) as unit_flag,
    count(*) as n,countif(reads_assets) as ends,countif(flow='DIFFERENT') as flow_diff,
    case when bool_and(flow in ('SAME','DIFFERENT')) then sum(gp_diff)::bigint end as gross_delta
    from delta group by 1,2""")
def run():
    guard(OUT,6<<30)
    cfg=scope();OUT.mkdir(exist_ok=True,parents=True)
    binding=save_new(BIND,cfg)
    with connect() as db:
        build(db);q=db.execute
        def table(sql):return [list(x) for x in q(sql).fetchall()]
        match=table("""select category is not null,count(*),countif(matched is null),countif(issuer_id is distinct from security_id),
            countif(fiscalperiod is distinct from current_fp),
            countif((gp,revenue,cor,assets) is distinct from (current_gp,current_rev,current_cor,current_assets)),
            countif(currency is distinct from issuer_currency) from paired group by 1 order by 1""")
        check([x[:6] for x in match]==[[False,142252,0,0,0,0],[True,235,0,0,0,0]],'四键、永久号和金额')
        check(q("""select count(*),count(distinct (security_id,observation_date,ordinal)),count(distinct ordinal),
            countif(prior_flag is not null),countif(prior_flag<>flow),countif(reads_assets),countif(reads_gp),countif(reads_revenue_cor),
            countif(reads_assets and assets='' or reads_gp and gp='' or reads_revenue_cor and (revenue='' or cor=''))
            from delta""").fetchone()==(660964,660964,142487,102929,0,210700,60612,600352,0),'输入范围')
        check(q("""select count(*),countif(ends<>1 or n<>if(branch='ARY',1,4)),countif(kind='HOLD' and gross_delta is not null)
            from month_summary""").fetchone()==(210700,0,0),'证券月')
        matrices=table("""select prior_group,kind,count(*),countif(asset_status='DIFFERENT'),countif(alias_flag),countif(unit_flag)
          from month_summary group by 1,2 order by 1,2""")
        totals=table("""select kind,asset_status,count(*),countif(alias_flag or unit_flag) from month_summary group by 1,2 order by 1,2""")
        changes=table("""select dimension,flow,count(*),count(distinct ordinal),countif(gp_diff=0),countif(reads_assets and balance='DIFFERENT')
          from delta group by 1,2 order by 1,2""")
        if not DIR.exists():
            with tempfile.TemporaryDirectory(dir=OUT) as tmp:
                stage=Path(tmp)/'stage';stage.mkdir()
                for f,t in [(ROWS,'delta'),(MONTH,'month_summary')]:
                    order='security_id,observation_date'+(',ordinal' if f==ROWS else '')
                    q(f"copy (select * from {t} order by {order}) to '{stage/f.name}' (format parquet,compression zstd)").fetchall()
                r=dict(binding=binding,program=sha(SCRIPT),snapshot=V,plan=sha(PLAN),version=RULE,ar=match,matrix=matrices,
                    changes=changes,totals=totals,rows=sha(stage/ROWS.name),months=sha(stage/MONTH.name),eligible=False,corrected=0)
                save_new(stage/REPORT.name,r)
                guard(OUT,4<<30);os.rename(stage,DIR)
        result=read(REPORT)
        check(result['binding']==binding and result['matrix']==matrices and result['totals']==totals and
            result['changes']==changes and result['ar']==match,'汇总')
        for f,t,k in [(ROWS,'delta','rows'),(MONTH,'month_summary','months')]:
            check(result[k]==sha(f) and q(f"""select count(*) from ((select * from {t} except all select * from read_parquet(?))
              union all (select * from read_parquet(?) except all select * from {t}))""",[str(f),str(f)]).fetchone()==(0,),'逐行回读')
        print(sha(REPORT),match,matrices,totals,flush=True)
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
