"""Test the annual-minus-interim explanation for fourth-quarter discrepancies without correcting them."""
import tempfile,os
from pathlib import Path
from center import V,M,guard,read,sha,external_output_lock,check
from governance import WORK,RULE,PLAN
from evidence import save_new
from normalize import connect
from filing_versions_used import BIND,ROWS,REPORT
from filing_versions_facts import STATS,FIELDS,BINDING,config
from filing_versions_qa import PROOF as QA,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'四季度原报与跨期差额'/sha(SCRIPT)[:16]
FREEZE=OUT/'口径.json'
DIR=OUT/'证据'
ALL=DIR/'四季度.parquet'
YTD=DIR/'原件差额.parquet'
ANNUAL=DIR/'年度定位.parquet'
LINKS=DIR/'旧引用.parquet'
SUMMARY=DIR/'覆盖.json'
POLICY=dict(BASE,目标='全库原报第四季度复核。定位原年报直接季度值与前期累计差额是否支持不同金额。',
 范围='固定快照 37 分区所有 ARQ 第四季，包括期末或对应年报异常。单列旧试算实际引用的 Q4 季度收入及成本。原始披露和重述不混合。',
 判断规则='同代码财年、同一日同报告期的年报减严格早于该申报日的前三个原报季度。首版和末版分别算，无候选不补。再从 SEC 在同一申报内用相同标签、期间、命名空间与单位取全年和第四季，按相同起始日、同一主体、标签与单位取此前九个月累计。所有候选保留，分别比较，重复不取最接近者。',
 业务边界='年减累计、年减三季仅证明数值关系。版本、主体和会计口径可能不同。单个季度报告后续公开的数字不能自动覆盖历史。缺少独立取证和计量依据不更正。',
 输出='按全部四季度、历史涉及字段和同标签申报对分别列示，负数、符号逆转、年表缺失、前期不完整、财季冲突及反例分开。',
 独立验收='用原始季度列表在每个申报日前重查年报、首版和末版，另逐申报配对同一期间的公司事实。用 DLHC 证明各单季相加与九个月累计不可互替。')
def setup():
    check(sha(QA)=='62d93f8fa0956a71869e37f49be6e0f5dd8c1a6805df888cc5c7dcdb7dc8f8bd'
        and read(QA)['source']==sha(STATS) and read(STATS)['fields']==sha(FIELDS) and read(STATS)['binding']==sha(BINDING)
        and sha(ROWS)==read(REPORT)['rows'] and read(REPORT)['binding']==sha(BIND),'输入')
    cfg=config()
    check(cfg==read(BINDING) and all(sha(Path(k))==v for k,v in read(BIND)['parts'].items()),'范围')
    return dict(snapshot=V,version=RULE,plan=sha(PLAN),program=sha(SCRIPT),policy=POLICY,source=sha(QA),raw=sha(BIND),eligible=False)
def tables(db):
    q=db.execute
    for name,ps in [('raw',list(read(BIND)['parts'])),('f',str(FIELDS)),('loc',list(read(BINDING)['loc'].values())),('x',str(ROWS))]:
        db.read_parquet(ps,hive_partitioning=False).create_view(name)
    q("""create temp table suspects as select * from f where dimension='ARQ' and right(fiscalperiod,2)='Q4' and item in ('revenue','cor')""")
    q("""
create temp table flow as select ticker,dimension,date,reportperiod,left(fiscalperiod,4) as fy,right(fiscalperiod,2) as fp,
 nullif(revenue,'')::bigint revenue,nullif(cor,'')::bigint cor,nullif(gp,'')::bigint gp
 from raw where dimension in ('ARQ','ARY');
create temp table anchor as select a.ticker,a.date,a.reportperiod,a.fy,a.revenue,a.cor,a.gp,y.date is not null has_annual,
 y.revenue as yr,y.cor as yc,y.gp as yg
 from flow a left join flow y on y.ticker=a.ticker and a.date=y.date and a.fy=y.fy and a.reportperiod=y.reportperiod and y.dimension='ARY'
 where a.dimension='ARQ' and a.fp='Q4';
create temp table earlier as select a.ticker,a.date,a.reportperiod,b.fp,count(*) n,count(distinct b.reportperiod) ends,
 min(b.reportperiod) ed,min(b.date) first_date,max(b.date) last_date,
 first(b.revenue order by b.date,b.reportperiod) fr,first(b.cor order by b.date,b.reportperiod) fc,first(b.gp order by b.date,b.reportperiod) fg,
 last(b.revenue order by b.date,b.reportperiod) lr,last(b.cor order by b.date,b.reportperiod) lc,last(b.gp order by b.date,b.reportperiod) lg
 from anchor a join flow b on b.ticker=a.ticker and b.fy=a.fy and b.dimension='ARQ' and b.fp in ('Q1','Q2','Q3') and b.date<a.date
 group by 1,2,3,4;
create temp table cmp as select a.*,
 case when not has_annual then 'NO_ANNUAL' when least(coalesce(b.ends,0),coalesce(c.ends,0),coalesce(d.ends,0))=0 then 'INCOMPLETE'
 when greatest(b.ends,c.ends,d.ends)>1 then 'AMBIGUOUS' when not (b.ed<c.ed and c.ed<d.ed and d.ed<a.reportperiod) then 'ORDER'
 else 'ALIGNED' end alignment,
 b.ed d1,c.ed d2,d.ed d3,b.n n1,c.n n2,d.n n3,b.first_date first1,c.first_date first2,d.first_date first3,b.last_date last1,c.last_date last2,d.last_date last3,
 if(alignment='ALIGNED',yr-b.fr-c.fr-d.fr,null) first_r,if(alignment='ALIGNED',yc-b.fc-c.fc-d.fc,null) first_c,if(alignment='ALIGNED',yg-b.fg-c.fg-d.fg,null) first_g,
 if(alignment='ALIGNED',yr-b.lr-c.lr-d.lr,null) last_r,if(alignment='ALIGNED',yc-b.lc-c.lc-d.lc,null) last_c,if(alignment='ALIGNED',yg-b.lg-c.lg-d.lg,null) last_g
 from anchor a left join earlier b on a.ticker=b.ticker and a.date=b.date and a.reportperiod=b.reportperiod and b.fp='Q1'
 left join earlier c on a.ticker=c.ticker and a.date=c.date and a.reportperiod=c.reportperiod and c.fp='Q2'
 left join earlier d on a.ticker=d.ticker and a.date=d.date and a.reportperiod=d.reportperiod and d.fp='Q3';
""")
    q("""create temp table direct as select s.ordinal,s.item,s.code,s.date,s.reportperiod,s.cik,s.acc,s.tag,s.taxonomy_ns,s.unit,
 s.old_value,s.mr_value,s.support,s.version_status,s.previous_period,s.original_form,s.caution,s.position_idx as quarterly_position,s.raw_value as direct_value,
 a.d3,a.first3,a.last3,if(item='cor',first_c,first_r) f,if(item='cor',last_c,last_r) l,if(item='cor',yc,yr) annual,
 a.alignment from suspects s join cmp a on a.ticker=s.code and a.date=s.date and a.reportperiod=s.reportperiod
 where s.support in ('ORIGINAL','MR_ONLY','AMOUNT_REVIEW')""")
    q("""create temp table yp as select d.ordinal,d.item,y.start_day,y.end_day,y.position_idx,y.raw_value from direct d join loc y using(cik,acc,tag,taxonomy_ns,unit)
 where y.filed_day=d.date and y.form_name=d.original_form and y.end_day=d.reportperiod and y.end_day::date-y.start_day::date+1 between 350 and 380""")
    q("""create temp table interim as select d.*,y.start_day,y.position_idx as annual_position,y.raw_value annual_sec,i.filed_day,i.form_name,i.acc as interim_acc,i.raw_value interim_sec,i.position_idx,
 y.raw_value::decimal(38,4)-i.raw_value::decimal(38,4) residual
 from direct d join yp y using(ordinal,item) join loc i on d.cik=i.cik and d.tag=i.tag and d.taxonomy_ns=i.taxonomy_ns and d.unit=i.unit and i.end_day=d.previous_period and i.start_day=y.start_day and
 i.filed_day<d.date and i.form_name in ('10-Q','10-Q/A','10-QT','10-QT/A') and i.acc<>d.acc""")
    q("""create temp table linked as with counts as (
           select ordinal,item,count(*) versions,countif(residual=old_value) old_hits,countif(residual=mr_value) mr_hits,
            countif(residual=old_value and annual_sec::decimal(38,4)=annual and (filed_day=first3 or filed_day=last3) and d3=previous_period) corroborated
           from interim group by 1,2), years as (select ordinal,item,count(*) yr_n from yp group by 1,2)
           select s.ordinal,s.item,s.code,s.cik,s.acc,s.date,s.reportperiod,s.previous_period,s.tag,s.taxonomy_ns,s.unit,s.old_value,s.mr_value,
              s.support,s.caution,s.version_status,s.raw_value,s.position_idx,a.alignment,a.d3,a.first3,a.last3,if(s.item='cor',first_c,first_r) first_sub,
              if(s.item='cor',last_c,last_r) last_sub,if(s.item='cor',yc,yr) annual,coalesce(yr_n,0) yr_n,coalesce(versions,0) versions,
              coalesce(c.old_hits,0) old_hits,coalesce(c.mr_hits,0) mr_hits,coalesce(corroborated,0) corroborated
           from suspects s join cmp a on a.ticker=s.code and a.date=s.date and a.reportperiod=s.reportperiod
           left join counts c on c.ordinal=s.ordinal and c.item=s.item left join years y on y.ordinal=s.ordinal and y.item=s.item""")
def run():
    guard(OUT,5<<30)
    cfg=setup();OUT.mkdir(exist_ok=True,parents=True)
    binding=save_new(FREEZE,cfg)
    with connect() as db:
        tables(db);q=db.execute
        def table(sql):return [list(r) for r in q(sql).fetchall()]
        n=q("""select count(*),count(distinct (ticker,date,reportperiod)),countif(revenue<0),countif(cor<0),countif(gp<0),
            countif(first1>=date or first2>=date or first3>=date or last1>=date or last2>=date or last3>=date) from cmp""").fetchone()
        check(n[:2]==(182307,182307) and n[-1]==0 and
              q('select count(*),count(distinct (ordinal,item)),sum(versions),sum(yr_n) from linked').fetchone()==
              (56504,56504,q('select count(*) from interim').fetchone()[0],q('select count(*) from yp').fetchone()[0]),'覆盖')
        flags=dict(q('select alignment,count(*) from cmp group by 1').fetchall())
        arithmetic={k:list(q(f"""select count({k}),countif({k}=first_{suffix}),countif({k}=last_{suffix}),
            countif({k}=first_{suffix} or {k}=last_{suffix}),countif({k}<0 and ({k}=first_{suffix} or {k}=last_{suffix}))
            from cmp""").fetchone()) for k,suffix in [('revenue','r'),('cor','c'),('gp','g')]}
        groups=table("""select support,count(*),countif(first_sub=old_value or last_sub=old_value),countif(versions>0),
            countif(old_hits>0),countif(mr_hits>0),countif(corroborated>0),countif(versions>1),countif(yr_n>1),countif(old_value<0 and old_hits>0)
            from linked group by 1 order by 1""")
        cases=table("""select item,old_value<0,count(*),countif(corroborated=1 and versions=1 and yr_n=1),
            countif(mr_hits>0),countif(versions=0),countif(mr_value>0) from linked where support='MR_ONLY' group by 1,2 order by 1,2""")
        impact=table("""select old_value<0,count(distinct l.ordinal),count(distinct x.security_id),count(distinct (x.security_id,x.observation_date))
            from linked l join x using(ordinal) where support='MR_ONLY' and x.reads_revenue_cor group by 1 order by 1""")
        control=list(q("""select revenue,cor,gp,first_r,last_r,first_c,last_c,first_g,last_g from cmp
                where ticker='DLHC' and date='2003-12-23' and reportperiod='2003-09-30'""").fetchone())
        check(control==[-55990000,-49761000,-6229000,-172283000,-169481000,-166054000,-163252000,-6229000,-6229000],'反例')
        stats=dict(snapshot=V,version=RULE,plan=sha(PLAN),program=sha(SCRIPT),binding=binding,all_rows=list(n),coverage=flags,
            arithmetic=arithmetic,groups=groups,cases=cases,impact=impact,control=control,eligible=False,corrected=0)
        outputs=[('cmp',ALL,'ticker,date,reportperiod'),('yp',ANNUAL,'ordinal,item,position_idx'),
            ('interim',YTD,'ordinal,item,annual_position,interim_acc,position_idx'),('linked',LINKS,'ordinal,item')]
        if not DIR.exists():
            with tempfile.TemporaryDirectory(dir=OUT) as tmp:
                stage=Path(tmp)/'stage';stage.mkdir()
                for t,p,order in outputs:
                    q(f"copy (select * from {t} order by {order}) to '{stage/p.name}' (format parquet,compression zstd)").fetchall()
                save_new(stage/SUMMARY.name,dict(stats,files={p.name:sha(stage/p.name) for _,p,_ in outputs}))
                guard(OUT,4<<30);os.rename(stage,DIR)
        item=read(SUMMARY)
        check({k:v for k,v in item.items() if k!='files'}==stats,'汇总')
        for t,p,_ in outputs:
            check(item['files'][p.name]==sha(p) and q(f"""select count(*) from ((select * from {t} except all select * from read_parquet(?))
                union all (select * from read_parquet(?) except all select * from {t}))""",[str(p),str(p)]).fetchone()==(0,),'明细')
        print(sha(SUMMARY),flags,groups,cases,impact,arithmetic,flush=True)
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
