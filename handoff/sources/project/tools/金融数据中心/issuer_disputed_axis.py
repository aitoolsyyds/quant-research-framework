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

from issuer_disputed_sources import REPORT as SCOPE,scope
from research_gp_replay import month,choose,refs,roster,inputs
from research_gp_clock import REPORT as CLOCK
from collections import defaultdict,Counter
from datetime import timedelta
DEST=OUT/'日期轴与历史选报'
REPORT=DEST/'索引替代敏感性.json'
POLICY=dict(BASE,目标='独立测试错把申报元数据当作模型报告期对选报及四月等待时钟的影响。只比较原报行号和状态，不计算数值。',
 范围='旧版全部346942月度观察及327788条报表。按关联申报反查329个差异，含已按封面核到75个对照。备选及无旧引用记录一并检查。',
 输入='模型时钟、旧冻结试算的分支行号、SEC双索引与选择范围。用冲突申报名单定位所有相关证券，从其全部原始年季报重新取得候选。',
 判断规则='先完整复原当前候选和旧锚点。按季度或年度原路由计算。演练一只改变89个资产支持索引期末键中一对一且申报前已经结束的部分，演练二扩展至全部一对一且没有晚于申报的待定期末。演练三测试已核封面作为误替换对照。多选、报告期晚于申报不替换。锚点、原行或连续性变化均标记。',
 业务边界='反事实仅测日期敏感性。保留历史证券身份、原路由、模拟时点和全部原始日期。不能推断实际错选、许可、到账或收益。分支变化不自动采用。',
 输出='全体争议行及不替换原因、涉及证券全部观察及三组差异。以历史是否实际出值区分影响，原序号可回查。',
 独立验收='SQL按交易日历与报告轴展开固定候选月份、取最新行、检测冲突、四季序号和年结月。Python独立重放三个场景。原分支再按归档逐键复验。')
def init(db):
    doc=scope(db)
    check(sha(SCOPE)=='edd9de7c90a20bf91a10769ca198bc0ffca89752762cfa66b7c116da9c62d19b' and read(SCOPE)==doc,'范围')
    files,old,pins=inputs()
    check(sha(CLOCK)=='5c7aad2955e83c9ee8c942747a547e25bd7748853c0ff40f624f08ded3156ef9' and read(CLOCK)['source']==pins,'时钟')
    pins.update(doc['source']);pins[str(SCOPE)]=sha(SCOPE);pins[str(CLOCK)]=sha(CLOCK)
    db.read_parquet(files).create_view('trial')
    db.read_parquet(old).create_view('archive')
    q=db.execute
    q("""create temp table delta as with ns as (select idx,count(*) cnt from s where linked group by 1)
        select s.idx,s.acc,s.company,s.security_id,s.kind,s.filed,s.dimension,s.reportperiod,s.actual,s.uses,
           s.period,s.bucket,a.fiscalperiod,a.ticker,ns.cnt,
           case when ns.cnt>1 then 'MULTI' when s.actual>s.filed then 'AFTER_FILED'
                when bucket='PRIOR_COVER' then 'CONTROL' when bucket='ASSET_INDEX' then 'BALANCE'
                else 'WIDER' end category,false eligible
           from s join ns using(idx) join archive a on a.ordinal=s.idx and s.security_id=a.security_id and
           s.dimension=a.dimension and s.reportperiod=a.reportperiod and s.filed=a.date where s.linked and bucket is not null""")
    check(q('select count(*),count(distinct idx),count(distinct security_id) from delta').fetchall()==[(329,327,153)],'差异')
    q("""create temp table cases as select security_id,observation_date d,route,cutoff_utc::timestamptz cutoff,
          reason,case when route='ARQ' then quarter_ordinals else annual_ordinals end frozen,
          (case when route='ARQ' then quarter_anchor else annual_anchor end)::timestamptz frozen_anchor,
          year(d::date)*12+month(d::date)-1 as obs_m
          from trial where security_id in (select security_id from delta)""")
    check(q("""select count(*),count(distinct (security_id,d)),countif(reason='VALUE') from cases""").fetchall()==[(12649,12649,7834)],'观察')
    q("""create temp table reports as select a.security_id,a.dimension,a.ordinal,a.date,a.fiscalperiod,a.ticker,a.reportperiod,
           a.modeled_utc::timestamptz clk,x.actual,x.category
           from archive a left join (select * from delta where category in ('BALANCE','WIDER','CONTROL')) x
            on a.ordinal=x.idx where a.security_id in (select security_id from cases)""")
    check(q('select count(*)=count(distinct ordinal) from reports').fetchall()==[(True,)],'原号')
    return pins
def replay(db,tracks):
    cal,anchors,when=roster()
    q=db.execute
    q("create temp table marks(m0 int,tm timestamptz)")
    db.executemany('insert into marks values (?,?)',list(anchors.items()))
    observed=[];history=defaultdict(list)
    for sid,dim,idx,fil,fp,tick,rp,tm,actual,cat in q('from reports').fetchall():
        check(when(fil)==tm,'受理假设')
        for mode,tags in tracks.items():
            r=actual if cat in tags else rp
            history[mode,sid,dim].append((month(r),tm,r,fp,fil,idx,tick))
    for seq in history.values():seq.sort(key=lambda r:(r[2],r[4],r[5]))
    for sid,d,dim,cutoff,reason,ids,anchor,t in q('from cases').fetchall():
        check(cal[d]+timedelta(seconds=1)==cutoff and t==month(d),'时钟')
        for mode in tracks:
            why,rows0=choose(history[mode,sid,dim],dim,t,cutoff,anchors,False)
            mark=anchors[rows0[-1][0]+4] if rows0 else None
            if mode=='BASE':
                check(refs(rows0)==(ids or []) and mark==anchor and
                      (why=='LATE_ANCHOR')==(reason=='MODEL_ANCHOR_AFTER_CUTOFF') and
                      (reason!='VALUE' or why=='EARLIER_CANDIDATE'),'历史回放 '+sid+d)
            observed.append((mode,sid,d,why,refs(rows0),mark))
    q("create temp table replay0(mode varchar,security_id varchar,d varchar,state0 varchar,ids bigint[],mark timestamptz)")
    q("""insert into replay0 select (x->>0),(x->>1),(x->>2),(x->>3),x[4]::bigint[],x[5]::timestamptz
        from (select unnest(?::json[]) x)""",[json.dumps(observed,default=str)])
def verify(db,tracks):
    q=db.execute
    q("""create temp table choices as with runs as
       (select *,case when mode='BASE' then reportperiod when mode='CONTROL' and category='CONTROL' then actual
         when mode in ('BALANCE','WIDER') and category='BALANCE' then actual
         when mode='WIDER' and category='WIDER' then actual else reportperiod end rp
         from reports cross join (select distinct mode from replay0)),
       vis as (select mode,r.security_id,d,route,ordinal,rp,r.date as filed,fiscalperiod,
            year(rp::date)*12+month(rp::date)-1 m,obs_m from runs r join cases c on
           c.security_id=r.security_id and dimension=route and clk<=cutoff where year(rp::date)*12+month(rp::date)-1 between obs_m-32 and obs_m-4),
       per_month as (select mode,security_id,d,route,m,count(distinct (rp,fiscalperiod))>1 conflict,
           arg_max(ordinal,(rp,filed,ordinal)) picked,
           min(case when route='ARQ' then left(fiscalperiod,4)::int*4+right(fiscalperiod,1)::int end) fp
             from vis group by 1,2,3,4,5),
       ranked as (select *,row_number() over(partition by mode,security_id,d order by m desc) rn,
           bool_or(conflict) over(partition by mode,security_id,d) collision from per_month),
       grouped as (select mode,security_id,d,collision,list(picked order by m) keys0,max(m) recent,count(*) n,
           count(distinct (fp+rn)) seq,count(distinct ((m-3*fp)%12)) ends0
          from ranked where rn<=case when route='ARQ' then 4 else 1 end group by 1,2,3,4)
       select x.mode,c.security_id,c.d,
        case when collision then 'AXIS_CONFLICT' when recent is null then 'NO_EARLIER' when recent<obs_m-18 then 'STALE'
            when tm>cutoff then 'LATE_ANCHOR' when route='ARQ' and n<4 then 'SHORT_HISTORY'
            when route='ARQ' and (seq<>1 or ends0<>1) then 'QUARTER_GAPS' else 'EARLIER_CANDIDATE' end state0,
        if(collision or recent is null,[]::bigint[],keys0) ids,if(collision,null,tm) mark
       from cases c cross join (select distinct mode from replay0) x left join grouped using(mode,security_id,d)
       left join marks on m0=recent+4""")
    for l,r in [('choices','replay0'),('replay0','choices')]:
        diff=q(f"select * from {l} except all select * from {r} limit 1").fetchall()
        check(not diff,'独立复算 '+str(diff))
    q("""create temp table impact as select x.mode,x.security_id,x.d,c.route,c.reason,c.cutoff,
           b.state0 prior_state,x.state0 revised_state,b.ids prior_ids,x.ids revised_ids,
           b.mark prior_mark,x.mark revised_mark,b.ids<>x.ids changed_ids,
           b.state0<>x.state0 changed_state,b.mark is distinct from x.mark changed_mark,
           changed_ids or changed_state or changed_mark as changed,false eligible
          from choices x join choices b using(security_id,d) join cases c using(security_id,d)
          where b.mode='BASE' and x.mode<>'BASE'""")
    check(q('select count(*),count(distinct (mode,security_id,d)),countif(eligible) from impact').fetchall()==[(37947,37947,0)],'总数')
    return dict(keys=[list(a) for a in q("""select category,count(*),countif(actual[:7]<>reportperiod[:7]) from delta group by 1 order by 1""").fetchall()],
       impact=[list(a) for a in q("""select mode,countif(changed),countif(changed_ids),countif(changed_state),countif(changed_mark),
          countif(changed and reason='VALUE'),countif(changed_state and reason='VALUE'),
          countif(changed_ids and reason='VALUE'),countif(changed and reason<>'VALUE') from impact group by 1 order by 1""").fetchall()])
def assess(db):
    tracks={'BASE':set(),'BALANCE':{'BALANCE'},'WIDER':{'BALANCE','WIDER'},'CONTROL':{'CONTROL'}}
    replay(db,tracks)
    return verify(db,tracks)
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('主件线索','delta','idx,acc'),('模拟时钟与候选','impact','mode,security_id,d')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'期间情景复验.lock'):run()
