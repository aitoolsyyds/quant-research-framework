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

from issuer_prior_registration import REPORT as EARLY,init as prior_init,BAL,PRE,source_file
from issuer_disputed_balance import fmt,AX,Text
from research_gp_clock import inputs
from collections import Counter
DEST=OUT/'先前余额与模型传导'
REPORT=DEST/'时钟依赖与旧引用核对.json'
POLICY=dict(BASE,目标='分开实际报表期末、模型日期键和申报生效顺序，查明旧值对错期的敏感度。',
 范围='逐一复核八组同月早期余额与正式季报，含两份同日注册文件。对244个未核日期窗口，逐项检查备选、月内同键、终点资产和季间引用。',
 输入='前版取件及注册报表，原版本号、历史观察、原日历和正式季报。按两条HTML路径比较原报资产列及分项。',
 判断规则='早期注册余额与季末余额必须有各自明确日期、单位、表头和明细合计。相同月份不等于同一报告。差异分为无同月竞争、日期变化触发选报或连续性、同日多件待核。',
 业务边界='不更换原数据。能证明同月日期差异不改变模型月序、时钟和选报时，仅解除该项机械影响的追查。日期真值、来源选择、科目连续性和使用资格另外核实。',
 输出='两阶段资产原文与金额、关系证据、原键是否受影响、单月复验清单。列清缺报、未选及迟报。禁止跨版本拼接。',
 独立验收='重新读取原报并重建明细合计，以冻结归档327788行及月度试算复核原行集合，按同月竞争情况与独立情景结果核对。')
def sheet(t):
    # Match the dated face statement only, excluding the prospectus adjustment scenarios.
    pat=r'(?i)\bbalance sheet (?:as of )?([a-z]+ \d{1,2}, \d{4}) (?:\(unaudited\) )?assets\b(.{0,210}?)total assets \$ ([\d,]+)\b'
    m,=list(re.finditer(pat,t.replace(' ,',',')))
    day=datetime.strptime(m[1],'%B %d, %Y').date().isoformat()
    amount=lambda x:int(x.replace(',',''))
    detail=m[2].lower()
    parts=re.findall(r'(cash(?: and cash equivalents)?|prepaid expenses) \$ ([\d,]+)',detail)
    check(len(parts)<=1 and 'deferred offering costs' in detail,'科目')
    liquid=amount(parts[0][1]) if parts else 0
    costs=amount(re.search(r'deferred offering costs[^\d]{0,80}([\d,]+)',detail)[1])
    check(liquid+costs==amount(m[3]) and '$' in detail,'资产合计')
    return (day,amount(m[3]),parts[0][0] if parts else 'NO_SEPARATE_LINE',liquid,costs,m.start())
def init(db):
    pins=prior_init(db)
    check(sha(EARLY)=='6738d5cd8d29612f49cdb9c6ccdd2296bd7868c9682205466ab4fc856181d63c','取件')
    paths,old,ref=inputs()
    db.read_parquet(paths).create_view('trial')
    db.read_parquet(old).create_view('history')
    pins.update(ref)
    for r,parts in [(EARLY,{'reg':'注册文件'}),(AX,{'sens':'模拟时钟与候选'})]:
        if r==AX:check(sha(r)=='96cdf926a17a0d3e62760b0270007b69bab6e2c733d2f8c432a90f5d10f90ddd','日期')
        pins[str(r)]=sha(r)
        for v,k in parts.items():
            p=r.parent/(k+'.parquet')
            check(sha(p)==read(r)['files'][p.name],'来源')
            pins[str(p)]=sha(p);db.read_parquet(str(p)).create_view(v)
    docs=[]
    for idx,co,acc,kind,src,day,expected,stage in db.sql("""select v.prior_idx,v.company,r.acc,r.kind,r.rel,v.prior_end,v.prior_assets,'REGISTRATION'
        from ver v join reg r using(prior_idx,idx,company)
        union all select idx,company,acc,kind,src,actual,assets,'QUARTER' from ver where prior_idx is not null""").fetchall():
        p,rc=source_file(src)
        for f in [p,rc]:
            pins[str(f)]=sha(f)
            check(pins[str(f)]==read(BAL if stage=='QUARTER' else EARLY)['source'][str(f)],'原报绑定')
        html=p.read_text(errors='replace');a=sheet(clean(html))
        parser=Text();parser.feed(html);parser.close()
        b=sheet(' '.join(' '.join(parser.parts).replace(chr(8203),'').split()))
        check(a[:5]==b[:5] and a[0]==day and a[1]==int(expected),'主表核对 '+src)
        docs.append((idx,co,acc,kind,src,stage,*a,False))
    db.execute("""create temp table sheet0(idx bigint,company varchar,acc varchar,kind varchar,src varchar,phase varchar,
      asof_date varchar,amount bigint,liquid_type varchar,liquid bigint,costs bigint,loc int,eligible boolean)""")
    db.executemany('insert into sheet0 values (?,?,?,?,?,?,?,?,?,?,?,?,?)',docs)
    return pins
def assess(db):
    q=db.execute
    def facts(sql):return [list(x) for x in q(sql).fetchall()]
    check(facts('select count(*),count(distinct idx),count(distinct acc) from sheet0')==[[17,16,17]],'两版')
    check(facts('select count(*),count(distinct ordinal) from history')==[[327788,327788]],'原轴')
    q("""create temp table bridge as select v.ticker,v.security_id,v.company,v.idx,v.acc,v.prior_idx,r.acc prior_acc,r.kind prior_kind,
          v.prior_fp,v.prior_filed,v.filed,r.received::timestamptz early_stamp,l.later late_stamp,l.actual,
          v.reportperiod model_key,a.asof_date prior_end,b.asof_date quarter_end,a.amount early_balance,b.amount quarter_balance,
          b.amount-a.amount asset_delta,a.liquid prior_liquid,b.liquid quarter_liquid,a.costs prior_costs,b.costs quarter_costs,
          v.prior_clk,v.clk,v.uses,false eligible
          from ver v join reg r using(idx,company,prior_idx)
           join ledger l on v.idx=l.idx and v.acc=l.acc
           join sheet0 a on a.idx=v.prior_idx and a.acc=r.acc
           join sheet0 b on b.idx=v.idx and b.acc=v.acc
           join history h on h.ordinal=v.prior_idx and h.security_id=v.security_id and h.reportperiod=v.reportperiod
             and h.fiscalperiod=v.fiscalperiod and h.date=v.prior_filed and h.assets=a.amount::varchar
           join history n on n.ordinal=v.idx and n.security_id=h.security_id and n.date=v.filed
             and n.dimension=h.dimension and n.reportperiod=h.reportperiod and n.assets=b.amount::varchar""")
    check(facts("""select count(*),count(distinct idx),count(distinct idx) filter(asset_delta<>0),
          countif(early_stamp>=late_stamp or early_stamp>prior_clk or late_stamp>clk or model_key<>prior_end or quarter_end<=prior_end
           or model_key[:7]<>quarter_end[:7] or quarter_end<>actual or eligible) from bridge""")==[[9,8,5,0]],'配对')
    q("""create temp table original as select security_id,observation_date d,route,cutoff_utc::timestamptz cutoff,
           unnest(case when route='ARQ' then quarter_ordinals else annual_ordinals end) idx from trial where reason='VALUE'""")
    check(facts("select count(*),count(distinct(security_id,d)) from original")==[[660964,210700]],'旧引用')
    q("""create temp table neighbors as select l.idx,l.security_id,l.acc,l.dimension,l.reportperiod,l.stated,
          l.disposition,l.cnt,l.filed,count(h.ordinal) same_month_rows,
          bool_and(l.idx=h.ordinal and l.reportperiod=h.reportperiod and l.filed=h.date) singleton
       from ledger l left join history h on l.security_id=h.security_id and h.dimension=l.dimension and
            l.reportperiod[:7]=h.reportperiod[:7] where not l.supported group by all""")
    q("""create temp table exposed as select p.security_id,p.ticker,p.d,p.idx,p.acc,p.cutoff,p.last_period,p.disposition,
        n.reportperiod,n.stated,n.same_month_rows,x.changed,x.changed_ids,x.changed_mark,x.changed_state,
        x.prior_state,x.revised_state,x.prior_ids,x.revised_ids,
        case when n.cnt>1 then 'MULTIPLE_UNTESTED'
          when n.disposition='VERSION_COLLISION' then 'DIFFERENT_BALANCE_DATES'
          when n.disposition='WITHIN_MONTH_UNPROVEN' and n.singleton and n.same_month_rows=1 and
              n.reportperiod[:7]=n.stated[:7] and not x.changed then 'MONTH_INVARIANT'
          when x.changed_ids then 'SELECTION_SENSITIVE'
          when x.changed_state or x.changed_mark then 'CLOCK_OR_SEQUENCE'
          else 'OTHER' end evidence,false eligible
         from pos p join original using(security_id,d,idx,cutoff)
           join neighbors n using(idx,security_id,acc)
           join sens x using(security_id,d) where not p.date_only and x.mode='WIDER'""")
    check(facts("""select count(*),count(distinct (security_id,d)),countif(idx not in prior_ids),countif(evidence='OTHER'),
                   countif(last_period),countif(eligible) from exposed""")==[[250,244,0,0,76,0]],'旧引用与分支')
    q("""create temp table roll as select security_id,d,bool_or(last_period) endpoint,
         bool_and(evidence='MONTH_INVARIANT') stable,
         bool_or(evidence='MULTIPLE_UNTESTED') ambiguous,
         bool_or(changed_ids) ids_changed,bool_or(changed_state) state_changed,bool_or(changed_mark) mark_changed,
         list(distinct evidence order by evidence) reasons,false eligible from exposed group by 1,2""")
    check(facts("""select count(*),countif(stable),countif(endpoint),countif(endpoint and stable),countif(ambiguous),
        countif(ids_changed),countif(eligible) from roll""")==[[244,168,76,48,31,39,0]],'受影响月')
    check(not q("""select 1 from roll full join (select * from months where pending>0) m using(security_id,d)
        where roll.d is null or m.d is null or endpoint<>(latest_check>0) limit 1""").fetchall(),'旧日期差集')
    return dict(roles=facts("""select evidence,count(*),count(distinct (security_id,d)),countif(last_period),
          countif(last_period and changed_ids) from exposed group by 1 order by 1"""),
          earlier=facts('select ticker,count(*),min(asset_delta),max(uses) from bridge group by 1 order by 1'),
          unresolved=facts('select endpoint,stable,ambiguous,count(*),countif(ids_changed),countif(state_changed),countif(mark_changed) from roll group by 1,2,3 order by 1,2,3'))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('原报两版','sheet0','idx,acc'),('金额对照','bridge','idx,prior_acc'),('整月候选','neighbors','idx,acc'),('原始引用','exposed','idx,d,acc'),('月度影响','roll','security_id,d')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
