"""Separate historical ARY direct-concept diagnostics. Never substitute a later version or a quarterly ratio."""
import json
from decimal import Decimal
from collections import defaultdict
from predecessor_gp_v321 import *
from predecessor_gp_v321 import TARGET as PARENT
from research_gp_clock import INDEX as RAW_INDEX
from verify_long_trial_v32 import ANNUAL
from asof_evidence import CLOCK,load_events
from nov_amount_v31 import inspect,compare
from time import monotonic
FILE=Path(__file__).resolve()
OUT=PARENT/('年报直接核对-'+sha(FILE)[:12])
PROOF0=OUT/'核对.json'
POLICY=dict(scope='全部旧观察键独立查 ARY。仅 C 级诊断。旧全分支结果和预注册保持原样。不使用收益。',
    selection='原始 FY，按申报日后下一交易日收盘和报告月后第四个月末后首次收盘两者较晚，截止时年龄最多18个月。按可见报告期取最新，金额不合或多版本不回退。原始主档起点、交易所、股类和隔离记录保留。',
    comparison='同CIK、10-K、报告期、原始申报号和财年。以 SEC 直接年度 GrossProfit 和 Assets 同美元逐笔对账。拒绝同一截止前重复、修订、晚到、缺证和非正资产。仅在已用年度的原记录上额外保留既有质量限制。',
    limits='仅事后原报比对。lastupdated 晚于截止单列，未把事后档案当作当时供应商收件，不得进入主研究。已披露原报的可用日期未按延迟假设提前。')
def sources(db,pins):
    load_inputs(db,pins)
    for p,h in [(REVIEW,'bfd75a2bd223b0ebd9f8785b8b606cb686f53d079fcea67582c9823ff651c4af'),
      (RAW_INDEX,'7838568f002e859f047e59fd60616722ac030bdc5c080d8f223b3442729fcaa8'),
      (ANNUAL/'年报补证.json','b51de568d1d2fc04d7cd09d67ea7bd01418be654f7e6bb8e324073d7f3058e73'),
      (CLOCK/'全量时序.json','04e690e131727c70827fb62fb7fd36d1100b7fed836f92e19f03ee36d6b49e39')]:
        bind(p,h,pins)
    check(sha(FILE.with_name('nov_amount_v31.py'))=='c3a599327938c995c1c3a42b468f18eee04ba451ed76f94ac46e10e0955aef22','concept method')
    f=read(RAW_INDEX)['pins']['财报版本']
    db.read_parquet(bind(Path(f['path']),f['sha256'],pins)).create_view('vendor')
    facts,=[Path(k) for k in read(ANNUAL/'年报补证.json')['inputs'] if k.endswith('/companyfacts.zip')]
    bind(facts,'5a8acf04cd25239dbfe29fc63aef7ba7c2ab6bbbd831eb6c326f85370281473e',pins)
    load_events(db)
    db.execute("set timezone='America/New_York'")
    return facts

def records(db,archive):
    q=db.execute
    q("""create temp table filings as select cik,report_raw rp,accession,form,filed,received_from,subjects,clock_conflict
        from filing_events where family='FISCAL' and form in ('10-K','10-K/A')""")
    q("""create temp table annual as select f.ordinal idx,f.security_id sid,f.ticker,f.reportperiod,f.fiscalperiod,
        f.date file_day,f.modeled_utc::timestamptz modeled,f.lastupdated,f.currency,f.same_day_tie,f.multiple_versions,
        f.gp,f.assets,m.cik,m.lo,m.issuers,m.classes,
        s.accession,s.received_from accepted,s.subjects,s.clock_conflict,s.matches
        from vendor f left join master m using(security_id)
        left join (select *,count(*) over(partition by cik,rp,filed) matches from filings where form='10-K'
           qualify row_number() over(partition by cik,rp,filed order by received_from,accession)=1) s
        on s.cik=m.cik and s.rp=f.reportperiod and s.filed=f.date where dimension='ARY'""")
    check(q("select count(*),count(distinct idx),countif(same_day_tie) from annual").fetchall()==[(66220,66220,0)],'annual')
    target=defaultdict(list)
    r=q("""select idx,cik,'ARY' as dimension,'10-K' expected,accession,reportperiod,fiscalperiod,file_day,gp,assets from annual
           where matches=1 and currency='USD' and subjects=1 and not clock_conflict order by cik,idx""")
    names=[v[0] for v in r.description]
    for row in r.fetchall():target[row[1]].append(dict(zip(names,row)))
    lines=[]
    with ZipFile(archive) as z:
        for i,(cik,group) in enumerate(target.items()):
            check(re.fullmatch('[0-9]{10}',cik),'CIK')
            k='CIK'+cik+'.json'
            raw=json.loads(z.read(k),parse_float=Decimal) if k in z.NameToInfo else {}
            valid=bool(raw.get('cik')) and int(raw['cik'])==int(cik)
            facts=raw.get('facts',{}).get('us-gaap',{}) if valid else {}
            for v in group:
                gp=inspect(facts,'GrossProfit',v)
                asset=inspect(facts,'Assets',v)
                lines.append([v['idx'],valid,compare(v['gp'],gp),compare(v['assets'],asset),
                    json.dumps([[d,str(x)] for d,x in gp]),json.dumps([[d,str(x)] for d,x in asset])])
            if i%750==0:print('issuer',i,len(target),flush=True)
    types=['bigint','boolean','varchar','varchar','varchar','varchar']
    q("create temp table matched as select "+','.join('unnest(?::'+t+'[]) '+n for t,n in zip(types,'idx identity_ok direct_gp direct_assets gp_context asset_context'.split())),[list(x) for x in zip(*lines)])
    q("create temp table evidence as select * from annual left join matched using(idx)")
    return len(target),len(lines)

def select_reports(db):
    q=db.execute
    q("""create temp table closecal as select session_date d,"close"::timestamptz c from read_csv(?,all_varchar=true)""",[str(CAL)])
    q("""create temp table periods as select e.*,n.c first_close,h.c anchor from evidence e
         asof left join closecal n on e.file_day<n.d
         asof left join closecal h on date_trunc('month',e.reportperiod::date)+interval '5 months'<=h.d::date""")
    q("""create temp table choice as select b.d,b.sid,b.cutoff,p.idx,p.reportperiod,p.cik,
          count(*) over(partition by b.d,b.sid,left(p.reportperiod,7)) versions
        from board b join periods p on p.sid=b.sid and p.reportperiod<=b.d
          and p.first_close<=b.cutoff and p.anchor<=b.cutoff and date_diff('month',p.reportperiod::date,b.d::date)<=18
        qualify row_number() over(partition by b.d,b.sid order by p.reportperiod desc,p.file_day desc,p.idx)=1""")
    q("""create temp table relevant as select c.d,c.sid,countif(f.form='10-K') origins,countif(f.form='10-K/A') revisions
        from choice c left join filings f on f.rp=c.reportperiod and f.cik=c.cik and f.received_from<=c.cutoff group by all""")
    q("""create temp table complete as select b.d,b.sid,b.ticker_hint,b.cutoff,b.m_rank,b.g_rank,b.eq_rank,
        b.gp_gap,b.route,b.hold_issue,b.pool_gap,b.reportperiod prior_period,p.idx,p.cik,p.file_day,p.reportperiod,
        p.accepted,p.accession,p.first_close,p.anchor,p.lastupdated,p.lastupdated>b.d post_update,p.gp,p.assets,
        p.direct_gp,p.direct_assets,c.versions,r.origins,r.revisions,
        case when b.pool_gap is not null then b.pool_gap
             when b.hold_issue is not null and b.hold_issue<>'CROSSING' then b.hold_issue
             when c.idx is null then 'NO_ANCHORED_ARY'
             when p.cik is null or length(p.cik)<>10 or p.issuers<>1 or p.classes<>1 or p.ticker is distinct from b.ticker_hint then 'IDENTITY_REVIEW'
             when p.lo is null or p.lo>p.reportperiod then 'BEFORE_QUOTE_HISTORY'
             when c.versions<>1 or p.multiple_versions or p.same_day_tie then 'VERSION_REVIEW'
             when p.reportperiod>p.file_day or p.modeled is distinct from p.first_close or p.lastupdated<p.file_day then 'DATE_REVIEW'
             when r.revisions<>0 or r.origins>1 then 'FILING_CONFLICT'
             when r.origins<>1 or p.accepted is null or p.accepted>b.cutoff or p.matches<>1 or p.clock_conflict then 'NO_TIMELY_ORIGINAL'
             when p.identity_ok is distinct from true or p.currency is distinct from 'USD' then 'FACT_ID_OR_UNIT'
             when p.direct_assets is distinct from 'EQUAL' then 'ASSETS_'||coalesce(p.direct_assets,'UNKNOWN')
             when p.direct_gp is distinct from 'EQUAL' then 'GROSS_'||coalesce(p.direct_gp,'UNKNOWN')
             when try_cast(p.assets as decimal(34,6))<=0 then 'ASSETS_NONPOSITIVE'
             when b.route='ARY' and b.reportperiod=p.reportperiod and b.g_rank is null then 'PRIOR_ARY_REVIEW'
             else 'DIRECT_ARY' end status
        from board b left join choice c using(d,sid) left join periods p on p.idx=c.idx left join relevant r on r.sid=b.sid and r.d=b.d""")
    check(q("select count(*),count(distinct(d,sid)),count(distinct d) from complete").fetchall()==[(346942,346942,132)],'coverage')
    check(not q("""select 1 from complete where status='DIRECT_ARY' and (accepted>cutoff or anchor>cutoff or first_close>cutoff
        or accession is null or direct_assets<>'EQUAL' or direct_gp<>'EQUAL' or gp is null or assets is null) limit 1""").fetchall(),'time')
def run():
    guard(OUT,6<<30)
    with connect() as db,TemporaryDirectory(dir=PARENT) as td:
        pins={}
        archive=sources(db,pins)
        tmp=Path(td)/'stage'
        tmp.mkdir()
        write(tmp/'年度诊断口径.json',POLICY)
        counts=records(db,archive)
        select_reports(db)
        q=db.execute
        for name,order in [('evidence','idx'),('complete','d,sid')]:
            q(f"copy (select * from {name} order by {order}) to ? (format parquet,compression zstd)",[str(tmp/(name+'.parquet'))])
        summary=q("""select status,count(*),count(m_rank),countif(g_rank<=20),countif(eq_rank<=20),countif(post_update)
             from complete group by 1 order by 1""").fetchall()
        csvfile(tmp/'全年报来源对照.csv',[['状态','股票月','有动量','原毛利前20','原等权前20','后续更新'],*summary])
        doc=dict(program=sha(FILE),pins=pins,checked=list(counts),summary=list(map(list,summary)),files={p.name:sha(p) for p in tmp.iterdir()},
            formal=False,returns_read=False,labels_released=False,scope=POLICY)
        write(tmp/PROOF0.name,doc)
        if not OUT.exists():tmp.rename(OUT)
        check(read(PROOF0)==doc and all(sha(OUT/k)==v for k,v in doc['files'].items()),'persist')
        record('05',PROOF0)
        print(PROOF0,sha(PROOF0),summary)
if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):run()
