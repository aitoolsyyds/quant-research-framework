"""Trace reliability notices to required financial statements, including fallback dependence, without recomputing any factor."""
from pilot_gp_refs import M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,VERSION,TemporaryDirectory,POLICY as BASE
from research_gp_packages import persist
from research_gp_clock import inputs,INDEX,STORE,CAL
from event_impact import OUT as EV
from issuer_evidence import OUT as IE
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DEST=OUT/'历史通知与必要输入'
REPORT=DEST/'通知范围.json'
RAW,=[Path(x) for x in read(STORE/'输入.json')['files'] if x.endswith('financial_nonreliance_notices.csv')]
NOTICE=Path(read(INDEX)['pins']['可靠性通知']['path'])
EVENT=EV/'全年份/事件影响.parquet'
POLICY=dict(BASE,目标='按实际所需报告与选择条件缩小历史通知的复核面。原提示、申报及截止版本保留。',
 范围='132个月全部毛利资产输入状态，逐行追踪所有有值观察的必要年度和季度引用，含决定能否采用年度值的季度来源。另核原涉及证券的全部可靠性通知。',
 输入='原月末批次、报告版本、原始通知行和投影、日历、D008及SEC申报人索引。',
 判断规则='按原通知规则比较申报日严格早于通知，通知后首个交易日收盘不晚于模型截止。引用涉及通知前版本才触发范围复核，单独区分实际选用分支及必要备选分支。',
 核验依据='旧试点原行及其通知位置另验。SEC同申报主体候选、同日、8-K或修订的4.02项仅提供申报线索，不表示已确认正文、公司连续性或实际影响。',
 输出='观察状态、逐条命中引用与通知原行、对应申报候选和无匹配。旧提示不清除。禁止接入训练。',
 业务边界='用于深查排序。通知不等于金额错误，未命中不证明报告未被修订。模型钟不能代替历史到达，保留多份及代码差异。',
 修复方法='按通知、报告、字段、版本与更正证据核实实际失效范围。确认替代报告及其可得时间后重验原窗口和下游。',
 独立验收='另按原公告CSV行、交易日数组、原试点引用和证券索引复验。核对新旧事件、已知日期、分支和原命中键。',
 完成条件='所有历史标记、已选与备用引用、未核时点和未匹配申报都能查回。无更正和正式放行。')
def bind(db):
    paths,ref,source=inputs()
    index=IE/'发行人索引.json'
    docs={index:'0eff07c806797b15cf3f77f1ccebc1f0fe7d33ac79abe536c8f2c1a374e663c3',
        RAW:'999040e95b0062578b013899ea59e9c7e617eead114198252185828712dee658',
        NOTICE:read(INDEX)['pins']['可靠性通知']['sha256'],
        EVENT:'b15c046ee9d0fc716856a2f8298d6db82508d8d17ad419e9407341681fcd4e65',
        CAL:'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14'}
    files=[]
    for k,h in read(index)['parts'].items():
        e=IE/k/'回读.json';docs[e]=h
        p=e.parent/'filings.parquet';docs[p]=read(e)['files'][p.name];files.append(str(p))
    check(all(sha(p)==h for p,h in docs.items()),'公告证据')
    for name,p in [('trial',paths),('facts',ref),('nt',str(NOTICE)),('ev',str(EVENT)),('sec',files)]:
        db.read_parquet(p,hive_partitioning=False).create_view(name)
    return {**source,**{str(p):h for p,h in docs.items()}}
def index(db):
    q=db.execute
    q("""create temp table raw as select 'SHARADAR:'||permaticker security_id,filing_date,ticker_raw,eventcodes,
         ord+1 notice_line from read_csv(?,all_varchar=true,parallel=false) with ordinality as t(
         ticker_raw,ticker_canonical,permaticker,filing_date,eventcodes,notice_type,affected_periods,affected_concepts,use_rule,ord)""",[str(RAW)])
    q("""create temp table cal as select session_date d,lag(session_date) over(order by session_date) prev,
        "close"::timestamptz closing from read_csv(?,all_varchar=true)""",[str(CAL)])
    q("""create temp table reports as select n.security_id,n.filing_date,r.notice_line,c.closing model_time,n.ticker_raw,
         e.ticker current_symbol,e.cik,e.cik_size,e.link_state,e.eventcodes,
         s.accessionNumber accession,s.member,s.ordinal sec_row,s.form,s.items,s.acceptanceDateTime received,s.primaryDocument
         from nt n join raw r using(security_id,filing_date,ticker_raw,eventcodes)
         join cal c on n.filing_date>=c.prev and n.filing_date<c.d
         join ev e on e.security_id=n.security_id and e.date=n.filing_date and n.eventcodes=e.eventcodes
         left join sec s on s.cik=e.cik and s.filingDate=n.filing_date and s.form in ('8-K','8-K/A')
              and contains(','||replace(s.items,' ','')||',',',4.02,')""")
    q("""create temp table cat as select security_id,filing_date,notice_line,model_time,
          count(accession) matches,any_value(link_state) link_state,bool_or(ticker_raw!=current_symbol) symbol_change
          from reports group by 1,2,3,4""")
    check(q("""select count(*),count(distinct notice_line),count(distinct(security_id,filing_date)),count(distinct security_id)
         from cat""").fetchall()==[(2263,2263,2263,1430)],'通知映射')
    check(not q("""select security_id,date from ev where list_contains(string_split(eventcodes,'|'),'42')
          and security_id in (select security_id from trial) except select security_id,filing_date from cat""").fetchall(),'新通知')
    return [list(r) for r in q("""select matches,count(*),countif(symbol_change),countif(link_state='E')
              from cat group by 1 order by 1""").fetchall()]
def trace(db):
    q=db.execute
    q("""create temp table needed as select security_id,observation_date d,cutoff_utc::timestamptz cut,route,dim,
       unnest(if(dim='ARY',annual_ordinals,quarter_ordinals)) idx
       from trial,unnest(required) as t(dim) where numerical_state='FINITE'""")
    check(q("""select count(*),count(distinct (u.security_id,u.d)),countif(f.ordinal is null or
        u.dim!=f.dimension or f.modeled_utc::timestamptz>cut) from needed u left join facts f
        on f.security_id=u.security_id and f.ordinal=u.idx""").fetchall()==[(673392,210700,0)],'必要引用')
    q("""create temp table hits as select u.security_id,u.d,u.cut,u.route,u.dim,u.idx,f.date filed,f.reportperiod,
        n.notice_line,n.filing_date,n.model_time,n.matches,n.link_state,n.symbol_change
        from needed u join facts f on u.idx=f.ordinal and u.security_id=f.security_id
        join cat n on n.security_id=u.security_id and f.date<n.filing_date and n.model_time<=u.cut""")
    q("""create temp table audit as with traces as (
           select security_id,d,countif(dim=route) direct,countif(dim!=route) fallback,count(distinct notice_line) notices,
           countif(matches!=1 or link_state='E' or symbol_change) exceptions from hits group by 1,2),
         first_seen as (select security_id,min(model_time) t from cat group by 1)
        select a.security_id,a.observation_date d,a.numerical_state,a.notice_review,
          coalesce(v.t<=a.cutoff_utc::timestamptz,false) expected,
          case when a.numerical_state!='FINITE' then 'NO_VALUE'
            when x.direct>0 then 'SELECTED_REVIEW' when x.fallback>0 then 'FALLBACK_REVIEW'
            when a.notice_review then 'HISTORY_ONLY' else 'NO_VISIBLE_NOTICE' end scope,
          x.direct,x.fallback,x.notices,x.exceptions,false eligible
        from trial a left join traces x on x.security_id=a.security_id and x.d=a.observation_date
        left join first_seen v on a.security_id=v.security_id""")
    check(q("""select count(*),count(distinct (security_id,d)),countif(expected!=notice_review),
        countif(not notice_review and notices>0) from audit""").fetchall()==[(346942,346942,0,0)],'原标记或时间')
    return [list(r) for r in q("""select scope,count(*),count(distinct security_id),countif(notice_review),
        countif(exceptions>0) from audit group by 1 order by 1""").fetchall()]
def run():
    guard(OUT,5<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        refs=bind(db);summary=index(db);stats=trace(db)
        totals=list(db.execute("""select count(*),count(distinct (security_id,d)),count(distinct notice_line),
          count(distinct idx),count(distinct security_id) from hits""").fetchall()[0])
        files=persist(db,Path(tmp),[('通知证据','reports','notice_line,accession,member,sec_row'),
         ('实际依赖','hits','security_id,d,dim,idx,notice_line'),('逐月排查','audit','security_id,d')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=refs,
          policy=POLICY,files=files,summary=summary,stats=stats,totals=totals,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'读回')
        print(REPORT,sha(REPORT),summary,stats,totals)
if __name__=='__main__':
    with external_output_lock(M/'试点原行回查.lock'):run()
