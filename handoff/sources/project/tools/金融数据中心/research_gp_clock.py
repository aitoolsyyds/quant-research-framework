"""Explain GP anchor holds with the frozen model clock and independently check earlier source candidates.
This module reads identifiers and timestamps only. It neither evaluates a ratio nor changes the old branch selection.
"""
from collections import Counter
import csv,gzip
from pathlib import Path
from tempfile import TemporaryDirectory
from datetime import datetime,timedelta
from center import M,V,guard,check,read,sha,external_output_lock
from evidence import save_new
from normalize import connect
from governance import WORK,PLAN,RULE
from usage import LIB
from research_span import MASTER,SRC,CAL,VERSION
from research_panel_check import PROOF
from research_qualification import REPORT as HOLD,POLICY as BASE
from asof_evidence import load_events,CLOCK
from daily_windows import OUT as INVERSE
from window_exceptions import RAW
SCRIPT=Path(__file__)
OUT=WORK/'V2.2财报时点核查'/sha(SCRIPT)[:16]
DIR=OUT/'首批时钟'
REPORT=DIR/'时钟与备选复验.json'
STORE=LIB/'公共输入/财报/毛利资产-v1'
INDEX=STORE/'版本索引.json'
BIND=LIB/'指标/JKP153%3Agp_at/研究试算/月末v1/输入.json'
POLICY=dict(BASE,目标='逐项确定旧毛利资产输入被时间条件搁置的原因。仅诊断同分支较早来源，不选用或重算。',
 范围='全部132个月、346942个旧键。只展开锚点超期的原有分支。保留月末、接收钟、季度连续性与财报版本。',
 输入='原始投影、原试算分支及引用、日历、主档候选和SEC时序。读报告轴、版本与日期，不读因子数值。',
 判断规则='冻结模型以披露日后首个交易日收盘为可见假设，另要求报告期后第四个月末的下一交易日收盘。原月末截止加一秒。备选限4至32个月并排除尚未到锚点者，最新一期不老于18个月。',
 输出='原始序号、申请使用的分支、报告期、公告日期线索、实际模型锚点、截止时刻、可定位申报、备选旧序号、限制与完整缺证原因。',
 业务边界='同主体和日期仅定位文件，接收不能替代公开或供应商到达。修订、同档多份、停牌、旧名册、同一主体变更保留。较早备选不授权改变已定选报顺序。',
 独立验收='按日历独立重建模型时间，重放分支候选及版本顺序。与原记录逐项比较。原分支年度值存在也不等于可以覆盖更优先的季度分支。',
 失败恢复='原证据变动需另版。回执、原件及输出文件全绑定，重新核验无差异才可使用。严禁用预约时间补时点。')
def inputs():
    pins={PROOF:'a8443119d221acb24496b770c0fa94dd44cefcf4282f99cb722a06469a618ca4',
      HOLD:'60aa890feb7d5ed16cfb419065e4c76370f8cb3c5f29aa2c5a7c8da0d1c01fdc',
      INDEX:'7838568f002e859f047e59fd60616722ac030bdc5c080d8f223b3442729fcaa8',
      BIND:'6c1434537257748baae535766b0b3e3a5cbaec6be0c7ab2aa3703d8ad1e07161',
      SRC/'范围.json':'23f7bb4b5bcc3e7241d5cfa5ed86ce084caf4ffc1c99bb282f17897da5dbbf8e',
      MASTER:'2690def0a70b0affd344cb4b38f5f5eba40f577b3bfee41253ffc0ae95fb63db',
      CAL:'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14',
      CLOCK/'全量时序.json':'04e690e131727c70827fb62fb7fd36d1100b7fed836f92e19f03ee36d6b49e39',
      INVERSE/'原始时序.json':'2618f963ee33cb8b3b42acfd3fc35fea4ff3ae17df9fd40e957e8ef2ca646d38',
      RAW/'1075531/000107553115000074/0001075531-15-000074.hdr.sgml':'56a67b00cfa928772094c15b275b40e26efaf0357c252c3301ba66890a401760'}
    check(all(sha(f)==h for f,h in pins.items()),'冻结证据')
    bindings=read(BIND);idx=read(INDEX)
    check(not bindings['strict_known_at_proven'] and bindings['branch_anchor']=='next session close after fourth month-end'
          and not idx['same_day_rows'] and not idx['unclocked'],'时钟')
    ref=idx['pins']['财报版本']
    src=STORE/'输入.json'
    pins.update({src:idx['inputs'],Path(ref['path']):ref['sha256']})
    for key,h in bindings['pins'].items():pins[Path(key)]=h
    paths=[]
    for item in read(SRC/'范围.json')['files'].values():
        if item['lane']=='fiscal':
            f=item['output'];paths.append(f['path']);pins[Path(f['path'])]=f['sha256']
    check(len(paths)==132 and all(sha(f)==h for f,h in pins.items()),'来源回读')
    return paths,ref['path'],{str(f):h for f,h in pins.items()}
def build(db):
    paths,reference,source=inputs();q=db.execute
    load_events(db)
    db.read_parquet(paths,hive_partitioning=False).create_view('trial')
    db.read_parquet(reference,hive_partitioning=False).create_view('facts')
    db.read_parquet(str(MASTER)).create_view('master')
    check(q("""select count(*),count(distinct (security_id,observation_date)),count(distinct observation_date),
       countif(reason='MODEL_ANCHOR_AFTER_CUTOFF') from trial""").fetchone()==(346942,346942,132,111517),'分母')
    q("""create temp table calendar as with dt as
       (select session_date d,"close"::timestamptz closing from read_csv(?,all_varchar=true))
       select d,closing,lead(closing) over(order by d) next_close,row_number() over(partition by left(d,7) order by d desc) rev
       from dt""",[str(CAL)])
    q("""create temp table cases as
      select security_id,observation_date d,cutoff_utc::timestamptz cutoff,reportperiod period_end,route,
             if(route='ARY',annual_ordinals,quarter_ordinals) ords,
             if(route='ARY',annual_anchor,quarter_anchor)::timestamptz anchor_time,
             if(route='ARY',quarter_reason,annual_reason) other_reason,notice_review,merge
      from trial where reason='MODEL_ANCHOR_AFTER_CUTOFF'""")
    q("""create temp table original as select x.*,m.cik,f.ordinal,f.ticker,f.fiscalperiod,f.date filed,
       f.modeled_utc::timestamptz modeled,f.lastupdated,f.multiple_versions, cal.next_close boundary,
       m.ticker current_symbol from cases x left join facts f on f.ordinal=x.ords[-1]
       and f.security_id=x.security_id and f.dimension=x.route and f.reportperiod=x.period_end
       left join master m on m.security_id=x.security_id and m.issuers=1
       left join calendar cal on cal.d=x.d and cal.rev=1 and cal.closing+interval '1 second'=x.cutoff""")
    check(q("""select count(*),count(distinct ordinal),count(cik),countif(anchor_time=boundary and boundary>cutoff
       and modeled<=cutoff and date_diff('month',period_end::date,d::date)=4) from original""").fetchone()==(111517,)*4,'月末边界')
    q("""create temp table filing_links as select o.ordinal,e.member,e.ordinal source_row,e.accession,e.form,e.cik,e.filed,e.valid_from,
          e.received_from,e.public_at,e.vendor_at,e.clock_conflict,e.amended,e.subjects,e.eligible,e.availability_quality,
          case when e.clock_conflict then 'CLOCK_CONFLICT' when e.received_from>o.cutoff then 'RECEIVED_LATER'
            when e.received_from is null then 'NO_RECEIPT' when e.amended then 'AMENDMENT'
            when e.subjects>1 then 'MULTIPLE_SUBJECTS'
            when (o.route='ARQ' and e.form not in ('10-Q','10-QT')) or (o.route='ARY' and e.form not in ('10-K','10-KT','20-F','40-F')) then 'FORM_REVIEW'
            when e.public_at is null or e.vendor_at is null then 'RECEIPT_ONLY'
            else 'RECHECK_DELIVERY' end disposition
       from original o join filing_events e on e.family='FISCAL' and e.cik=o.cik and e.valid_from=o.period_end::date and e.filed=o.filed""")
    q("""create temp table links as select ordinal,count(*) matches,count(distinct accession) filings,
              if(count(*)=1,min(disposition),'AMBIGUOUS') disposition from filing_links group by 1""")
    q("""create temp table choices as with c as (
       select o.ordinal origin,f.ordinal,f.reportperiod,f.fiscalperiod,f.date,f.multiple_versions,f.dimension,
             4*left(f.fiscalperiod,4)::int+try_cast(right(f.fiscalperiod,1) as int) fq,
             (month(f.reportperiod::date)+3*(4-try_cast(right(f.fiscalperiod,1) as int))-1)%12 fy,
             date_diff('month',f.reportperiod::date,o.d::date) age,cal.next_close branch_time,
             row_number() over(partition by o.ordinal,left(f.reportperiod,7) order by f.reportperiod desc,f.date desc,f.ordinal desc) pick,
             count(distinct (f.reportperiod,f.fiscalperiod)) over(partition by o.ordinal,left(f.reportperiod,7)) axes
       from original o join facts f on o.security_id=f.security_id and o.route=f.dimension
       join calendar cal on cal.rev=1 and left(cal.d,7)=strftime(f.reportperiod::date+interval '4 months','%Y-%m')
       where f.modeled_utc::timestamptz<=o.cutoff and cal.next_close<=o.cutoff and
             date_diff('month',f.reportperiod::date,o.d::date) between 4 and 32)
       select * exclude(pick),row_number() over(partition by origin order by age) n from c where pick=1""")
    q("""create temp table earlier as select origin,min(age) newest,max(axes) axes,
          list(ordinal order by age desc) filter(n<=if(dimension='ARY',1,4)) ids,
          count(*) filter(n<=4) q_count,
          count(distinct fy) filter(n<=4) fy_count,count(fq) filter(n<=4) fq_count,
          count(distinct (fq+n)) filter(n<=4) fiscal_sequence,
          bool_or(multiple_versions) filter(n<=if(dimension='ARY',1,4)) versions
        from choices group by 1""")
    q("""create temp table diagnostic as select o.*,coalesce(l.matches,0) file_rows,coalesce(l.disposition,'NO_EXACT_MATCH') receipt,
          e.newest earlier_age,e.ids earlier_ids,e.versions earlier_versions,
          case when e.axes>1 then 'AXIS_CONFLICT' when e.newest is null then 'NO_EARLIER'
            when e.newest>18 then 'STALE' when route='ARQ' and e.q_count<4 then 'SHORT_HISTORY'
            when route='ARQ' and (e.fy_count<>1 or e.fq_count<>4 or e.fiscal_sequence<>1) then 'QUARTER_GAPS' else 'EARLIER_CANDIDATE' end earlier_state
       from original o left join links l using(ordinal) left join earlier e on e.origin=o.ordinal""")
    check(q('select count(*),count(distinct ordinal),countif(earlier_age<=4) from diagnostic').fetchone()==(111517,111517,0),'备选范围')
    late=q("""select accession,received_from::varchar from filing_links where disposition='RECEIVED_LATER'""").fetchall()
    hdr=(RAW/'1075531/000107553115000074/0001075531-15-000074.hdr.sgml').read_text()
    check(len(late)==1 and late[0][0]=='0001075531-15-000074' and '<ACCEPTANCE-DATETIME>20151216161116' in hdr and
       '<FILING-DATE>20150507' in hdr and '<DATE-OF-FILING-DATE-CHANGE>20151217' in hdr,'反向日期')
    stats={}
    for k in ['route','other_reason','receipt','earlier_state']:
        stats[k]=[list(r) for r in q(f"""select {k},count(*),count(distinct security_id),countif(notice_review),
               countif(multiple_versions),countif(lastupdated>d) from diagnostic group by 1 order by 1""").fetchall()]
    stats['lags']=[list(r) for r in q("""select datediff('day',d::date,boundary::date),count(*) from diagnostic group by 1 order by 1""").fetchall()]
    stats['attachments']=list(q("""select count(*),count(distinct accession),count(public_at),count(vendor_at),countif(eligible) from filing_links""").fetchone())
    return source,stats
def run():
    guard(OUT,5<<30);OUT.mkdir(parents=True,exist_ok=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        files={};source,stats=build(db)
        for name,table,order in [('截止日与备选','diagnostic','security_id,d'),('申报候选','filing_links','ordinal,accession,member,source_row')]:
            p=Path(tmp)/(name+'.parquet')
            db.execute(f'copy (select * from {table} order by {order}) to ? (format parquet,compression zstd)',[str(p)])
            db.read_parquet(str(p)).create_view('copycheck',replace=True)
            for a,b in [('copycheck',table),(table,'copycheck')]:
                check(not db.execute(f'select * from {a} except all select * from {b} limit 1').fetchall(),'双向复核')
            files[p.name]=sha(p)
        doc=dict(program=sha(SCRIPT),policy=POLICY,manual=VERSION,version=RULE,snapshot=V,plan=sha(PLAN),source=source,
            files=files,stats=stats,columns=['condition','keys','securities','notice','multiple_versions','updated_after'],
            status='MODEL_ONLY',eligible=False,applied=0)
        if not DIR.exists():
            save_new(Path(tmp)/REPORT.name,doc)
            Path(tmp).rename(DIR)
        check(read(REPORT)==doc and all(sha(DIR/n)==h for n,h in files.items()),'复验')
        print(REPORT,sha(REPORT),stats['receipt'],stats['earlier_state'],stats['lags'])
if __name__=='__main__':
    with external_output_lock(M/'财报可见时钟.lock'):run()
