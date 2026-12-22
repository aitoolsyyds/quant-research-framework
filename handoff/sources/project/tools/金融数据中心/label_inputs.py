"""Isolated post-decision input coverage. No prices, returns or eligibility exported to features."""
import csv,gzip,os,tempfile
from pathlib import Path
from collections import Counter
from center import M,O,V,check,sha,guard,read,external_output_lock
from governance import RULE,WORK,PLAN
from normalize import connect
from evidence import acquisition,save_new
from quote_check import checked_manifest
from usage import collect
from session_replay import CAL
from incremental_inputs import MANUAL,VERSION
from key_clock_prices import CLOCK,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'V2.2收益观察输入'/sha(SCRIPT)[:16]
REPORT=OUT/'观察覆盖.json'
F=Path('因子研究与量化选股/长线MVP月度候选')
H=F/'产物'
POLICY=dict(BASE,目标='按历史规则查标签日期、端点、日间空档及公司行动。禁止把未来状态送回特征。',
 范围='历史长线样本按原规则。132个月全候选仅检查同窗口数据覆盖。日频只检查截止后的第一个开盘，未假设持有期。',
 业务边界='原样本与扩展范围分列。当前主档仅定位，不证明当时交易身份。无报价绝不延用上日。日历为建模参考，非实际成交证明。',
 输入='冻结前置证据、归档分组、原样本划分、已读取过的历史月度键和日频键、冻结行情主档和公司行动。',
 输出='单独保存年度证券键及状态、日期与公司行动线索。无收益、价格、评分、选股或模型输出。',
 判断规则='月末次一交易日收盘判定再下一日开盘起，20个交易日后开盘止。日频次日收盘后1秒截止再下一开盘。两个端点均需正量、正数价格和OHLC自洽。行动含端点及决策前后间隙。',
 核验依据='归档决策和观察原时钟、原分母与主档、行情及公司行动区间精确匹配。',
 容差='时点和行键精确。缺失、零量和非法值分开。有限数比较并由原包十进制状态复验，极小非零成交量不能取整。',
 异常分类='无主档、无行、零量、数值、OHLC、退市、并购对价、分拆、代码及交易所变化、其他权益事件。',
 修复方法='逐证券核实原始交易日、退市结算及实际权益。高风险公司行动核交易所与发行人文件。不得自动补价。',
 修复边界='不把并购报价当已支付对价，不推断缺报价必然停牌或退市，不自动延长窗口。',
 关联影响='RETURN_LABELS 与旧历史月度样本，禁止更改观察前键与分组。',
 独立验收='另一种日历映射和原始行情核对端点，逐一核对每个原标签时钟和事件归类。',
 失败恢复='年度隔离产物。恢复逐个核对已写分区及输入摘要。来源或程序变化另立版本。',
 完成条件='所有历史键单列状态，原样本原时钟复核。真实资格、权益结算、标签定义和可得时点待独立验收。')
ACTIONS={
 1:('delisted','regulatorydelisting','voluntarydelisting','bankruptcyliquidation'),
 2:('acquisitionby','acquisitioncash','acquisitionstock','acquisitionelectcash','acquisitionelectstock','mergerto','mergerfrom','spacmerger'),
 4:('spinoff','spinoffdividend','spunofffrom','spacunitseparation'),
 8:('tickerchangefrom','tickerchangeto','exchangefrom','exchangeto','namechangeto','namechangefrom','listed','initiated'),
 16:('dividend',),32:('split','adrratiosplit'),64:('relation','acquisitionof','sicchangefrom','sicchangeto')}
STATES=['VALID_BAR_ONLY','ABSENT','ZERO_VOLUME','NUMERIC','OHLC','NO_MASTER']
def basis():
    guard(OUT,6<<30)
    check(sha(MANUAL)==sha(M/MANUAL.name)==VERSION and sha(CLOCK)=='5ed34e8b29a163b0b4289a82ba16ce0d0233725020d09a965754bd3df4efe7cb','时点绑定')
    frozen=H/'冻结规则.json'
    check(sha(frozen)=='919323225da330f489713b0a50f9a227eabbd4535c06c7f03935d1518e175754','冻结版本')
    rule=read(frozen)
    plan=F/'样本划分.json'
    check(rule['frozen_before_holdout'] is True and sha(plan)==rule['sample_plan_sha256']
      and read(plan)['observation_sessions']==20 and rule['history_sha256']==sha(F/'history.py')
      and rule['research_sha256']==sha(F/'research.py') and rule['policy_sha256']==sha(F/'比较口径.json')
      and sha(H/'development-汇总.json')==rule['development_summary_sha256']
      and sha(H/'holdout-汇总.json')=='6fcdbf3a5a3268dd17ea7ed52b7e142ae223b3bd4834a7a501c8bd0f39145e59'
      and read(H/'holdout-汇总.json')['rule_sha256']==sha(frozen),'历史冻结')
    docs=[frozen,plan,CLOCK,CAL,F/'history.py',F/'research.py',F/'比较口径.json']
    for part in ('development','holdout'):
        ref=H/(part+'.json');data=H/(part+'.csv');summary=H/(part+'-汇总.json')
        r=read(ref)
        check(r['sample_plan_sha256']==sha(plan) and r['history_csv_sha256']==sha(data)==read(summary)['source_panel_sha256']
             and r['calendar_sha256']==sha(CAL),'原面板')
        docs.extend([ref,data,summary])
    groups,meta=collect()
    check(meta['calendar']==sha(CAL),'原交易日期')
    inv=acquisition()['tables']
    files={k:checked_manifest(k,inv) for k in ('stocks','actions','tickers')}
    return dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),policy=POLICY,
          inputs={str(p):sha(p) for p in docs},groups=groups,files=files,states=STATES,
          actions={str(k):list(v) for k,v in ACTIONS.items()},eligible=False)
def prepare(db,cfg):
    q=db.execute
    q("set timezone='UTC'")
    for t in cfg['files']:
        db.read_parquet(list(cfg['files'][t]),hive_partitioning=False).create_view(t)
    q("""create temp table ids as select 'SHARADAR:'||permaticker security_id,ticker,lastpricedate
       from tickers where "table"='stocks'""")
    check(q('select count(*),count(distinct security_id),count(distinct ticker) from ids').fetchone()==(21092,)*3,'主档')
    q("""create temp table dates as select session_date d,open::timestamptz op,close::timestamptz cl,
        row_number() over(order by session_date) i from read_csv(?,all_varchar=true)
        where session_date between '2015-01-01' and '2026-03-31'""",[str(CAL)])
    q("""create temp table schedule as select a.d,a.i,a.cl,m.cl decision,b.op en,c.op ex,
        b.d first_d,c.d last_d,b.i lo,c.i hi,m.d[:7]<>a.d[:7] month_end
        from dates a join dates m on m.i=a.i+1 join dates b on b.i=a.i+2 join dates c on c.i=a.i+22
        where a.d<'2026-01-01'""")
    check(q('select count(*),count(distinct d),countif(month_end),countif(en<=decision or ex<=en) from schedule').fetchone()==(2766,2766,132,0),'日期')
    q("""create temp table archive as select month_end d,security_id,cutoff_utc::timestamptz cut,entry_utc::timestamptz ent,
        exit_utc::timestamptz leave_at, split_part(coalesce(outcome_reason,''),':',1) reason,
        ends_with(filename,'holdout.csv') hold from read_csv(?,all_varchar=true,filename=true)""",
       [[str(H/(k+'.csv')) for k in ['development','holdout']]])
    check(q("""select count(*),count(distinct(security_id,d)),countif(hold),countif(month_end and cut=decision and ent=en and leave_at=ex
       and if(hold,d>='2025-01-01',ex<'2025-01-01 05:00:00+00'::timestamptz))
       from archive left join schedule using(d)""").fetchone()==(23200,23200,4800,23200),'原时钟与隔离期')
    q('create temp table labels(action varchar,code int)')
    db.executemany('insert into labels values (?,?)',[(name,k) for k,v in ACTIONS.items() for name in v])
    check(not q('select distinct action from actions anti join labels using(action)').fetchall(),'新行动类型')
    q("""create temp table events as select date,ticker,action,code,contraticker,value from actions join labels using(action)
        where date between '2015-01-01' and (select max(last_d) from schedule)""")
    return q

def make_year(db,cfg,year,folder):
    q=db.execute
    for lane,rows in cfg['groups'].items():
        parts=[r for r in rows if r['month'].startswith(year)]
        check(len(parts)==12,'月份')
        q(f"""create or replace temp table {lane} as select security_id,observation_date d,cutoff_utc::timestamptz cutoff
            from read_parquet(?)""",[[x['path'] for x in parts]])
        n=sum(x['rows'] for x in parts)
        check(q(f'select count(*),count(distinct(security_id,d)) from {lane}').fetchone()==(n,n),'观察范围')
    for a,b in [('price77','price188'),('month56','fiscal')]:
        check(not q(f'(select * from {a} except all select * from {b}) union all (select * from {b} except all select * from {a}) limit 1').fetchall(),'两种因子键不同')
    q("""create or replace temp table base as select x.*,s.i,s.lo,if(monthly,s.hi,s.lo) hi,s.first_d,if(monthly,s.last_d,null) last_d,
      s.decision,s.en,if(monthly,s.ex,null) ex,ticker,lastpricedate from
       (select *,true monthly from month56 union all select *,false from price77) x
      left join schedule s using(d) left join ids using(security_id)""")
    check(not q("""select 1 from base b left join schedule s using(d) where b.en is null or b.cutoff is null or b.cutoff>=b.en or
       b.cutoff<>if(b.monthly,s.cl,s.decision)+interval 1 second or (b.monthly and not s.month_end) limit 1""").fetchall(),'截止')
    low,high=q('select min(first_d),max(last_d) from base').fetchone()
    parts=[p for p in cfg['files']['stocks'] if any('year='+y+'/' in p for y in [year,str(int(year)+1)])]
    check(len(parts)==2,'行情年度')
    nums=','.join(f'try_cast("{c}" as double) v{i}' for i,c in enumerate(('open','high','low','close','closeadj','volume')))
    q(f"""create or replace temp table prices as select ticker,i,case
        when v5=0 then 2 when least(v0,v1,v2,v3,v4,v5)<=0 or not (isfinite(v0) and isfinite(v1) and isfinite(v2) and isfinite(v3) and isfinite(v4) and isfinite(v5))
         or v0 is null or v1 is null or v2 is null or v3 is null or v4 is null or v5 is null then 3
        when v2>least(v0,v3) or v1<greatest(v0,v3) then 4 else 0 end::tinyint status
        from (select ticker,date,{nums} from read_parquet(?,hive_partitioning=false) where date between ? and ?) p
        join dates z on z.d=p.date""",[parts,low,high])
    check(q('select count(*)=count(distinct(ticker,i)) from prices').fetchone()[0],'重复报价')
    q("""create or replace temp table inspected as select b.security_id,b.d,b.monthly,
      if(b.ticker is null,5,coalesce(p.status,1)) enter_state,
      if(b.monthly,if(b.ticker is null,5,coalesce(t.status,1)),null) exit_state,
      b.lastpricedate<b.first_d past_first,b.lastpricedate<b.last_d past_last
      from base b left join prices p on p.ticker=b.ticker and p.i=b.lo
      left join prices t on t.ticker=b.ticker and t.i=b.hi and b.monthly""")
    q("""create or replace temp table gaps as select b.security_id,b.d,count(*) filter(where p.status is null) absent,
      count(*) filter(where p.status<>0) bad
      from (select security_id,d,ticker,unnest(range(lo+1,hi)) k from base where monthly and ticker is not null) b
      left join prices p on b.ticker=p.ticker and b.k=p.i group by 1,2""")
    q("""create or replace temp table impacts as select security_id,d,monthly,
      bit_or(code) filter(where date<first_d) prior_events,bit_or(code) filter(where date>=first_d) window_events
      from base b join events e on b.ticker=e.ticker and e.date>b.d and e.date<=coalesce(b.last_d,b.first_d)
      group by 1,2,3""")
    q("""create or replace temp table output as select i.*,g.absent,g.bad,coalesce(a.prior_events,0) pre,
      coalesce(a.window_events,0) flags from inspected i left join gaps g on i.monthly and i.security_id=g.security_id and i.d=g.d
      left join impacts a on i.security_id=a.security_id and i.d=a.d and i.monthly=a.monthly""")
    path=folder/'输入状态.parquet'
    q('copy (select * from output order by monthly,d,security_id) to ? (format parquet,compression zstd)',[str(path)])
    check(q('select count(*),count(distinct (security_id,d,monthly)) from read_parquet(?)',[str(path)]).fetchone()==(q('select count(*) from base').fetchone()[0],)*2,'落盘')
    return sha(path)

def run():
    cfg=basis()
    OUT.mkdir(exist_ok=True,parents=True)
    binding=save_new(OUT/'输入.json',cfg)
    receipts={}
    with connect() as db:
        q=prepare(db,cfg)
        for y in map(str,range(2015,2026)):
            guard(OUT,5<<30)
            dest=OUT/y
            if not dest.exists():
                with tempfile.TemporaryDirectory(dir=OUT) as tmp:
                    digest=make_year(db,cfg,y,Path(tmp))
                    save_new(Path(tmp)/'回执.json',dict(binding=binding,year=y,digest=digest,eligible=False))
                    Path(tmp).rename(dest)
            r=read(dest/'回执.json')
            check(r['year']==y and r['binding']==binding and r['digest']==sha(dest/'输入状态.parquet'),'断点')
            receipts[y]=sha(dest/'回执.json')
            print(y,flush=True)
        q('create temp table all_keys as select * from read_parquet(?)',[[str(OUT/y/'输入状态.parquet') for y in receipts]])
        totals={}
        for monthly,lane in [(True,'month56'),(False,'price188')]:
            cur=q("""select count(*) n,countif(enter_state=0) entry_ok,countif(exit_state=0) exit_ok,
             countif(enter_state<>0 or coalesce(exit_state,0)<>0) endpoint_alert,countif(flags&1<>0) terminal,
             countif(flags&2<>0) merger,countif(flags&4<>0) spin,countif(flags&8<>0) identity_change,
             countif(flags&16<>0) dividend,countif(flags&32<>0) split,countif(pre&15<>0) prior_alert,
             countif(absent>0 or bad>0) intervening,countif(past_last) after_last,
             countif(enter_state=0 and exit_state=0 and (pre|flags)&15=0 and absent=0 and bad=0) basic_only
             from all_keys where monthly=?""",[monthly])
            result=dict(zip([r[0] for r in cur.description],cur.fetchone()))
            if not monthly:
                for k in ['exit_ok','intervening','after_last','basic_only']:result[k]=None
            check(result['n']==sum(v['rows'] for v in cfg['groups'][lane]),'总分母')
            totals[lane]=result
        cur=q("""select hold,reason,count(*),countif(k.security_id is null),countif(enter_state<>0 or exit_state<>0),
          countif((pre|flags)&15<>0) from archive left join (select * from all_keys where monthly) k using(security_id,d)
          group by all order by 1,2""")
        comparison=[list(r) for r in cur.fetchall()]
        dates=[list(r) for r in q("""select d,decision::varchar,en::varchar,if(month_end,ex::varchar,null)
           from schedule order by d""").fetchall()]
        result=dict(binding=binding,parts=receipts,totals=totals,archive=comparison,dates=dates,eligible=False,applied=0,
          limits='原样本只有已冻结历史。日期列为观察日、次日收盘、下一开盘和仅月频的退出开盘。日频无退出定义。仅识别行动线索，没有认定支付或交易。')
        print(save_new(REPORT,result),totals,comparison,flush=True)
        check(read(REPORT)==result,'读回')
if __name__=='__main__':
    with external_output_lock(M/'收益输入.lock'):run()
