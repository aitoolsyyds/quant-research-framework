"""Trace terminal exposures, including the signal day. Separate settlement evidence from event metadata."""
from collections import defaultdict,Counter
from pathlib import Path
from bisect import bisect_left
from center import M,V,guard,check,sha,read,external_output_lock
from governance import PLAN,RULE,WORK,SNAP
from normalize import connect
from evidence import save_new
from label_inputs_check import PROOF,check_source,VERSION,POLICY as BASE
from label_inputs import REPORT
from symbol_sources import archives
from key_clock_prices import unpack
from first_price_review import OUT as REMOVED
SCRIPT=Path(__file__)
OUT=WORK/'V2.2收益观察输入'/sha(SCRIPT)[:16]
RESULT=OUT/'终止事件与对价.json'
POLICY=dict(BASE,目标='查所有观察日至窗口结束含首尾的最后报价、退市标记、并购和可选对价。核准是否能沿用最后报价。',
 范围='月度沿用20交易日诊断口径，日频截至最早开盘。完整覆盖两种频率，另列原主档退出。',
 判断规则='按证券有效键定位原包主档与行动，再按原始数值记录独立求每个代码末日。观察当日的退市同样纳入。无结算凭证不延续价格、不补零。',
 输入='时点覆盖与独立复验、原包主档及公司行动、全部当版股票实有末日和阶段1的证券撤回专项。',
 输出='月频与日频分别列出原始日期、收购方式和权益待查项，预留支付凭证字段并保持为空。',
 独立验收='从全部当版行情分区反算真正末日与原始ZIP双向校对。以行动日和截止时点独立对账全部缺失键。',
 完成条件='缺端点及主档缺口全部有落点。终止事件仍需核实最终权益、支付、换股及处置。')
def run():
    guard(OUT,4<<30)
    doc,cfg,files=check_source()
    tnt=REMOVED/'独立核对1.json'
    check(sha(PROOF)=='10c7f8390a60ad091d38b5c022bc3a78f14b6d2570ad410638df4bb53c4ed441'
       and read(PROOF)['binding']==sha(REPORT) and sha(tnt)=='97c34fa3e93fe39dfa272583133e04d3e064cbeb0f175bdea41c25f648203b12','复验依据')
    issue=read(tnt)['removed']
    roster={}
    keys=read(SNAP)['tickers']['fields']
    for row in unpack(archives('tickers')['snapshot'],'tickers'):
        r=dict(zip(keys,row,strict=True))
        if r['table']=='stocks':
            roster[r['ticker']]=['SHARADAR:'+r['permaticker'],r['lastpricedate'],r['isdelisted'],r['secfilings']]
    actions=defaultdict(list)
    for num,row in enumerate(unpack(archives('actions')['snapshot'],'actions'),1):
        d,a,t,name,val,other,who=row
        if t in roster and '2015-01-01'<=d<='2026-02-03':actions[t].append([d,a,val,other,num])
    for v in actions.values():v.sort()
    with connect() as db:
        q=db.execute
        stocks=cfg['files']['stocks']
        check(all(sha(Path(p))==h for p,h in stocks.items()),'全部报价')
        actual=dict(q("select ticker,max(date) from read_parquet(?,hive_partitioning=false) group by 1",[list(stocks)]).fetchall())
        check(len(actual)==21092 and set(actual)==set(roster),'实有代码范围')
        drift=[[t,roster[t][0],v,roster[t][1]] for t,v in sorted(actual.items()) if v!=roster[t][1]]
        horizon=max(r[3][:10] for r in doc['dates'] if r[3])
        check(all(min(r[2:])>horizon for r in drift),'观察范围内末日冲突需逐项隔离')
        q('create temp table identity(security_id varchar,ticker varchar,final_day varchar)')
        db.executemany('insert into identity values (?,?,?)',[(r[0],t,actual[t]) for t,r in roster.items()])
        q('create temp table calendar(d varchar,en varchar,ex varchar)')
        db.executemany('insert into calendar values (?,?,?)',[(d,en[:10],ex[:10] if ex else None) for d,cut,en,ex in doc['dates']])
        rows=q("""select monthly,d,security_id,ticker,final_day,en,if(monthly,ex,en) bound,enter_state,exit_state,pre,flags
          from read_parquet(?) k join calendar using(d) left join identity using(security_id)
          where ticker is null or final_day<=if(monthly,ex,en) or enter_state in (1,5)
             or exit_state in (1,5) or (pre|flags)&3<>0 order by monthly,d,security_id""",[files]).fetchall()
    stats=defaultdict(Counter);ledger=[];missing=[]
    for m,d,sid,t,last,en,bound,begin,end,pre,flags in rows:
        lane='month' if m else 'day'
        c=stats[lane]
        if not t:
            check(begin==5 and not m and sid==issue['identity'],'无主档')
            missing.append(d);c['no_master']+=1
            continue
        check((begin==1)==(last<en) and (not m or (end==1)==(last<bound)),'末日解释失败')
        events=actions[t]
        span=events[bisect_left(events,[d]):bisect_left(events,[bound+'!'])]
        terminal=[e[0] for e in span if e[1]=='delisted']
        if last<=bound:
            check(terminal==[last] and roster[t][2]=='Y','退市标记与最后报价')
            state=('OBSERVATION_DAY' if last==d else 'BEFORE_ENTRY' if last<en else 'ENTRY_DAY' if last==en
                   else 'EXIT_DAY' if last==bound else 'IN_WINDOW')
            c['final_'+state]+=1
            c['terminal']+=1
            if m and last==bound and end==0:c['terminal_open_observed']+=1
            if last>=en and last<bound:c['settlement_in_window']+=1
        else:
            check(not terminal and (pre|flags)&3,'额外线索')
            state='EVENT_NO_FINAL_QUOTE_IN_RANGE'
            c['additional_events']+=1
        kinds={r[1] for r in span}
        cash='acquisitioncash' in kinds;stock='acquisitionstock' in kinds
        tag=('ELECTION' if any(a.startswith('acquisitionelect') for a in kinds) else
             'CASH_AND_STOCK' if cash and stock else 'CASH' if cash else 'STOCK' if stock else
             'UNSPECIFIED_DEAL' if kinds&{'acquisitionby','mergerto','mergerfrom','spacmerger'} else 'NO_DEAL_TERMS')
        if m and last>=en and last<bound:c[tag]+=1
        c['tracked']+=1
        ledger.append([lane,d,sid,t,en,bound,last,begin,end,state,tag,span,None])
    check(missing==issue['missing_in_current'] and stats['month']['terminal_open_observed']==136 and
       stats['month']['settlement_in_window']==2033 and stats['day']['final_BEFORE_ENTRY']==2146,'缺口守恒')
    result=dict(program=sha(SCRIPT),policy=POLICY,plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,
       last_date_drift=drift,through=horizon,source=sha(PROOF),originals={t:archives(t)['snapshot'] for t in ('actions','tickers')},
       removed=dict(source=sha(tnt),identity=issue['identity'],dates=missing),stats={k:dict(v) for k,v in stats.items()},
       columns=['lane','observation_date','security_id','ticker_reference','entry','through','last_quote','entry_state','exit_state',
        'boundary','action_hint','events','confirmed_payment'],event_columns=['date','action','value','counterparty','raw_ordinal_1based'],
       rows=ledger,eligible=False,applied=0)
    OUT.mkdir(parents=True,exist_ok=True)
    print(save_new(RESULT,result),result['stats'])
    check(read(RESULT)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'收益输入.lock'):run()
