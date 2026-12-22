"""Temporal cross-check, by observation, without loading performance, predictions or any future holdout."""
from datetime import datetime,date
from pathlib import Path
from collections import Counter,defaultdict
from zoneinfo import ZoneInfo
from decimal import Decimal
import csv
from center import M,V,read,check,guard,sha,external_output_lock
from governance import WORK,RULE,PLAN
from evidence import save_new
from label_inputs import REPORT as DATES,H
from label_terminal import RESULT as END
from settlement_terms import REVIEW,VERSION,REPORT,PROOF,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'V2.2终止事件核查'/sha(SCRIPT)[:16]
RESULT=OUT/'逐窗口时间复核.json'
POLICY=dict(BASE,目标='按原始窗口而非公司汇总。查候选申报、合同生效与退出开盘的先后关系。识别旧试点是否引用。',
 范围='全部2033个窗口。按UTC秒比较，不用日历日判断是否盘前。真实支付、历史收录与成交仍未知。',
 判断规则='同注册号和类别文字只筛候选。同一通知可指多类，一条申报也可对应多个通知。文件在观察点之后才到达时不得把该文件当作当时可用信息。合同日期同日未给时刻单列。',
 输入='独立交易日历、原始权益条款、8-K接收时间、原始末日复核及旧历史试点。',
 输出='每个窗口候选接收时间、状态、旧试点原例外、结构化条款差异及未证标记。',
 业务边界='事后原件可以复核历史，不能回填当时已知时刻。合同条款、投资者选择、实际对价、支付时间和可用时间分别核验。')
def stamp(t):
    dt=datetime.fromisoformat(t)
    check(dt.tzinfo is not None,'时区')
    return dt
def period(day,end):
    if not day:return 'NO_CONTRACT_DAY'
    z=end.astimezone(ZoneInfo('America/New_York')).date()
    d=date.fromisoformat(day)
    return 'BEFORE_DATE' if d<z else 'SAME_DAY_UNKNOWN_TIME' if d==z else 'AFTER_DATE'
def status(times,stop):
    if not times:return 'NO_COMMON_LINK'
    if min(times)>stop:return 'ALL_LATER'
    if max(times)>stop:return 'MIXED'
    return 'ALL_RECEIVED'
def regress():
    end=stamp('2025-09-02T13:30:00+00:00')
    same=stamp('2025-09-02T09:30:00-04:00')
    late=stamp('2025-09-02T09:30:00.000001-04:00')
    check([status(t,end) for t in [[],[same],[late],[same,late]]]==['NO_COMMON_LINK','ALL_RECEIVED','ALL_LATER','MIXED'],'时点')
    check(period('2025-09-02',end)=='SAME_DAY_UNKNOWN_TIME' and period('2025-09-03',end)=='AFTER_DATE','合同日期')
def run():
    guard(OUT,4<<30)
    regress()
    check(sha(REVIEW)=='c6af3c6204c7628218b60d3d1351a65a6aaf265e4e4bfdd38a77885e204f881b' and
          all(sha(Path(k))==h for k,h in read(REVIEW)['inputs'].items()) and
          sha(DATES)=='51a4f1d7165c3afbda11461b8db6591d35c542b21fa1502e15e96105b0de7156'
          and sha(END)=='6ffed6d665197fcf7b864b5f004d05fcd9c455569978a38f5f8e4aa1cf857b2b','证据绑定')
    terms={x['id']:x for x in read(REVIEW)['terms']}
    links=read(PROOF)['links']
    events={(v['id'],v['day']):v for v in read(REPORT)['events']}
    days={d:(stamp(start),stamp(end)) for d,_,start,end in read(DATES)['dates'] if end}
    cohort={}
    for f in ['development','holdout']:
        p=H/(f+'.csv')
        check(sha(p)==read(p.with_suffix('.json'))['history_csv_sha256'],'历史样本')
        with p.open(encoding='utf-8-sig') as stream:
            for r in csv.DictReader(stream):
                cohort[r['security_id'],r['month_end']]=[f,r['outcome_reason'].split(':')[0]]
    check(len(cohort)==23200,'旧样本')
    observations=[];labels=Counter();timeline=Counter();audit=Counter();role=Counter()
    for row in read(END)['rows']:
        lane,d,sid,ticker,en,ex,day,_,_,state,kind,actions,confirmed=row
        if lane!='month' or state not in ('IN_WINDOW','ENTRY_DAY'):continue
        start,end=days[d]
        check(start.isoformat()[:10]==en and end.isoformat()[:10]==ex and confirmed is None,'原时钟')
        v=events[sid,day]
        check(v['kind']==kind and d in {item[0] for item in v['windows']} and v['payment'] is None,'原窗口')
        candidates={acc for acc,num in links.get(sid,[])}
        timestamps={f['accessionNumber']:f['acceptanceDateTime'] for f in v['filings'] if f['accessionNumber'] in candidates}
        check(set(timestamps)==candidates,'同档')
        stage=status([stamp(z) for z in timestamps.values()],end)
        labels[stage]+=1
        prior=cohort.get((sid,d))
        if prior:audit[prior[1] or 'HISTORICAL_PRESENT']+=1
        evidence=None
        if sid in terms:
            x=terms[sid]
            check(x['received']==timestamps[x['accession']] and not x['eligible'] and x['confirmed_payment'] is None,'条款边界')
            moment=period(x['date'],end)
            timeline[moment]+=1
            arrived=stamp(x['received'])<=end
            cash=[a[2] for a in actions if a[1]=='acquisitioncash']
            stock=[a[2] for a in actions if a[1]=='acquisitionstock']
            if ticker=='ABDC':check(Decimal(cash[0])==Decimal('3.1784')-Decimal('.80') and stock==['0.4041'],'净额')
            if ticker=='CFCB':check(cash==['14.2831'] and stock==['0.3544'] and x['terms']['stock_or_no_election']!=[cash[0],stock[0]],'替代方案')
            if ticker in ('PTVCA','LSXMK','ACER','STRZB'):check(not cash and not stock,'无同类条款')
            if ticker in ('CNCE','OMED','ACER'):check(x['terms']['CVR']=='1','附加权益')
            if ticker in ('NBRVF','FTDCQ'):check(not x['terms'] and not x['date'],'资产出售')
            distinct_classes=[n['class_text'] for n in v['notices'] if n['accession'] in {b for a,b in v['links']}]
            evidence=dict(issuer_contract=moment,received_by_exit=arrived,observed_classes=distinct_classes,
                accession=x['accession'],receipt=x['received'],flag=x['flag'],confirmed_payment=None)
            role['received_by_exit' if arrived else 'later']+=1
        observations.append([sid,d,day,end.isoformat(),stage,timestamps,prior,evidence,None])
    check(len(observations)==len({tuple(r[:2]) for r in observations})==2033,'全范围')
    check({r[0] for r in observations if r[7] and not r[7]['received_by_exit']}==
          {k for k,v in terms.items() if v['ticker'] in ('LVNTB','ABDC','OPOF')},'迟报交叉检查')
    result=dict(program=sha(SCRIPT),policy=POLICY,version=RULE,snapshot=V,plan=sha(PLAN),manual=VERSION,source=sha(REVIEW),
       dates=sha(DATES),windows=sha(END),counts=dict(labels),contract=dict(timeline),archive=dict(audit),receipt=dict(role),
       columns=['security_id','signal_date','last_quote','end_open','receipt_state','filings','legacy','candidate','payment'],observations=observations,
       applied=0,eligible=False)
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(RESULT,result),labels,timeline,audit,role)
    check(read(RESULT)==result,'读回')
if __name__=='__main__':
    with external_output_lock(M/'收益输入.lock'):run()
