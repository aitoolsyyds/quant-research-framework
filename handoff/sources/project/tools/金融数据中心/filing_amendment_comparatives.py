"""Recompute the fourth-quarter comparison from the full SEC series and retain every candidate date."""
import json,zipfile
from pathlib import Path
from collections import Counter
from datetime import date,timedelta
from decimal import Decimal
from center import M,V,guard,read,check,sha,external_output_lock
from governance import PLAN,WORK,RULE
from evidence import save_new
from filing_amendment_nine import source,locate,PACKAGE,SCOPE,REPORT,path,accepted
from filing_amendment_nine_check import PROOF as BEFORE,POLICY as BASE
from filing_amendment_timeline import FS
from filing_amendment_notes import PROOF as NOTES
SCRIPT=Path(__file__)
OUT=WORK/'修订差异季度全历史对比'/sha(SCRIPT)[:16]
PROOF=OUT/'后报对照.json'
POLICY=dict(BASE,目标='逐条从 Companyfacts 归档重建全年、九个月及直接第四季候选，并按真实接收先后复验原报倒算。',范围='全部 12 对及其同一标签的所有后报比较栏，包含同一字段在不同时点的重复修订。',判断规则='原版本按原始 10-Q 和先于原报的接收时间确定。后报版本只按时间排序构造对照，不按与目标数接近选择。相同最后时点出现不同金额保留冲突。标识错误版本按证据隔离。',业务边界='后报比较栏来自公司事实归档，不代表都已与原件核实。跨版本算术吻合不证明口径可比、供应商算法或数据可用性。',输出='一条修订一次记录并另按原报与标签、期间去重，保留所有原始位置和未取原件清单。')
def last(rows):
    if not rows:return None
    stamp=max(x['time'] for x in rows);latest=[x for x in rows if x['time']==stamp]
    if len(latest)!=1:return None
    return latest[0]
def run():
    guard(OUT,3<<30);previous=read(BEFORE);inputs=read(FS);q=read(SCOPE);refs=read(REPORT)
    check(sha(BEFORE)=='988b82fac2a13dad6e6bae27131439500424206e1d71446fb842ec593c020631'
      and previous['scope']==sha(SCOPE) and previous['input']==sha(REPORT) and sha(PLAN)==previous['plan']
      and sha(PACKAGE)==inputs['archive'] and sha(source)==inputs['source'] and sha(NOTES)==previous['notes'],'上游')
    records={};issuers={};wrong=read(NOTES)['lgnd'][1]
    with zipfile.ZipFile(source) as z:
        for rid,obj in q['items'].items():
            v=obj['request'];cik=v['cik'];doc=json.loads(z.read('CIK'+cik+'.json'),parse_float=Decimal)
            check(int(doc['cik'])==int(cik),'主体')
            values=doc['facts'][v['ns']][v['tag']]['units'][v['currency']]
            end=date.fromisoformat(v['reportperiod']);nine=(date.fromisoformat(v['begin_day'])-timedelta(days=1)).isoformat()
            start,={x['start'] for x in values if x['accn']==v['acc'] and x['end']==str(end) and x.get('start') and
                349<=(end-date.fromisoformat(x['start'])).days<=379}
            rows=[]
            for pos,x in enumerate(values):
                kind={(start,str(end)):'YEAR',(start,nine):'NINE',(v['begin_day'],str(end)):'Q4'}.get((x.get('start'),x['end']))
                if not kind:continue
                k=x['accn'];issuers[k]=cik
                rows.append(dict(pos=pos,kind=kind,begin=x['start'],end=x['end'],acc=k,form=x['form'],filed=x['filed'],amount=str(x['val'])))
            check([x for x in rows if x['kind']=='NINE' or x['kind']=='YEAR' and x['acc'] in (v['acc'],v['revised'])]==obj['lines'],'缺漏')
            records[rid]=rows
    tasks,missing=locate([dict(cik=c,possible_id=k) for k,c in issuers.items()])
    check(not missing and all(tasks[k]==v for k,v in q['tasks'].items()),'时点覆盖')
    for k,r in refs['files'].items():check(accepted(tasks[k])==r,'原件')
    evidence={};stats=Counter();distinct=set();status=Counter();review=set()
    for rid,rows in records.items():
        report=previous['results'][rid];v=report['request'];f=v['acc'];y=v['revised']
        distinct.add((f,v['item'],v['begin_day'],v['reportperiod'],v['currency']))
        for x in rows:
            k=x['acc'];t=tasks[k]
            check(t['cik']==v['cik'] and t['filingDate']==x['filed'] and t['form'] in (x['form'],x['form']+'/A'),'字段')
            x.update(time=t['acceptanceDateTime'],task_form=t['form'],period=t['reportDate'],excluded=k==wrong)
            if k not in refs['files']:review.add(k)
        def exact(k,kind):
            x,=[x for x in rows if x['acc']==k and x['kind']==kind]
            return Decimal(x['amount'])
        def latest(kind):
            return last([x for x in rows if x['kind']==kind and not x['excluded']])
        check(exact(f,'Q4')==Decimal(v['raw_value']) and exact(y,'Q4')==Decimal(v['candidate']),'原始与后报')
        early=[x for x in rows if x['kind']=='NINE' and x['period']==x['end'] and x['task_form']=='10-Q' and x['time']<tasks[f]['acceptanceDateTime']]
        check(len(early)==1 and not early[0]['excluded'] and tasks[f]['acceptanceDateTime']==v['raw_time'],'先前报送')
        calc=exact(f,'YEAR')-Decimal(early[0]['amount'])
        check(calc==Decimal(report['prior_calculation']) and calc==v['ar'],'独立倒算')
        stats['BOTH' if calc==exact(f,'Q4') else 'SUBTRACTION_ONLY']+=1
        a,b,d=map(latest,['YEAR','NINE','Q4']);value=None
        if a and b:value=Decimal(a['amount'])-Decimal(b['amount'])
        direct=bool(d and Decimal(d['amount'])==v['mr'])
        cross=value==v['mr']
        flag='DIRECT_AND_DELTA' if direct and cross else 'DIRECT_ONLY' if direct else 'DELTA_ONLY' if cross else 'NEITHER'
        status[flag]+=1
        evidence[rid]=dict(request=v,series=rows,prior=early[0],year=a,nine=b,quarter=d,latest_delta=None if value is None else str(value),
            same_document=bool(a and b and a['acc']==b['acc']),classification=flag,distinct_amounts=sorted({x['amount'] for x in rows if x['kind']=='Q4'}),
            eligible=False)
    check(stats==Counter(previous['counts']) and len(distinct)==10 and last([]) is None and
       last([{'time':'t'},{'time':'t'}]) is None,'分母或并列')
    data=dict(policy=POLICY,program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,source=sha(BEFORE),archive=sha(source),index=sha(PACKAGE),
       rows=evidence,tasks=tasks,unverified=sorted(review),unique=len(distinct),prior=dict(stats),latest=dict(status),applied=0,eligible=False)
    OUT.mkdir(exist_ok=True,parents=True);print(save_new(PROOF,data),len(tasks),len(review),stats,status);check(read(PROOF)==data,'读回')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
