"""Use every historical discrepancy read as an anchor. No vendor-availability inference or changes to raw data."""
from collections import Counter,defaultdict
from decimal import Decimal
from pathlib import Path
from center import M,V,guard,check,sha,read,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from filing_amendment_ledger import REPORT as LEDGER,USES,USAGE
from filing_cross_period import extract,locate,FR,AMT,source,PACKAGE
from filing_cross_timeline import SCOPE as PRIOR,NOTES,clock,bill,order,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'全部历史差异跨期引用'/sha(SCRIPT)[:16]
SCOPE=OUT/'全期原始范围.json'
KEY=('cik','ns','tag','currency','begin_day','reportperiod')
POLICY=dict(BASE,目标='覆盖已登记的全部历史修订差异使用日，逐条列明跨报告期间的实际披露次序。',范围='锁定 1265 个原有试算使用位置。并非所有证券，也不扩大计算。',判断规则='锚定同一法律主体、原标签、货币、起止日。独立列出同日、早于原始披露、缺证及非同义标签。接收和申报均早于使用日才算此前。',业务边界='按当时公开信息复盘，不推断供应商已传递，不将修订或比较栏倒填。原始差异和证据仍保留。',完成条件='比对全部原始位置及对应版本，区分可定位和无法比较项，需双归档复查后才能取证。')
def key(x):
    return tuple(x[k] for k in KEY)
def freeze():
    ledger=read(LEDGER);prev=read(PRIOR);parts=read(FR)
    check(sha(LEDGER)=='0b21c6773619e09dda40025981d3cc2b0db47c36a245c91236a071a88f4b316e' and
        sha(PRIOR)=='d509508e90a4d1a78d9c3836e515f7d5ae1999093a2f8225d650c029625ab64a' and
        sha(NOTES)=='4c70d77c537ce72d87b293cc4454409e56936bf5c7f7310a79ce5d72586162a9' and
        ledger['scope']==sha(USAGE) and ledger['input']==sha(USES) and ledger['plan']==sha(PLAN) and prev['facts']==sha(FR),'范围')
    for m in parts['parts']:
        p=AMT/('%02d'%m['part'])
        check(sha(p/'逐件.json')==m['meta'] and sha(p/'金额.parquet')==m['file'],'金额分区')
    wrong=read(NOTES)['lgnd'][1];anchors={};uses=ledger['details'];read_keys=set()
    for u in uses:
        r=u['read'];k=key(r)
        check(u['key']==[r['ordinal'],r['item'],r['observation_date']] and tuple(u['key']) not in read_keys and not u['applied'],'使用')
        read_keys.add(tuple(u['key']))
        a={c:r[c] for c in (*KEY,'item','acc','raw_time','raw_value','pos')}
        check(anchors.setdefault(k,a)==a,'原件不唯一')
    ids={k:i for i,k in enumerate(sorted(anchors))}
    rows=[dict(anchors[k],rid=i) for k,i in ids.items()]
    events=extract(rows);issuers={e['acc']:e['member_cik'] for e in events}
    tasks,missing=locate([dict(cik=c,possible_id=k) for k,c in issuers.items()])
    check(not missing and tasks.keys()==issuers.keys() and all(tasks[k]==prev['tasks'][k] for k in tasks.keys()&prev['tasks'].keys()),'申报目录')
    loc=defaultdict(list);original={};priority={};risks=set()
    for i,e in enumerate(events):
        k=e['acc'];t=tasks[k];a=rows[e['rid']];j=a['rid'];exact=e['scope']=='EXACT'
        check(t['filingDate']==e['filed'] and t['cik']==e['member_cik']==a['cik'] and t['form'] in (e['form'],e['form']+'/A'),'主键')
        stamp=t['acceptanceDateTime'];period=t['reportDate'];changed=exact and Decimal(e['raw_value'])!=Decimal(a['raw_value'])
        cmp='ALTERNATE' if not exact else 'DIFFERENT' if changed else 'EQUAL'
        rel=order(clock(stamp),clock(a['raw_time']))
        if exact and k==a['acc'] and e['pos']==int(a['pos']):
            check(not changed and j not in original and rel=='AT','原始位置')
            original[j]=i
        e.update(stamp=stamp,period=period,comparison=cmp,relative=rel,known_year_issue=k==wrong)
        loc[j].append(i)
        if changed:risks.add(j)
    check(len(original)==len(rows)==267 and len(uses)==1265 and len(events)==582 and len(tasks)==511,'初始分母')
    audited=[];stats=Counter();links=Counter()
    for u in uses:
        x=u['read'];j=ids[key(x)];day=x['observation_date']
        positions=[];before=[];excluded=[]
        for i in loc[j]:
            e=events[i];k=e['acc'];span=bill(e,day)
            compatible=e['scope']=='EXACT' and not e['known_year_issue']
            if span=='BEFORE' and compatible:before.append(i)
            else:excluded.append(i)
            links[span+'_'+e['comparison']]+=1
            positions.append([i,span])
            rank=1 if compatible and j in risks else 2 if i==original[j] else 3 if compatible else 4
            priority[k]=min(priority.get(k,rank),rank)
        last=max((events[i]['stamp'] for i in before),default=None)
        at=[i for i in before if events[i]['stamp']==last]
        values={Decimal(events[i]['raw_value']) for i in at}
        state='MISSING' if not values else 'AMBIGUOUS' if len(values)>1 else 'CHANGE' if Decimal(x['raw_value']) not in values else 'SAME'
        same_ar=Decimal(x['ar']) in values if len(values)==1 else None
        stats[state]+=1
        audited.append(dict(key=u['key'],rid=j,origin=original[j],positions=positions,excluded=excluded,latest=at,state=state,
            agrees_ar=same_ar,earlier_group=u['before_after'],availability='UNPROVEN',eligible=False))
    return dict(program=sha(SCRIPT),policy=POLICY,version=RULE,plan=sha(PLAN),snapshot=V,prior=sha(PRIOR),ledger=sha(LEDGER),
        source=sha(source),archive=sha(PACKAGE),notes=sha(NOTES),anchors=rows,events=events,uses=audited,
        tasks=tasks,priority=priority,counts=dict(stats),links=dict(links),changed=sorted(risks),eligible=False,applied=0)
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):
        guard(OUT,3<<30);OUT.mkdir(exist_ok=True,parents=True)
        cfg=freeze()
        print(save_new(SCOPE,cfg),cfg['counts'],cfg['links'],len(cfg['changed']),Counter(cfg['priority'].values()))
