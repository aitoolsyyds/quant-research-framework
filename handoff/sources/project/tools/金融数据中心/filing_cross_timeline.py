"""Separate the financial period, filing date and acceptance clock before replaying historical references."""
import argparse,re
from collections import Counter,defaultdict
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo
from center import M,V,sha,check,guard,external_output_lock,read
from evidence import save_new
from governance import WORK,PLAN,RULE
from normalize import connect
from filing_cross_documents import OUT as DOCS,SCOPE,DENOM,FS,ALL,POLICY as BASE,SCRIPT as VERIFIER
from filing_amendment_notes import PROOF as NOTES
from filing_family_complete import LEDGER
SCRIPT=Path(__file__)
OUT=WORK/'跨期比较时点复验'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='将比较栏、实际披露先后顺序和历史使用日分开复核。',范围='原归档全部引用及对应历史使用位置，比较以各自的特定修订版为准。',判断规则='只对齐同主体、概念、单位和起止日。纽约接收日和申报日均严格早于观察日才列在此前披露，不能据此推断供应商到达。正文期末和索引分歧、缺报、错误年度另列。',独立验收='逐项对照原件，Python Decimal 和 DuckDB 精确金额、UTC 时序、纽约日界双算。',完成条件='原始位置、引用、使用日全部可回查，不把金额相符推为年期正确，不回填或更正历史。')
def order(a,b):
    return 'BEFORE' if a<b else 'AT' if a==b else 'AFTER'
def clock(s):
    t=datetime.fromisoformat(s.replace('Z','+00:00'))
    check(t.tzinfo is not None,'时区')
    return t
def bill(e,day):
    d=max(e['filed'],clock(e['stamp']).astimezone(ZoneInfo('America/New_York')).date().isoformat())
    return order(d,day)
def trend(seq):
    if not seq:return 'NO_COMPARISON'
    observed=set()
    for vals in seq:
        if len(vals)>1:return 'SIMULTANEOUS_CONFLICT'
        observed.update(vals)
    if len(observed)==1:return 'UNCHANGED'
    return 'RETURNED' if seq[-1]==seq[0] else 'CHANGED'
def control():
    e=dict(filed='2016-01-12',stamp='2016-01-13T00:01:00Z')
    check([bill(e,d) for d in ['2016-01-11','2016-01-12','2016-01-13']]==['AFTER','AT','BEFORE'] and
        bill(dict(e,filed='2016-01-13'),'2016-01-13')=='AT' and trend([{0},{1},{0}])=='RETURNED'
        and trend([{2,3}])=='SIMULTANEOUS_CONFLICT' and trend([])=='NO_COMPARISON','边界测试')
def independent(events,refs,usage):
    with connect() as db:
        db.execute('create temp table ev(i int,rid int,actual timestamptz,selected timestamptz,filing date,period date,ending date,amount decimal(38,6),basis decimal(38,6),concept boolean)')
        db.executemany('insert into ev values(?,?,?,?,?,?,?,?,?,?)',[(i,e['rid'],e['stamp'],refs[e['rid']]['stamp'],e['filed'],e['period'] or None,e['end_day'],e['raw_value'],refs[e['rid']]['candidate'],e['scope']=='EXACT') for i,e in enumerate(events)])
        db.execute('create temp table uses(rid int,day0 date)')
        db.executemany('insert into uses values(?,?)',[(a,k[2]) for a,k in usage])
        seq=db.execute("""select i, case when actual<selected then 'BEFORE' when actual=selected then 'AT' else 'AFTER' end,
             case when not concept then 'NOT_COMPARABLE' when amount=basis then 'EQUAL' else 'DIFFERENT' end,
             case when period is null then 'UNKNOWN' when period>ending then 'LATER' when period=ending then 'SAME' else 'PRIOR' end from ev order by i""").fetchall()
        cut=db.execute("""select i,cast(day0 as varchar),case when d<day0 then 'BEFORE' when d=day0 then 'AT' else 'AFTER' end
             from (select i,day0,greatest(filing,cast(timezone('America/New_York',actual) as date)) d from ev join uses using(rid))""").fetchall()
    return seq,sorted(cut)
def run(name):
    control()
    check(re.fullmatch(r'归档对照-\d+-[0-9a-f]{16}\.json',name) is not None,'范围文件名')
    guard(OUT,3<<30)
    p=DOCS/name;doc=read(p);cfg=read(SCOPE);events=cfg['events']
    check(doc['program']==sha(VERIFIER) and doc['scope']==sha(DENOM) and doc['source']==sha(SCOPE)==read(DENOM)['source']
        and cfg['source']==sha(FS) and cfg['family']==sha(ALL) and doc['plan']==sha(PLAN) and doc['snapshot']==V and doc['version']==RULE,'来源版本')
    check(sha(LEDGER)=='0b21c6773619e09dda40025981d3cc2b0db47c36a245c91236a071a88f4b316e' and
        sha(NOTES)=='4c70d77c537ce72d87b293cc4454409e56936bf5c7f7310a79ce5d72586162a9','历史使用与已知反例')
    wrong=read(NOTES)['lgnd'][1];refs={v['rid']:v for v in read(FS)['rows']}
    usage={(a['rid'],tuple(v[:3])):v[3] for a in read(ALL)['series'] for v in a['usage']}
    actual={(x['rid'],tuple(u['key'])):u['read'] for u in read(LEDGER)['details'] for x in u['events'] if x['rid'] in refs}
    check(usage.keys()==actual.keys() and len(actual)==33 and len(refs)==758,'使用范围')
    marks,days=independent(events,refs,usage)
    out={};raw={};by=defaultdict(list);risks=[];intervals=Counter()
    for k,h in doc['files'].items():
        f=DOCS/(k+'.json');check(sha(f)==h,'原件核验');v=read(f);raw[k]=v
        for r in v['results']:
            j=r['rid'];check(events[j]['acc']==k and doc['states'][j]==r['status'] and j not in out,'引用');out[j]=r['status']
    details=[]
    for i,e in enumerate(events):
        rid=e['rid'];a=refs[rid];k=e['acc'];d=raw.get(k)
        delta=order(clock(e['stamp']),clock(a['stamp']))
        eq=(e['cik'],e['ns'],e['tag'],e['unit'],e['start_day'],e['end_day'])==(a['cik'],a['ns'],a['tag'],a['currency'],a['begin_day'],a['reportperiod'])
        check(eq==(e['scope']=='EXACT') and marks[i]==(i,delta,e['comparison'],e['role']) and (delta=='AFTER')==e['after_target'],'口径或先后冲突')
        state=out.get(i,d['state'] if d else 'PENDING_DOCUMENT')
        check(state==doc['states'][i] and state!='READ','状态')
        period=d['labels'].get('DocumentPeriodEndDate',[]) if d else []
        flags=[] if not d else d['flags']
        valid=bool(d and all(d['checks'].get(j) for j in ('cik','form','accession','filed','timestamp')))
        reason=('ALTERNATE_CONCEPT' if not eq else state if state!='MATCH' else 'CLOCK_OR_ID' if not valid else 'WRONG_YEAR' if k==wrong
            else 'PERIOD_UNKNOWN' if not e['period'] else 'PERIOD_CONFLICT' if period!=[e['period']] else 'ALIGNED')
        details.append(dict(index=i,relative=delta,state=state,reason=reason,statement_end=period,flags=flags))
        by[rid].append(i)
        if e['role']=='LATER' and e['comparison']=='DIFFERENT':
            risks.append(i);intervals[delta+'_'+reason]+=1
    check(len(risks)==192 and len(details)==3065 and len(by)==758,'归档分母')
    histories=[]
    for rid,ix in sorted(by.items()):
        a=refs[rid];seen=defaultdict(set);exact=[];after=[];targets=[]
        for i in ix:
            e=events[i]
            if e['scope']!='EXACT':continue
            exact.append(i);seen[e['stamp']].add(Decimal(e['raw_value']))
            if e['acc']==a['revised'] and e['pos']==int(a['fact_pos']):targets.append(i)
            if e['role']=='LATER' and details[i]['relative']=='AFTER':after.append(i)
        check(len(targets)==1 and details[targets[0]]['relative']=='AT','修订位置')
        histories.append(dict(rid=rid,focus=targets[0],indices=ix,archive_pattern=trend([seen[t] for t in sorted(seen)]),
            after=after,unresolved=[i for i in exact if details[i]['reason']!='ALIGNED'],eligible=False))
    tested=[];expected=[]
    for (rid,key),span in sorted(usage.items()):
        u=actual[rid,key];a=refs[rid]
        check(all(a[c]==u[c] for c in ('acc','tag','ns','currency','begin_day','reportperiod','cik','item')),'使用对象')
        prior=[];other=[];separate=[]
        for i in by[rid]:
            e=events[i];when=bill(e,key[2]);expected.append((i,key[2],when))
            if when!='BEFORE':other.append(i)
            elif details[i]['reason']!='ALIGNED':separate.append(i)
            else:prior.append(i)
        at=max((events[i]['stamp'] for i in prior),default=None)
        last=[i for i in prior if events[i]['stamp']==at]
        vals={Decimal(events[i]['raw_value']) for i in last}
        match='UNRESOLVED' if len(vals)!=1 else 'SAME' if Decimal(u['ar']) in vals else 'DIFFERENT'
        tested.append(dict(rid=rid,key=list(key),span=span,prior=prior,excluded=separate,day_or_later=other,latest=last,relative_ar=match,
            availability='UNPROVEN',eligible=False))
    check(sorted(expected)==days and not any(events[i]['acc']==wrong for t in tested for i in t['prior']),'独立日界或已知错误')
    counts=dict(events=dict(Counter(x['reason'] for x in details)),changes=dict(intervals),filings=len({events[i]['acc'] for i in risks}),
        changed_refs=len({events[i]['rid'] for i in risks}),changed_keys=len({tuple(events[i][k] for k in ('cik','ns','tag','unit','start_day','end_day')) for i in risks}),
        archive=dict(Counter(x['archive_pattern'] for x in histories)),unresolved=sum(bool(x['unresolved']) for x in histories),
        usage=dict(Counter(x['relative_ar'] for x in tested)),observations=len(tested),day_checks=len(expected))
    result=dict(program=sha(SCRIPT),source=sha(SCOPE),documents=sha(p),file=name,ledger=sha(LEDGER),known=sha(NOTES),policy=POLICY,
        snapshot=V,version=RULE,plan=sha(PLAN),counts=counts,risks=risks,events=details,series=histories,uses=tested,applied=0,eligible=False)
    dest=OUT/name.replace('归档对照','时点复验');OUT.mkdir(exist_ok=True,parents=True)
    print(dest.name,save_new(dest,result),counts,flush=True);check(read(dest)==result,'回读')
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--report',required=True)
    with external_output_lock(M/'中心.lock'):run(p.parse_args().report)
