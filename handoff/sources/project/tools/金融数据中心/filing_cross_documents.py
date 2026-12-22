"""Validate only committed SEC submissions and retain all unresolved entries in each coverage report."""
import argparse,hashlib
from pathlib import Path
from decimal import Decimal
from collections import defaultdict,Counter
from center import V,M,guard,check,sha,read,external_output_lock
from governance import RULE,WORK,PLAN
from evidence import save_new
from filing_cross_period import FS,FAMILY,ALL,RECORDS,SCOPE,reference,K,path
from filing_cross_denominator import PROOF as DENOM,POLICY as BASE
from filing_amendment_forms_check import inspect
from filing_amendment_coverage import facts
SCRIPT=Path(__file__)
OUT=WORK/'跨期申报原件逐项核验'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='原件金额、接收时点和实际报表版本逐件查验，按来源完整性及比较口径分开统计。',判断规则='按申报号、法律主体、分类体系、概念、起止日和币种复核所有命中位置及金额。主文档和实例不一致时不得作自动更正。',失败恢复='保持已写入且摘要一致的单件。上游仅选已提交文件，后续到件生成新范围回执。',完成条件='全部归档事件计入分母。两种解析及原始标签一致的结果仅确认数值出处。未取到文件、不可读、同名异值和未确认时点分别保留。')
def targets(cfg):
    sets=defaultdict(list)
    for i,e in enumerate(cfg['events']):
        sets[e['acc']].append(dict(rid=i,ns=e['ns'],tag=e['tag'],currency=e['unit'],begin_day=e['start_day'],
            reportperiod=e['end_day'],raw_value=e['raw_value'],candidate=e['raw_value']))
    check(sets.keys()==cfg['tasks'].keys(),'目录')
    return sets
def inspect_one(k,t,ref,items):
    a=inspect(t,ref,items);a.pop('risks',None)
    b=facts(t,ref,items)
    check(a['state']==b['state'] and a['header']['checks']==b['checks'] and a.get('instance')==b.get('instance'),'解析器 '+k)
    if a['state']=='READ':
        check(len(a['results'])==len(items)==len(b['values']),'明细')
        for x,item in zip(a['results'],items,strict=True):
            y=b['values'][str(item['rid'])]
            check(x['rid']==item['rid'] and [(r[0],r[1],r[2],r[4]) for r in y['hits']]==[(r[0],r[2],r[6],r[1]) for r in x['hits']],'原件位置 '+k)
            status='MISSING' if not y['hits'] else 'AMBIGUOUS' if y['amount'] is None else 'MATCH' if Decimal(y['amount'])==Decimal(item['candidate']) else 'CONFLICT'
            check(status==x['status'],'数值 '+k)
            x.pop('changed',None);x['decimals']=[r[3] for r in y['hits']]
    flags=[name for name,val in b['checks'].items() if not val]
    for field,want in [('DocumentType',t['form']),('DocumentPeriodEndDate',t['reportDate']),('EntityCentralIndexKey',t['cik']),
            ('AmendmentFlag',str(t['form'].endswith('/A')).lower())]:
        if not want or a.get('labels',{}).get(field)!=[want]:flags.append(field)
    return dict(program=sha(SCRIPT),source=sha(SCOPE),receipt=ref,instance=a.get('instance'),checks=b['checks'],
        labels=a.get('labels',{}),flags=flags,state=a['state'],results=a['results'],eligible=False)
def run(limit):
    guard(OUT,6<<30);cfg=read(SCOPE);prior=read(ALL);sets=targets(cfg)
    check(sha(DENOM)=='9d6477bce7858529eac45de239377ab841825748ef907989419a2835a54f4f59' and
      read(DENOM)['source']==sha(SCOPE) and cfg['family']==sha(ALL) and prior['scope']==sha(FAMILY) and cfg['plan']==sha(PLAN),'分母')
    available=[k for k in cfg['order'] if k==K or path(cfg['tasks'][k]).is_file()]
    OUT.mkdir(exist_ok=True,parents=True)
    files={};states={};issues=Counter();status=Counter();done=0;replayed=0
    for k in available:
        p=OUT/(k+'.json');t=cfg['tasks'][k];items=sets[k]
        if limit and done>=limit and not p.exists():continue
        ref=reference(t)
        if not p.exists():
            result=inspect_one(k,t,ref,items);save_new(p,result);done+=1
            if done%40==0:print('新核',done,k,flush=True)
        d=read(p)
        check(d['receipt']==ref and d['source']==sha(SCOPE) and d['program']==sha(SCRIPT) and not d['eligible'],'原件关联')
        files[k]=sha(p);issues.update(d['flags']);status[d['state']]+=1
        raw={}
        if k in prior['files']:
            b=RECORDS/(k+'.json');check(sha(b)==prior['files'][k],'旧版')
            prev=read(b);check(prev['receipt']==ref and prev['state']==d['state'] and prev.get('instance')==d['instance'],'实例')
            raw={r['rid']:r for r in prev['results']}
        by={x['rid']:x for x in d['results']}
        if d['state']=='READ':check(len(by)==len(items)==len(d['results']),'漏行')
        for item in items:
            i=item['rid'];e=cfg['events'][i]
            check(i not in states,'重复')
            if e['family'] and e['scope']=='EXACT' and d['state']=='READ':
                h=raw[e['rid']]
                check(h['hits']==by[i]['hits'],'先前位置变化');replayed+=1
            states[i]=by[i]['status'] if i in by else d['state']
    counts=Counter();risk=Counter();clock=Counter()
    for i,e in enumerate(cfg['events']):
        state=states.get(i,'PENDING_DOCUMENT');counts[state]+=1
        if e['role']=='LATER' and e['comparison']=='DIFFERENT':risk[state]+=1
        if e['acc'] in files:clock['CHECKED' if read(OUT/(e['acc']+'.json'))['checks']['timestamp'] else 'CONFLICT']+=1
    check(sum(counts.values())==len(cfg['events']) and sum(risk.values())==192,'分母变化')
    suffix=hashlib.sha256('\n'.join(sorted(files)).encode()).hexdigest()[:16]
    dest=OUT/f'归档对照-{len(files)}-{suffix}.json'
    result=dict(policy=POLICY,program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,source=sha(SCOPE),scope=sha(DENOM),files=files,
        pending=sorted(sets.keys()-files.keys()),status=dict(status),flags=dict(issues),counts=dict(counts),changed=dict(risk),clock=dict(clock),
        states=[states.get(i,'PENDING_DOCUMENT') for i in range(len(cfg['events']))],replayed=replayed,eligible=False,applied=0)
    print(dest.name,save_new(dest,result),counts,issues,status,clock,risk,replayed,flush=True);check(read(dest)==result,'回读')
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--limit',type=int,default=0)
    with external_output_lock(M/'中心.lock'):run(p.parse_args().limit)
