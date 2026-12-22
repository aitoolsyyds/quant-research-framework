"""Re-read each affected tag across the full period family. Keep clocks and amount support separate."""
import argparse
from collections import Counter,defaultdict
from pathlib import Path
from decimal import Decimal
from center import M,V,guard,read,sha,check,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from filing_amendment_family import SCOPE,FS,ATT,OUT as INPUT,POLICY as BASE
from filing_amendment_forms_check import inspect
from filing_amendment_forms import LEDGER,DOCS
SCRIPT=Path(__file__)
OUT=WORK/'修订先后版本比对'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='逐项在同组历史版本重建无分部财报语境。分开原报、后续申报、版本间首次观察差异、反转和重复。',核验依据='按两种 XML 解析器比对发行人、起止日、币种、标签、位置及金额。申报接收时刻只代表 SEC 接收，不代替供应商到达时刻。',判断规则='比较相邻申报。无实例、重复冲突、时间风险和跨缺口不认定变化时点。相同只代表该语境值相同。',业务边界='仅 SEC 申报事实。标签间口径、实际报表修订和供应商状态另验。',输出='逐份原件结果和逐位置时间序列，包含历史引用和缺失情况。',完成条件='全部申报与应查位置有状态，实际变化、重复及不可比单列。')
def valued(r):
    if not r or r['status'] not in ('MATCH','CONFLICT'):return None
    x,={Decimal(z[-1]) for z in r['hits']}
    return x
def classify(baseline,cur,prev,later):
    if cur is None:return 'UNRESOLVED_CURRENT'
    if baseline is None:return 'UNRESOLVED_BASE'
    if cur==baseline:return 'SAME'
    if prev is None:return 'CHANGED_GAP'
    if cur==prev:return 'CHANGED_REPEAT'
    if baseline in later:return 'CHANGED_THEN_BASE'
    return 'CHANGED_STEP'
def run(n):
    guard(OUT,5<<30);cfg=read(SCOPE);src=INPUT/f'清单-{n}.json';receipt=read(src);tasks=cfg['tasks']
    check(sha(SCOPE)==receipt['scope']=='7c22b492450774c4045fdf4e90431a8bc54c87f6237605f25c28459100ef428a'
        and sha(PLAN)==cfg['plan'] and sha(FS)==cfg['facts'] and sha(ATT)==cfg['source']
        and set(receipt['files'])==set(cfg['order'][:n]),'范围')
    raw=read(FS);check(sha(LEDGER)==read(DOCS)['binding']['ledger'],'引用')
    inputs=defaultdict(list);uses=defaultdict(list);included={}
    for v in raw['rows']:
        family=cfg['groups'][v['acc']]
        if not set(family)<=receipt['files'].keys():continue
        included[v['rid']]=v
        for k in family:inputs[k].append(v)
    for d in read(LEDGER)['details']:
        for ev in d['events']:
            if ev['rid'] in included:uses[ev['rid']].append([*d['key'],ev['timing']])
    check(inputs.keys()==receipt['files'].keys(),'应有件')
    OUT.mkdir(exist_ok=True,parents=True)
    states=Counter();files={};obs={};metrics=Counter()
    for k,ref in receipt['files'].items():
        dst=OUT/(k+'.json');t=tasks[k];f=Path(ref['path'])
        check(sha(f)==ref['digest'] and sha(f.with_suffix('.txt.json'))==ref['source'],'字节')
        if not dst.exists():
            data=inspect(t,ref,inputs[k])
            data.pop('risks',None)
            issues=[name for name,ok in data['header']['checks'].items() if not ok]
            if data['state']=='READ':
                for tag,expected in [('DocumentType',t['form']),('AmendmentFlag','true' if t['form'].endswith('/A') else 'false'),
                      ('EntityCentralIndexKey',t['cik']),('DocumentPeriodEndDate',t['reportDate'])]:
                    if data['labels'].get(tag)!=[expected]:issues.append(tag)
            save_new(dst,dict(program=sha(SCRIPT),binding=sha(SCOPE),flags=issues,**data))
        d=read(dst)
        check(d['binding']==sha(SCOPE) and d['program']==sha(SCRIPT) and d['receipt']==ref,'版本')
        files[k]=sha(dst);states[d['state']]+=1;metrics.update(d['flags'])
        found={v['rid']:v for v in d['results']}
        check(len(found)==len(d['results']) and (set(found)=={x['rid'] for x in inputs[k]} if d['state']=='READ' else not found),'字段')
        for v in inputs[k]:obs[k,v['rid']]=found.get(v['rid'])
    series=[];counts=Counter()
    for rid,v in included.items():
        base=v['acc'];k=v['revised'];family=cfg['groups'][base];i=family.index(base);j=family.index(k)
        stamps=[tasks[u]['acceptanceDateTime'] for u in family]
        check(i<j and stamps[i]==v['raw_time'] and stamps[j]==v['stamp'] and all(tasks[u]['cik']==v['cik'] and tasks[u]['reportDate']==v['reportperiod'] for u in family),'身份时间')
        values=[valued(obs[u,rid]) for u in family]
        check(values[j]==Decimal(v['candidate']),'修订语境')
        status=classify(values[i],values[j],values[j-1],values[j+1:])
        risk=v['clock_risk'] or len(set(stamps))!=len(stamps)
        if values[i] is not None and values[i]!=Decimal(v['raw_value']):status='BASE_CONFLICT'
        counts[status]+=1
        series.append(dict(rid=rid,chain=family,stamps=stamps,start=i,target=j,values=[None if x is None else str(x) for x in values],
            state=status,risk=risk,usage=uses[rid],eligible=False))
    check(len(series)==len(included) and len(files)==n and (n!=660 or len(series)==758),'分母')
    doc=dict(policy=POLICY,program=sha(SCRIPT),scope=sha(SCOPE),input=sha(src),ledger=sha(LEDGER),plan=sha(PLAN),snapshot=V,version=RULE,
       files=files,states=dict(states),risks=dict(metrics),series=series,counts=dict(counts),applied=0,eligible=False)
    dst=OUT/f'时序-{n}.json';print(save_new(dst,doc),states,counts,metrics);check(read(dst)==doc,'读回')
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--count',type=int,required=True,choices=[20,94,660])
    with external_output_lock(M/'中心.lock'):run(p.parse_args().count)
