"""Read the committed subset without dropping unanswered historical positions."""
import hashlib
from collections import Counter
from pathlib import Path
from center import M,V,guard,sha,read,check,external_output_lock
from evidence import save_new
from governance import RULE,PLAN,WORK
from filing_usage_sources import BIND,SCOPE,PROOF,scope,reference,path,POLICY as BASE
from filing_cross_documents import targets,inspect_one,SCRIPT as INSPECTOR
from filing_cross_dates import examine,SCRIPT as DATES
from filing_cross_envelope import manifest,SCRIPT as ENVELOPE
SCRIPT=Path(__file__)
OUT=WORK/'历史使用日前后报核对'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='仅按真实原件逐项确认历史使用位置的原报和当日之前最新披露，保留未来事件并禁止未来回填。',判断规则='比较两种 XML 解析、文件元数据、单位、日期和金额。已识别年期错误不得用于证明。全套披露核实与两个端点相符分开。',完成条件='每个原始位置及每次使用有状态。金额命中本身不能证明版本适用，申报正文与财务含义还需核对。')
def inspect_file(k,t,ref,items):
    raw=inspect_one(k,t,ref,items)
    raw.update(source=sha(SCOPE))
    date=examine(k,t,raw);attachment=manifest(k,t,ref)
    check((attachment['actual'],attachment['declared'])==(date['actual'],date['declared']),'计数')
    return dict(program=sha(SCRIPT),binding=sha(BIND),filing=k,raw=raw,date=date,attachment=attachment,eligible=False)
def run():
    guard(OUT,4<<30);cfg=read(SCOPE);bound=read(BIND)
    check(sha(PROOF)=='f488734c4b67cfd817476a75d3a42203153de787560d7b8c8f1420c0217bd164' and read(PROOF)['source']==sha(SCOPE) and bound==scope(cfg),'范围')
    OUT.mkdir(exist_ok=True,parents=True);tasks=cfg['tasks'];events=cfg['events'];items=targets(cfg)
    keys=[k for k in bound['order'] if path(tasks[k]).is_file()]
    states=['PENDING']*len(events);flags={};files={};docs=Counter();counts=Counter()
    for k in keys:
        p=OUT/(k+'.json');ref=reference(tasks[k])
        if not p.exists():save_new(p,inspect_file(k,tasks[k],ref,items[k]))
        x=read(p);r=x['raw'];date=x['date'];att=x['attachment']
        check(x['program']==sha(SCRIPT) and x['binding']==sha(BIND) and x['filing']==k and r['receipt']==date['receipt']==att['receipt']==ref
            and r['program']==sha(INSPECTOR) and r['source']==sha(SCOPE) and date['program']==sha(DATES) and att['program']==sha(ENVELOPE),'单件绑定')
        files[k]=sha(p);docs[r['state']]+=1;counts[att['state']]+=1
        errors=set(r['flags'])-{'documents'}
        if not date['header_match'] or not date['context_match'] or not date['label_match']:errors.add('PERIOD')
        if att['state']=='REVIEW':errors.add('ENVELOPE')
        if errors:flags[k]=sorted(errors)
        by={z['rid']:z['status'] for z in r['results']}
        if r['state']=='READ':check(by.keys()=={item['rid'] for item in items[k]},'漏项')
        for item in items[k]:
            i=item['rid'];check(states[i]=='PENDING' and events[i]['acc']==k,'单条事件')
            states[i]=by.get(i,r['state'])
        if len(files)%100==0:print(len(files),flush=True)
    def state(ix):
        if not ix:return 'MISSING'
        if any(states[i]=='PENDING' for i in ix):return 'PENDING'
        if any(states[i]!='MATCH' for i in ix):return 'CHECK_VALUE'
        if any(events[i]['known_year_issue'] or events[i]['acc'] in flags for i in ix):return 'MATCH_WITH_FLAGS'
        return 'MATCH'
    links=[];diff=Counter();coverage=Counter();total=Counter();changed_keys=set()
    for n,u in enumerate(cfg['uses']):
        ix=[u['origin'],*u['latest']]
        ends=state(ix);all_refs=state([p[0] for p in u['positions']])
        if u['state']=='CHANGE':
            diff[ends]+=1;changed_keys.update(events[i]['acc'] for i in ix)
        coverage[all_refs]+=1;total[ends]+=1
        links.append(dict(ordinal=n,key=u['key'],ends=ends,all_refs=all_refs,changed=u['state']=='CHANGE',eligible=False))
    check(len(links)==1265 and len(states)==582 and sum(diff.values())==53 and len(changed_keys)==52,'覆盖')
    suffix=hashlib.sha256('\n'.join(sorted(files)).encode()).hexdigest()[:16]
    dest=OUT/f'引用复验-{len(files)}-{suffix}.json'
    report=dict(program=sha(SCRIPT),binding=sha(BIND),source=sha(SCOPE),policy=POLICY,version=RULE,plan=sha(PLAN),snapshot=V,
        files=files,pending=sorted(tasks.keys()-files.keys()),states=states,events=dict(Counter(states)),checks=flags,
        filing_states=dict(docs),attachments=dict(counts),pairs=dict(total),changed=dict(diff),coverage=dict(coverage),
        pending_changed=sorted(changed_keys-files.keys()),uses=links,eligible=False,applied=0)
    print(dest.name,save_new(dest,report),docs,Counter(states),total,diff,coverage,len(report['pending_changed']),flush=True)
    check(read(dest)==report,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
