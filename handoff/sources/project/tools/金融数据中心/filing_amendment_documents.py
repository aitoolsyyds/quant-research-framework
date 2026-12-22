"""Read filed exhibits and count every exact fact including duplicate XML occurrences."""
from collections import Counter,defaultdict
from pathlib import Path
from decimal import Decimal
import re
from center import M,V,guard,check,read,sha,external_output_lock
from governance import PLAN,WORK,RULE
from evidence import save_new
from filing_amendment_ledger import REPORT as LEDGER,USAGE,POLICY as BASE
from filing_amendment_focus import REPORT as FOCUS
from filing_amendment_usage import OUT as SOURCE
from symbol_documents import parse
from filing_amendment_review import locate
SCRIPT=Path(__file__)
OUT=WORK/'历史引用报送语境复核'/sha(SCRIPT)[:16]
REPORT=OUT/'结构化对比.json'
POLICY=dict(BASE,目标='核实全部涉及旧差异引用的后续修订及出现同语境金额变化的前件。保留主件说明、所有 XML 匹配位置和原生接收时间。',
 判断规则='核对完整长度、文件头、主体、报送号、日期及主件。以 CIK、无分部维度、相同期间、币种、会计体系和标签比对同一事实。多份位置相同保留全部，空值、不同值、无语境、无实例、解析失败分别列示。目录件数差异不得视为已验。',
 业务边界='发布人原件与 SEC 公司事实来自相同申报，比较用来识别语境、修订和提取差异。金额相同不代表供应商输入或当时可用时间已通过。')
def unit(k,t,ref,targets):
    h,texts=parse(t,ref);primary=h['primary']
    check(all(h['checks'][i] for i in ('cik','accession','form','bytes','filed','primary')),'主件身份 '+k)
    b=texts[primary[0]]
    m=re.search(r'\bexplanatory note\b|\bthis amendment\b|\bpurpose of (?:the |this )?amendment',b,re.I)
    i=m.start() if m else 0
    desired=[dict(tag=v['tag'],cik=v['cik'],begin=v['begin_day'],key=[v['ticker'],v['dimension'],v['date'],v['reportperiod']],
            ordinal=n,ar=v['ar'],xml=v['raw_value'],currency=v['currency']) for n,v in targets.items()]
    x=locate(Path(ref['path']).read_bytes(),desired)
    by={a['ordinal']:a for a in x['facts']}
    results=[]
    for rid,v in targets.items():
        expected=v['new_value'] if k==v['revised'] else v['raw_value']
        matched=[j for j in by.get(rid,{}).get('hits',[]) if v['ns'] in j['ns'].split('/')]
        nums={Decimal(j['value']) for j in matched if j['value'] is not None}
        if x['status']!='READ':status=x['status']
        elif not matched:status='ABSENT'
        elif len(nums)!=1 or any(a['value'] is None for a in matched):status='AMBIGUOUS'
        elif expected is None:status='ONLY_IN_FILE'
        elif Decimal(expected) not in nums:status='CONFLICT'
        else:status='MATCH'
        results.append(dict(rid=rid,expected=expected,status=status,positions=[j['pos'] for j in matched],values=sorted(map(str,nums))))
    return dict(task=t,ref=ref,header=h,excerpt=b[i:i+2000],offset=i,explicit_marker=bool(m),instance=x,results=results,eligible=False)
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    ledger=read(LEDGER);cfg=read(USAGE)
    check(sha(LEDGER)=='0b21c6773619e09dda40025981d3cc2b0db47c36a245c91236a071a88f4b316e'
        and ledger['scope']==sha(USAGE) and ledger['version']==RULE and ledger['plan']==sha(PLAN) and ledger['snapshot']==V,'范围')
    raw=SOURCE/'清单-301-19.json';rc=read(raw)
    check(rc['scope']==sha(USAGE),'原件库')
    binding=dict(program=sha(SCRIPT),ledger=sha(LEDGER),usage=sha(USAGE),sources=sha(raw))
    wanted=defaultdict(dict);changed=set()
    for item in ledger['details']:
        for v in item['events']:
            k=v['revised'];n=v['rid'];wanted[k][n]=v
            if v['comparison']=='CHANGED':changed.add(n)
    check(len(wanted)==266 and len(changed)==14,'修订')
    refs={k:rc['files'][k]['ref'] for k in wanted}
    if FOCUS.exists():
        foc=read(FOCUS)
        for item in ledger['details']:
            for v in item['events']:
                if v['comparison']=='CHANGED':
                    k=v['acc'];wanted[k][v['rid']]=v;refs[k]=foc['files'][k]
    files={};states=Counter();instances=Counter();flags=defaultdict(list);matched=defaultdict(list);pending={}
    for k,targets in wanted.items():
        t=cfg['tasks'][k];r=refs[k];p=Path(r['path']);f=OUT/(k+'.json')
        check(sha(p)==r['digest'] and sha(p.with_suffix('.txt.json'))==r['source'],'申报')
        if not f.exists():save_new(f,dict(binding=binding,**unit(k,t,r,targets)))
        doc=read(f)
        check(doc['binding']==binding and doc['ref']==r and doc['task']==t and [a['rid'] for a in doc['results']]==list(targets),'回执')
        files[k]=sha(f);instances[doc['instance']['status']]+=1
        for name,ok in doc['header']['checks'].items():
            if not ok:flags[name].append(k)
        for a in doc['results']:
            states[a['status']]+=1
            if a['rid'] in changed:matched[str(a['rid'])].append([k,a['status'],a['values']])
            if a['status'] in ('ONLY_IN_FILE','CONFLICT','AMBIGUOUS','PARSE_REVIEW'):
                pending.setdefault(k,[]).append(a)
        if len(files)%50==0:print(len(files),flush=True)
    full=len(files)==280
    check(len(files) in (266,280) and len(matched)==14 and all(len(a)==(2 if full else 1) for a in matched.values()),'全量复读')
    result=dict(binding=binding,policy=POLICY,counts=dict(states),instances=dict(instances),files=files,flags=dict(flags),
        matched=dict(matched),pending=pending,focus=sha(FOCUS) if full else None,eligible=False,applied=0)
    dest=REPORT if full else OUT/'修订件.json'
    print(save_new(dest,result),states,instances,{k:len(s) for k,s in flags.items()},len(pending))
    check(read(dest)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
