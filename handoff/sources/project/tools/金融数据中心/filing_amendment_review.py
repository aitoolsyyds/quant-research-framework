"""Tie amendment chronology to original documents and exact, unscaled XBRL contexts."""
from pathlib import Path
from collections import Counter,defaultdict
from decimal import Decimal
from xml.parsers.expat import ExpatError
import re
from center import M,V,guard,check,read,sha,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from filing_statement_siblings import SCOPE,REPORT as SOURCE,POLICY as BASE
from filing_statement_positions import TRACE
from filing_statement_attachments import OUT as PRIOR,REPORT as ATT
from filing_directory_match import compare
from filing_directory_check import inspect
from symbol_documents import parse
from filing_revision_replay import parse as parser
SCRIPT=Path(__file__)
OUT=WORK/'修订原件逐项核对'/sha(SCRIPT)[:16]
REPORT=OUT/'目录与结构化金额.json'
POLICY=dict(BASE,目标='逐个检查原报及修订的公开附件目录，保留修订说明片段及原始位置。对原报争议金额取同语境各版的直接披露。无直接值不推导。',
 判断规则='限相同 SEC 主体、标准财务命名空间、同起止日、币种、无分部维度。保留重复位置、异值与空值。原件解析错误不修改，不把同名不同期间数字当更正。',
 输出='每个申报号一个回执，原值、时点、原文、候选金额分别登记。目录分歧、时钟风险、派生季值和无独立实例均不放行。')
def locate(raw,targets):
    if not targets:return dict(status='NO_DIRECT_TARGET',facts=[])
    try:
        seq,digest,cx,units,obs,header,n=parser(raw,{f['tag'] for f in targets})
    except (ExpatError,ValueError) as ex:
        return dict(status='NO_UNIQUE_INSTANCE' if str(ex)=='独立实例' else 'PARSE_REVIEW',error=str(ex),facts=[])
    facts=[]
    for f in targets:
        hits=[]
        for pos,ns,tag,a,s in obs:
            if tag!=f['tag'] or not re.fullmatch(r'https?://(?:fasb\.org/us-gaap/[^/]+|xbrl\.us/us-gaap/[^/]+|xbrl\.ifrs\.org/taxonomy/[^/]+/ifrs-full)',ns):continue
            c=cx[a['contextRef']]
            if c.get('dim') or c.get('identifier')!=f['cik'] or c.get('scheme') not in ('http://www.sec.gov/CIK','https://www.sec.gov/CIK'):continue
            if c.get('startDate')!=f['begin'] or c.get('endDate')!=f['key'][3] or units.get(a.get('unitRef'))!=[f['currency']]:continue
            hits.append(dict(pos=pos,ns=ns,attrs=a,value=s))
        amounts={Decimal(i['value']) for i in hits if i['value'] is not None}
        if not hits:status='NO_FACT'
        elif len(amounts)!=1 or any(i['value'] is None for i in hits):status='AMBIGUOUS'
        else:
            x=next(iter(amounts))
            status='AS_VENDOR' if x==Decimal(f['ar']) else 'AS_ANCHOR_XML' if x==Decimal(f['xml']) else 'OTHER'
        facts.append(dict(ordinal=f['ordinal'],status=status,hits=hits))
    return dict(status='READ',sequence=seq,digest=digest,facts=facts)
def run():
    guard(OUT,2<<30)
    check(sha(SCOPE)=='1196622796a1e0eeb0910f9fe916ec5b691baabc1ad5aef407139e9119042c67' and
          sha(SOURCE)=='72f1e79429766eac2918bb85f47e4c55c5603176d0eb463cbfd56bbb4be024f0' and
          sha(TRACE)=='34e443ce0dfb7c0da849501397497d64577f7617affe5fb6e87ec66bd72426a7','输入')
    cfg=read(SCOPE);files=read(SOURCE)['files'];prior=read(ATT)
    check(cfg['plan']==sha(PLAN) and cfg['version']==RULE and cfg['snapshot']==V and files.keys()==cfg['tasks'].keys(),'范围')
    binding=dict(program=sha(SCRIPT),source=sha(SOURCE),scope=sha(SCOPE),trace=sha(TRACE),prior=sha(ATT))
    OUT.mkdir(exist_ok=True,parents=True)
    targets=defaultdict(list);anchors=cfg['groups']
    for f in read(TRACE)['fields']:
        if f['acc'] in anchors:
            for _,_,k,_ in anchors[f['acc']]:
                t=cfg['tasks'][k]
                check(f['cik']==t['cik'] and f['key'][3]==t['reportDate'],'目标')
                targets[k].append(f)
    results={};counts=Counter();xml=Counter();classes=Counter();clock=[];pending={};matches=[]
    for k,t in cfg['tasks'].items():
        a=files[k];p=Path(a['page']);ref=a['ref'];r=Path(ref['path']);dest=OUT/(k+'.json')
        check(sha(p)==a['digest'] and sha(Path(str(p)+'.json'))==a['receipt'] and sha(r)==ref['digest'] and sha(Path(str(r)+'.json'))==ref['source'],'原件')
        if not dest.exists():
            h,texts=parse(t,ref);b=texts[h['primary'][0]]
            check(all(h['checks'][field] for field in ('bytes','cik','accession','form','filed','primary')),'身份 '+k)
            v=compare(k,p,h)
            start=re.search(r'\bexplanatory note\b|\bthis amendment\b',b,re.I)
            offset=start.start() if start else 0
            save_new(dest,dict(binding=binding,header=h['checks'],review=v,primary=h['primary'],offset=offset,excerpt=b[offset:offset+1900],
                task=t,targets=[i['ordinal'] for i in targets[k]],xml=locate(r.read_bytes(),targets[k]),eligible=False))
        doc=read(dest);v=doc['review'];x=doc['xml']
        check(doc['binding']==binding and doc['task']==t and v['raw']==ref['digest'] and v['page']==a['digest'],'回执')
        if k in anchors:
            old=PRIOR/(k+'.json')
            check(sha(old)==prior['files'][k] and v==read(old)['review'],'前件')
        else:counts[v['state']]+=1
        state=v['state'] if v['state'] in ('MANIFEST_REVIEW','LISTING_CONFLICT') else inspect(k,p,v)
        if state in ('COUNT_REVIEW','MANIFEST_REVIEW','LISTING_CONFLICT'):pending[k]=state
        if not v['header_agrees'] or not v['json_clock_agrees']:clock.append(k)
        results[k]=sha(dest);xml[x['status']]+=1
        for q in x['facts']:
            classes[q['status']]+=1
            if q['status']=='AS_VENDOR':matches.append([q['ordinal'],k])
    check(len(results)==66 and sum(counts.values())==37,'覆盖')
    result=dict(binding=binding,policy=POLICY,files=results,added=dict(counts),clocks=clock,pending=pending,instances=dict(xml),
              facts=dict(classes),matches=matches,eligible=False,applied=0)
    print(save_new(REPORT,result),counts,pending,xml,classes,len(clock),flush=True)
    check(read(REPORT)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
