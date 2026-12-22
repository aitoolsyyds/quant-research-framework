"""Check the recovered union through the original key lookup. Never infer qualification from an empty conflict list."""
from collections import Counter,defaultdict
from pathlib import Path
from center import check,guard,sha,read,V
from governance import RULE,PLAN
from offline_rebuild import assert_offline
from offline_delta_cross import PROOF as SOURCE,OUT as BASE,DELTAS,RESULT,POLICY as PREVIOUS
from evidence import save_new
from field_lookup import Review
SCRIPT=Path(__file__)
OUT=BASE/('原库反查-'+sha(SCRIPT)[:16])
PROOF=OUT/'差异定位.json'
POLICY=dict(PREVIOUS,独立验收='对并集每个原键调用原库核验接口，查字段级冲突原因、源分区、原值和候选的前像。核对原始登记分母，逐项列出两侧差异。')
def run():
    assert_offline();guard(OUT,4<<30);origin=Review()
    check(sha(SOURCE)=='c7289de59dc7295ade2265720c422e74c26ad8b045089032cebd45bcd8a6cbea'
          and sha(DELTAS)==read(SOURCE)['receipts'][str(DELTAS)] and sha(RESULT)==read(DELTAS)['source'],'来源')
    a=read(SOURCE);items=read(RESULT)['fields']
    props={(x['table'],*x['key'],x['field']):x for x in items}
    groups=defaultdict(dict)
    for x in a['matches']:
        *pk,f=x['key'];groups[tuple(pk)][f]=x
    check(sum(map(len,groups.values()))==len(a['matches']),'重复')
    OUT.mkdir(exist_ok=True,parents=True);details=[];fills=Counter();counts=Counter();warnings=Counter()
    for key,fields in sorted(groups.items()):
        t=key[0];pk=dict(zip(origin.inv[t]['pk'],key[1:],strict=True))
        rec=origin.resolve(t,pk,list(fields))
        check(rec['status']=='AUDIT_ONLY' and not rec['eligible'] and rec['receipt']==origin.digest,'原始键')
        for field,x in fields.items():
            value=rec['fields'][field];proposal=props.get((*key,field))
            flags=sorted(c for c in value['reasons'] if rec['reasons'][c]['label']=='E')
            check(flags==x['conflicts'] and bool(flags)==('E' in value['labels']) and not value['eligible'],'冲突标签')
            if proposal:check(proposal['old']==value['raw'] and x['proposal']==proposal['source'],'候选原值')
            state='BOTH' if flags and proposal else 'PROPOSAL_ONLY' if proposal else 'CONFLICT_ONLY'
            check((flags or proposal) and x['state']==state,'分类')
            ticker=pk['ticker'];counts[state]+=1
            if state=='CONFLICT_ONLY':warnings[ticker+'/'+','.join(flags)]+=1
            if state=='PROPOSAL_ONLY':fills[ticker+'/'+proposal['basis']]+=1
            details.append(dict(key=x['key'],state=state,labels=value['labels'],reasons=value['reasons'],partition=rec['partition'],
                ordinal=rec['ordinal'],origin=rec['source']['sha256'],basis=proposal['basis'] if proposal else None,eligible=False))
        if len(details)%20==0:print(len(details),flush=True)
    check(counts==a['counts'] and counts['BOTH']+counts['CONFLICT_ONLY']==origin.receipt['field_labels']['EP']
        and counts['BOTH']+counts['PROPOSAL_ONLY']==len(items)==len(props) and Review().digest==origin.digest,'分母')
    assert_offline()
    result=dict(program=sha(SCRIPT),policy=POLICY,plan=sha(PLAN),version=RULE,snapshot=V,network='DENIED',
      input=sha(SOURCE),receipt=origin.digest,counts=dict(counts),rows=len(groups),extra_proposals=dict(fills),
      uncovered=dict(warnings),details=details,applied=0,eligible=False)
    print(save_new(PROOF,result),len(groups),dict(warnings),dict(fills),flush=True)
    check(read(PROOF)==result,'读回')
if __name__=='__main__':run()
