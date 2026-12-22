"""Exception expansion. All notice-linked cases with no reported deal terms. Reuse each filing once."""
from pathlib import Path
import time,sys
from collections import defaultdict
from center import M,V,guard,external_output_lock,check,sha,read,now
from governance import WORK,PLAN,RULE
from evidence import save_new
from settlement_sample import RECEIPT,SCOPE,PROOF,REPORT,VERSION,RAW,fetch,POLICY as BASE
SCRIPT=Path(__file__)
OUT=WORK/'V2.2终止事件核查'/sha(SCRIPT)[:16]
INDEX=OUT/'无对价例外范围.json'
RESULT=OUT/'无对价例外原件.json'
POLICY=dict(BASE,目标='样本揭示缺权益后扩至所有未列交易条款且有同档申报候选的事件。',
 范围='原16个同档缺失事件的全部候选8-K主件。多类别和多份退市通知均保留，同一申报只取一份。',
 业务边界='样本外定向排查，不改变原样本分母。不因相邻证券、相关公司或关系代码相同补值。')
def scope():
    check(sha(RECEIPT)=='0a808f3d58f2fca837db1ee852f9317b1f59088b8226b3cd817c359e6d815f51'
        and sha(SCOPE)==read(RECEIPT)['binding'] and sha(PROOF)==read(SCOPE)['source']
        and sha(REPORT)==read(PROOF)['source'],'样本')
    groups={};cases=defaultdict(list)
    for row in read(REPORT)['events']:
        if row['kind']!='NO_DEAL_TERMS':continue
        for acc,n in read(PROOF)['links'].get(row['id'],[]):
            f,=[r for r in row['filings'] if r['accessionNumber']==acc]
            rel='/'.join([str(int(row['cik'])),acc.replace('-',''),f['primaryDocument']])
            check(groups.setdefault(acc,rel)==rel,'申报号重复路径')
            cases[acc].append([row['id'],row['ticker'],row['day'],n])
    check(len(set(r[0] for g in cases.values() for r in g))==16 and len(groups)==11 and sum(map(len,cases.values()))==21,'例外范围')
    return dict(program=sha(SCRIPT),snapshot=V,version=RULE,manual=VERSION,policy=POLICY,plan=sha(PLAN),sample=sha(RECEIPT),
        source=sha(PROOF),paths=groups,cases=dict(cases),eligible=False)
def run(download):
    guard(OUT,4<<30)
    cfg=scope();OUT.mkdir(exist_ok=True,parents=True)
    binding=save_new(INDEX,cfg)
    refs={}
    for acc,rel in sorted(cfg['paths'].items()):
        p=RAW/rel;meta=p.with_suffix('.htm.json')
        if not p.is_file():
            check(download and not meta.exists() and not p.with_suffix('.part').exists()
                and not list(OUT.glob(acc+'-failure-*')),'无原件或失败待查')
            guard(p,3<<30)
            time.sleep(.6)
            try:fetch(rel)
            except Exception as e:
                save_new(OUT/(acc+'-failure-'+str(time.time_ns())+'.json'),dict(at=now(),binding=binding,
                    error=type(e).__name__,status=getattr(e,'code',None),delay=getattr(e,'headers',{}).get('Retry-After')))
                raise
        data=read(meta)
        check(data['url']=='https://www.sec.gov/Archives/edgar/data/'+rel and data['bytes']==p.stat().st_size
             and data['sha256']==sha(p) and b'</html>' in p.read_bytes().lower(),'原件')
        refs[acc]=dict(path=str(p),hash=sha(p),receipt=sha(meta),url=data['url'])
        print(acc,p.stat().st_size,flush=True)
    print(save_new(RESULT,dict(binding=binding,files=refs,eligible=False)))
if __name__=='__main__':
    check(sys.argv[1:] in ([],['--fetch']),'mode')
    with external_output_lock(M/'SEC新增历史包.lock'):run(bool(sys.argv[1:]))
