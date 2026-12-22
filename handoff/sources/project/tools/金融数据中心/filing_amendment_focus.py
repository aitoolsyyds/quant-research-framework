"""Acquire and verify the exact prior filings behind the changed facts in the use ledger."""
import argparse
from pathlib import Path
from center import M,V,check,read,sha,guard,external_output_lock,now
from governance import RULE,PLAN,WORK
from evidence import save_new
from filing_amendment_ledger import REPORT as LEDGER,USAGE,POLICY as BASE
from filing_statement_siblings import path,accepted,retrieve,structure
SCRIPT=Path(__file__)
OUT=WORK/'旧引用修订前后原件'/sha(SCRIPT)[:16]
SCOPE=OUT/'范围.json'
REPORT=OUT/'原件.json'
POLICY=dict(BASE,目标='按引用回执从所有金额确有变化的直接对照组补齐锚点原件，复用已取得修订报送。',判断规则='每件核对来源、完整封装、历史申报号、申报索引长度和实际摘要。仅供复核，不直接修正。')
def run(limit):
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    ledger=read(LEDGER);usage=read(USAGE)
    check(sha(LEDGER)=='0b21c6773619e09dda40025981d3cc2b0db47c36a245c91236a071a88f4b316e'
      and ledger['scope']==sha(USAGE) and ledger['plan']==sha(PLAN) and ledger['snapshot']==V and ledger['version']==RULE,'来源')
    targets=ledger['targets']
    keys={i for a,k,n in targets for i in (a,k)}
    tasks={k:usage['tasks'][k] for k in sorted(keys)}
    check(len(keys)==28,'分母')
    key=save_new(SCOPE,dict(policy=POLICY,program=sha(SCRIPT),ledger=sha(LEDGER),tasks=tasks,targets=targets,eligible=False))
    files={};n=0
    if limit:check(not list(OUT.glob('停止-*.json')),'先核停止原因')
    for k,t in tasks.items():
        f=path(t)
        if not f.exists() and n<limit:
            check(not f.with_suffix('.txt.json').exists() and not f.with_suffix('.part').exists(),'断点')
            try:retrieve(t,key);n+=1;print(n,k,flush=True)
            except Exception as e:
                save_new(OUT/('停止-'+k+'.json'),dict(at=now(),scope=key,kind=type(e).__name__,code=getattr(e,'code',None),
                    retry=getattr(e,'headers',{}).get('Retry-After')))
                raise
        if not f.exists():continue
        r=accepted(t);check(r['same_length'] and structure(f.read_bytes(),k),'报送完整性')
        files[k]=r
    if len(files)==len(keys):
        result=dict(scope=key,files=files,eligible=False)
        print(save_new(REPORT,result));check(read(REPORT)==result,'回读')
    print(len(files),n)
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--fetch-limit',type=int,default=0);n=p.parse_args().fetch_limit
    check(0<=n<=28,'限额')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
