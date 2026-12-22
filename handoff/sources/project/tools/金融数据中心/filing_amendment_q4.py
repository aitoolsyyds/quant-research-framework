"""Check annual less nine months without mixing dates, publication vintages or later restatements."""
import argparse
from pathlib import Path
from center import M,V,check,read,sha,guard,external_output_lock,now
from governance import WORK,RULE,PLAN
from evidence import save_new
from filing_amendment_bridge import PROOF as BRIDGE,get,USAGE,LEDGER,POLICY as BASE
from filing_statement_siblings import locate,path,retrieve,accepted,structure,PACKAGE
SCRIPT=Path(__file__)
OUT=WORK/'第四季跨版本核对'/sha(SCRIPT)[:16]
SCOPE=OUT/'原始范围.json'
REPORT=OUT/'期间前件.json'
POLICY=dict(BASE,目标='回读 AMAG 2019 第三季当期、2020 第三季比较栏和年报及修订。复算各版直接披露与累计倒算，按时间判断可见性。',
 判断规则='复算只说明算术吻合。跨申报期、跨版本及晚于观察点的引用不得作为更正依据或推定供应商真实算法。')
def run(limit):
    guard(OUT,4<<30);OUT.mkdir(exist_ok=True,parents=True)
    check(sha(BRIDGE)=='7f3f09cdf0af02eda5f0cf1307b992c4cd156019b2151bc7ca45bad1ec302341' and
        read(BRIDGE)['plan']==sha(PLAN) and read(BRIDGE)['snapshot']==V and read(BRIDGE)['version']==RULE,'来源')
    ids=['0000792977-19-000137','0000792977-20-000027','0000792977-20-000090','0000792977-20-000094']
    tasks,missing=locate([dict(possible_id=k,cik='0000792977') for k in ids])
    check(not missing and [tasks[k]['form'] for k in ids]==['10-Q','10-K','10-K/A','10-Q'],'表单')
    key=save_new(SCOPE,dict(program=sha(SCRIPT),policy=POLICY,bridge=sha(BRIDGE),ledger=sha(LEDGER),plan=sha(PLAN),
         archive=sha(PACKAGE),tasks=tasks,order=ids,eligible=False))
    if limit:check(not list(OUT.glob('停止-*.json')),'先核中断')
    refs={}
    for k in ids:
        t=tasks[k];p=path(t)
        if not p.exists() and limit:
            check(not p.with_suffix('.txt.json').exists() and not p.with_suffix('.part').exists(),'断点')
            try:retrieve(t,key);limit-=1
            except Exception as ex:
                save_new(OUT/('停止-'+k+'.json'),dict(scope=key,at=now(),error=type(ex).__name__,code=getattr(ex,'code',None)))
                raise
        if p.exists():
            ref=accepted(t)
            check(ref['same_length'] and structure(p.read_bytes(),k),'原件')
            refs[k]=ref
    if len(refs)==4:
        result=dict(scope=key,files=refs,eligible=False)
        print(save_new(REPORT,result));check(read(REPORT)==result,'回读')
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--fetch-limit',type=int,default=0);n=p.parse_args().fetch_limit
    check(0<=n<=2,'请求')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
