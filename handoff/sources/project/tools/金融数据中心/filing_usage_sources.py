"""Acquire the missing original filing or later disclosure only under the shared SEC lock."""
import argparse,hashlib,time
from collections import Counter
from datetime import datetime,timezone
from pathlib import Path
from center import M,V,read,check,guard,sha,external_output_lock,now
from evidence import save_new
from governance import PLAN,WORK,RULE
from filing_usage_proof import SCOPE,PROOF,POLICY as BASE
from filing_cross_period import reference,path,retrieve,retryable
SCRIPT=Path(__file__)
OUT=WORK/'历史使用日取证'/sha(SCRIPT)[:16]
BIND=OUT/'取证范围.json'
POLICY=dict(BASE,目标='取得实际引用和跨期披露原件，优先核对首次发现差异的原报及后报。',判断规则='只补本地缺项，不重复下载。已认证原件按原位置复用。',失败恢复='并发排他，网关和传输中断按每件累计三次退避。限流、拒绝、长度异常和遗留文件需先诊断。')
def scope(cfg):
    uses=cfg['uses'];events=cfg['events'];tasks=cfg['tasks']
    def tier(u):
        if u['state']!='CHANGE':return 4
        return {'ALL_SAME':0,'UNRESOLVED':1,'EARLIER_CHANGE':2}[u['earlier_group']]
    ranks={k:3+n for k,n in cfg['priority'].items()}
    for u in uses:
        for i in [u['origin'],*u['latest']]:
            k=events[i]['acc'];ranks[k]=min(ranks[k],tier(u))
    ordered=sorted(tasks,key=lambda k:(ranks[k],tasks[k]['size'],k))
    return dict(source=sha(SCOPE),proof=sha(PROOF),program=sha(SCRIPT),version=RULE,snapshot=V,plan=sha(PLAN),
        policy=POLICY,order=ordered,ranks=ranks,eligible=False)
def run(n):
    guard(OUT,12<<30);OUT.mkdir(exist_ok=True,parents=True)
    cfg=read(SCOPE)
    check(sha(PROOF)=='f488734c4b67cfd817476a75d3a42203153de787560d7b8c8f1420c0217bd164' and read(PROOF)['source']==sha(SCOPE)
        and cfg['plan']==sha(PLAN) and cfg['version']==RULE and cfg['snapshot']==V,'范围')
    freeze=scope(cfg);key=save_new(BIND,freeze);files={};missing=[];tasks=cfg['tasks']
    for k in freeze['order']:
        t=tasks[k];f=path(t)
        if f.is_file():files[k]=reference(t)
        else:
            check(not f.with_suffix('.part').exists() and not f.with_suffix('.txt.json').exists(),'残留 '+k)
            missing.append(k)
    print(key,len(files),len(missing),Counter(freeze['ranks'][k] for k in missing),flush=True)
    if n:check(not list(OUT.glob('停止-*')),'先查停止记录')
    count=0
    for cycle in range(3):
        for k in missing:
            if k in files or count>=n:continue
            prior=sorted(OUT.glob('网关-'+k+'-*.json'))
            if len(prior)!=cycle:continue
            if prior:
                last=read(prior[-1]);check(last['temporary'] and not last['retry'] and last['binding']==key,'重试记录')
                wait=cycle*30-(datetime.now(timezone.utc)-datetime.fromisoformat(last['at'])).total_seconds()
                if wait>0:time.sleep(wait)
            t=tasks[k];guard(path(t),5<<30);count+=1
            try:
                retrieve(t,key)
                files[k]=reference(t)
                if count%10==0:print(count,k,len(files),flush=True)
            except Exception as e:
                retry=getattr(e,'headers',{}).get('Retry-After')
                temporary=bool(retryable(e) and not retry)
                p=OUT/(('网关-' if temporary else '停止-')+k+f'-{cycle+1}.json')
                save_new(p,dict(at=now(),binding=key,kind=type(e).__name__,code=getattr(e,'code',None),retry=retry,temporary=temporary))
                print(p.name,type(e).__name__,getattr(e,'code',None),flush=True)
                if not temporary:raise
    suffix=hashlib.sha256('\n'.join(sorted(files)).encode()).hexdigest()[:16]
    p=OUT/f'使用日原件-{len(files)}-{suffix}.json'
    print(p.name,save_new(p,dict(binding=key,files=files,missing=sorted(tasks.keys()-files.keys()),eligible=False)),count,flush=True)
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--fetch-limit',type=int,default=0)
    n=p.parse_args().fetch_limit;check(0<=n<=1533,'次数')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
