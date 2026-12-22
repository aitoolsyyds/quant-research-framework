"""Recover interrupted original reads after documented transient upstream gateway failures."""
import argparse,time
from urllib.error import HTTPError
from filing_flow_resume import (M,V,WORK,PLAN,RULE,Path,read,sha,guard,check,external_output_lock,now,save_new,
    OUT as BEFORE,BOUND,PROOF,ALL,SCOPE,freeze,accepted,structure,path,retrieve,SCRIPT as PRIOR,POLICY as BASE)
SCRIPT=Path(__file__)
OUT=WORK/'金额原件网关恢复'/sha(SCRIPT)[:16]
REF=OUT/'故障范围.json'
REPORT=OUT/'回读.json'
POLICY=dict(BASE,失败恢复='仅对无响应正文且无服务端等待指令的 502、503、504 限次退避。拒绝和限流立即停。重试后仍有网关错误则保留缺件，其他申报独立继续。')
def run(limit):
    guard(OUT,6<<30);cfg=read(SCOPE)
    check(sha(BOUND)=='4ebfc9fd16b5ab3ec24cd122d3eb6e558e1d9706a5be29f0360048379cdce4ae' and
          sha(PRIOR)==read(BOUND)['program'] and read(BOUND)['scope']==sha(SCOPE) and freeze()==cfg,'范围')
    defects={str(p):sha(p) for p in BEFORE.glob('失败-*.json')}
    check(list(defects.values())==['b50bc608e87895d4b96c990fdd98aba32fc189c3e218558eb1ccadf0e3f7d8eb'],'网关回执')
    err=read(Path(next(iter(defects))))
    check(err['code']==502 and err['retry'] is None and err['key']=='0001493152-18-003377','失败响应')
    OUT.mkdir(exist_ok=True,parents=True)
    key=save_new(REF,dict(version=RULE,snapshot=V,plan=sha(PLAN),policy=POLICY,prior=sha(BOUND),gateway=defects,program=sha(SCRIPT)))
    files={};forms={};missing=[];n=0
    if limit:check(not list(OUT.glob('*-停止.json')),'当前有未复核的停止事件')
    for k in cfg['order']:
        r=cfg['tasks'][k];f=path(r)
        if not f.exists():
            start=len(list(OUT.glob(k+'-网关-*.json')))
            for trial in range(start,3):
                if n>=limit:break
                if trial:time.sleep(10*trial)
                n+=1
                try:
                    retrieve(r,key);break
                except Exception as e:
                    doc=dict(at=now(),key=k,binding=key,reason=type(e).__name__,code=getattr(e,'code',None),
                        retry=getattr(e,'headers',{}).get('Retry-After'),message=str(e)[:120])
                    if isinstance(e,HTTPError) and e.code in (502,503,504) and doc['retry'] is None and not f.with_suffix('.part').exists():
                        save_new(OUT/(k+'-网关-'+str(trial)+'.json'),doc);continue
                    save_new(OUT/(k+'-停止.json'),doc);raise
        if not f.exists():missing.append(k);continue
        files[k]=accepted(r);forms[k]=structure(f.read_bytes(),k)
        check(files[k]['same_length'] and forms[k],'原件回读')
        if n and len(files)%5==0:print(len(files),n,flush=True)
    if not missing:
        check(len(files)==218,'分母')
        digest=save_new(ALL,dict(binding=sha(SCOPE),files=files,eligible=False))
        proof=save_new(PROOF,dict(source=digest,binding=sha(BOUND),forms=forms,eligible=False))
        final=dict(source=proof,key=key,retries={str(p):sha(p) for p in sorted(OUT.glob('*-网关-*.json'))},eligible=False)
        print(save_new(REPORT,final));check(read(REPORT)==final and read(ALL)['files']==files,'复核')
    print(len(files),len(missing),missing[:5])
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--fetch-limit',type=int,default=0)
    n=p.parse_args().fetch_limit;check(0<=n<=120,'次数')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
