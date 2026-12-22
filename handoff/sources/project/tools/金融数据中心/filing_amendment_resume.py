"""Recover immutable SEC batches after documented transient gateway failures only."""
import argparse,time,ssl
from http.client import IncompleteRead,RemoteDisconnected
from datetime import datetime,timezone
from pathlib import Path
from urllib.error import HTTPError,URLError
from center import M,V,check,guard,read,sha,now,external_output_lock
from governance import PLAN,WORK,RULE
from evidence import save_new
from filing_amendment_forms import SCOPE,OUT as PRIOR,freeze,path,retrieve,accepted,structure,run as offline
SCRIPT=Path(__file__)
OUT=WORK/'修订表单原件断点恢复'/sha(SCRIPT)[:16]
FAIL=PRIOR/'停止-0001166380-15-000101.json'
BINDING=OUT/'恢复依据.json'
ORIGINAL=OUT.parent/'ddf3dc39eaaf7f37'
TLS=ORIGINAL/'停止-0001275187-15-000011-1.json'
LAST=OUT.parent/'0b7d78fbfe532c8e'
CUT=LAST/'停止-0001213900-17-006008-1.json'
def retryable(error):
    reason=error.reason if isinstance(error,URLError) else error
    eof=isinstance(reason,ssl.SSLEOFError) and reason.reason=='UNEXPECTED_EOF_WHILE_READING'
    transient=isinstance(reason,(IncompleteRead,RemoteDisconnected,ConnectionResetError,TimeoutError))
    if isinstance(error,HTTPError):return error.code in (502,503,504) and not error.headers.get('Retry-After')
    return transient or eof
def run(n):
    guard(OUT,8<<30);OUT.mkdir(exist_ok=True,parents=True)
    cfg=read(SCOPE);key=sha(SCOPE)
    check(key=='b90ce7066ba0dca0b32a7f16cc6e720b368bd45a77a91c0dd4b3b29affde9f69' and cfg==freeze()
      and sha(FAIL)=='ffb140ab591051488d04f42ac96ac09f0eb146beb71ef6010e1400f28fb1e6ac'
      and list(PRIOR.glob('停止-*'))==[FAIL] and read(FAIL)['scope']==key and read(FAIL)['code']==502,'原停止件')
    check(sha(TLS)=='2c8d0acb6dd6d6ec0333e6f93af67e20e2e1c40f3e5d768cae76229261c1a754'
      and read(TLS)['binding']==sha(ORIGINAL/'恢复依据.json') and read(TLS)['kind']=='URLError'
      and read(TLS)['scope']==key and read(TLS)['retry'] is None,'TLS 意外中断')
    check(sha(CUT)=='88e27c58944845d57fe0d07a06cb36c5235f2e956ef421c600f075201ae91e73' and
          read(CUT)['binding']==sha(LAST/'恢复依据.json') and read(CUT)['scope']==key and read(CUT)['kind']=='IncompleteRead','响应截断')
    policy=dict(scope=key,cut=sha(CUT),tls=sha(TLS),program=sha(SCRIPT),original=sha(FAIL),plan=sha(PLAN),version=RULE,snapshot=V,
        recovery='仅原地址同一申报允许网关 502、503、504 、响应截断、超时、连接中断或 TLS 意外 EOF，并且无指定等待时至多两次延迟重试。保留已完成及失败件。连续失败停该件，其他异常停整轮。',eligible=False)
    bind=save_new(BINDING,policy);count=0
    if n:check(not list(OUT.glob('停止-*')),'新错误先核实')
    for k in cfg['order']:
        t=cfg['tasks'][k];f=path(t)
        if f.exists():
            check(accepted(t)['same_length'] and structure(f.read_bytes(),k),'已完成件')
            continue
        failures=([FAIL] if k=='0001166380-15-000101' else [])+sorted(OUT.glob('网关-'+k+'-*.json'))
        if k=='0001275187-15-000011':failures.insert(0,TLS)
        if k=='0001213900-17-006008':failures.insert(0,CUT)
        while count<n and len(failures)<3:
            if failures:
                last=read(failures[-1])
                check((last['code'] in (502,503,504) or failures[-1] in (TLS,CUT) or last.get('temporary')) and not last.get('retry'),'重试条件')
                wait=(30*len(failures))-(datetime.now(timezone.utc)-datetime.fromisoformat(last['at'])).total_seconds()
                if wait>0:time.sleep(wait)
            guard(f,5<<30);check(not any(a.exists() for a in (f,f.with_suffix('.part'),f.with_suffix('.txt.json'))),'未获完整文件')
            count+=1
            try:
                retrieve(t,bind)
                check(accepted(t)['same_length'] and structure(f.read_bytes(),k),'新件')
                if count%5==0:print(count,k,flush=True)
                break
            except Exception as e:
                retry=getattr(e,'headers',{}).get('Retry-After');code=getattr(e,'code',None)
                reason=e.reason if isinstance(e,URLError) else e
                eof=isinstance(reason,ssl.SSLEOFError) and reason.reason=='UNEXPECTED_EOF_WHILE_READING'
                safe=retryable(e) and not retry
                dst=OUT/(('网关-' if safe else '停止-')+k+f'-{len(failures)+1}.json')
                save_new(dst,dict(at=now(),binding=bind,scope=key,kind=type(e).__name__,code=code,eof=eof,retry=retry,temporary=bool(safe),received=len(e.partial) if isinstance(e,IncompleteRead) else None))
                if not safe:raise
                failures.append(dst)
        if count>=n:break
    offline(0)
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--fetch-limit',type=int,default=0);n=p.parse_args().fetch_limit
    check(0<=n<=317,'上限')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
