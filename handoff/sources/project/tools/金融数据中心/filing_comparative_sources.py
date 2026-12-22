import argparse,time,ssl
from datetime import datetime,timezone
from http.client import IncompleteRead
from urllib.error import URLError
from pathlib import Path
from center import M,V,guard,read,sha,check,external_output_lock,now
from governance import WORK,PLAN,RULE
from normalize import connect
from evidence import save_new
from filing_amendment_attachments import PROOF as ATT, SCOPE as FS, SOURCE as PRIOR, POLICY as BASE
from filing_amendment_matrix import PAIRS
from filing_statement_siblings import locate,path,enumerate_groups,PACKAGE,retrieve,accepted,structure
from filing_amendment_resume import retryable
from filing_amendment_comparatives import PROOF as BASIS
from filing_amendment_nine import REPORT as ORIGINAL
SCRIPT=Path(__file__)
OUT=WORK/'后报比较栏原件'/sha(SCRIPT)[:16]
SCOPE=OUT/'范围.json'
REPORT=OUT/'清单.json'
POLICY=dict(BASE,目标='补齐原始、修订和后续比较栏的全部原件。按申报号和接收时间逐件复查。',范围='12 对季度差异共同引用的 43 份申报，29 件已查、另外 14 件补核。',输入='后报对照、原始季度申报与 SEC 索引。',完成条件='全部 43 份实际读回，单件失败和拒绝独立列示。')
def freeze():
    d=read(BASIS);base=read(ORIGINAL)
    check(sha(BASIS)=='b3e19d0794f197427a7b09fe54ed0abbb3857126957934193eab0e325e960e65'
        and d['plan']==sha(PLAN) and d['index']==sha(PACKAGE) and d['snapshot']==V and d['version']==RULE,'上游')
    tasks=d['tasks']
    check(len(tasks)==43 and set(tasks)-base['files'].keys()==set(d['unverified']) and len(d['unverified'])==14,'分母')
    check({x['acc'] for v in d['rows'].values() for x in v['series']}==set(tasks),'时间序列')
    return dict(program=sha(SCRIPT),policy=POLICY,plan=sha(PLAN),snapshot=V,version=RULE,source=sha(BASIS),
                prior=sha(ORIGINAL),tasks=tasks,order=sorted(tasks),eligible=False)
def run(n):
    guard(OUT,4<<30);OUT.mkdir(exist_ok=True,parents=True)
    cfg=freeze();key=save_new(SCOPE,cfg);bind=key;count=0;files={}
    if n:check(not list(OUT.glob('停止-*')),'先核实故障')
    for k in cfg['order']:
        t=cfg['tasks'][k];f=path(t)
        failures=sorted(OUT.glob('网关-'+k+'-*.json'))
        while not f.exists() and count<n and len(failures)<3:
            if failures:
                last=read(failures[-1])
                check((last['code'] in (502,503,504) or last.get('temporary')) and not last.get('retry'),'重试条件')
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
        if f.exists():
            ref=accepted(t)
            check(ref['same_length'] and structure(f.read_bytes(),k),'完整性')
            files[k]=ref
    check(all(files.get(k)==ref for k,ref in read(ORIGINAL)['files'].items()),'已有文件变化')
    if len(files)==43:print(save_new(REPORT,dict(scope=key,files=files,eligible=False)))
    print(key,len(files),count)
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--fetch-limit',type=int,default=0);n=p.parse_args().fetch_limit
    check(0<=n<=24,'上限')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
