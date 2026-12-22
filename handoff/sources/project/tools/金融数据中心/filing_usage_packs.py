"""Resolve directory-only archives, conditional on a verified SEC machine listing."""
import argparse,hashlib,time,os
from pathlib import Path
from urllib.request import Request,urlopen
from filing_usage_manifests import (M,V,PLAN,WORK,RULE,RAW,guard,external_output_lock,check,read,save_new,sha,now,retryable,
    TASK,RECEIPT,validate,plan,POLICY as BASE)
SCRIPT=Path(__file__)
OUT=WORK/'引用仅目录列名包'/sha(SCRIPT)[:16]
BATCH=OUT/'范围.json'
PACK=OUT/'交叉核对包.json'
def run(n):
    guard(OUT,3<<30);OUT.mkdir(exist_ok=True,parents=True)
    check(sha(RECEIPT)=='7d48e28451dc6391bb094dbe0d1232cb9b17569bdf1325636a8151621aa786cb' and
        sha(TASK)==read(RECEIPT)['task'] and read(TASK)==plan(),'批次')
    targets={}
    for k,t in read(TASK)['rows'].items():
        if t['archive']:continue
        d=Path(t['directory']);p=d.with_name(k+'.zip')
        check(sha(d)==read(RECEIPT)['files'][k+'-directory']['digest'] and
            [x['type'] for x in read(d)['directory']['item'] if x['name']==p.name]==['compressed.gif'],'目录依据')
        targets[k]=str(p)
    check(len(targets)==39,'范围')
    key=save_new(BATCH,dict(targets=targets,source=sha(RECEIPT),program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,
        policy=dict(BASE,限定='仅对 HTML 没有列出包且官方 index.json 唯一列明的 39 件追加核验。目录未提供长度，保持未知。'),eligible=False))
    files={};count=0
    if n:check(not list(OUT.glob('停止-*')),'核实停止')
    for cycle in range(3):
        for k,name in targets.items():
            if k in files:continue
            p=Path(name);tmp=Path(name+'.part');m=Path(name+'.json')
            url='https://www.sec.gov/Archives/edgar/data/'+str(p.relative_to(RAW))
            if not p.exists() and tmp.exists() and m.exists():
                check(read(m)['url']==url and read(m)['sha256']==sha(tmp),'恢复');validate(tmp.read_bytes(),k,'archive');tmp.rename(p)
            if not p.exists():
                fail=sorted(OUT.glob('网关-'+k+'-*.json'))
                if count>=n or len(fail)!=cycle:continue
                if fail:
                    check(read(fail[-1])['binding']==key,'恢复依据')
                    time.sleep(max(0,30*cycle-(time.time()-fail[-1].stat().st_mtime)))
                guard(p,3<<30);check(not tmp.exists() and not m.exists(),'未完成件')
                time.sleep(1.2);count+=1
                try:
                    with urlopen(Request(url,headers={'User-Agent':'Quant research contact contact.invalid'}),timeout=65) as r:
                        data=r.read((32<<20)+1);length=r.headers.get('Content-Length')
                        check(r.status==200 and r.geturl()==url and 0<len(data)<=32<<20 and
                              (length is None or int(length)==len(data)),'传输')
                    validate(data,k,'archive')
                except Exception as e:
                    wait=getattr(e,'headers',{}).get('Retry-After');safe=retryable(e) and not wait
                    out=OUT/(('网关-' if safe else '停止-')+k+f'-{cycle+1}.json')
                    save_new(out,dict(binding=key,at=now(),error=type(e).__name__,code=getattr(e,'code',None),retry=wait))
                    print(out.name,flush=True)
                    if not safe:raise
                    continue
                with tmp.open('xb') as f:f.write(data);f.flush();os.fsync(f.fileno())
                h=hashlib.sha256(data).hexdigest();check(sha(tmp)==h,'落盘')
                save_new(m,dict(url=url,at=now(),bytes=len(data),length=length,sha256=h));tmp.rename(p)
            r=read(m);check(r['url']==url and r['bytes']==p.stat().st_size and r['sha256']==sha(p),'回读')
            validate(p.read_bytes(),k,'archive')
            files[k]=dict(path=name,digest=sha(p),receipt=sha(m))
            if len(files)%10==0:print(len(files),flush=True)
    if len(files)==39:print(save_new(PACK,dict(task=key,files=files,eligible=False)))
    print(len(files),count,flush=True)
if __name__=='__main__':
    ap=argparse.ArgumentParser();ap.add_argument('--limit',type=int,default=0);n=ap.parse_args().limit
    check(0<=n<=117,'上限')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
