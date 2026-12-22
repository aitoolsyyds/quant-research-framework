"""Reconcile accession-level counts using SEC directory manifests and advertised archives only."""
import argparse,hashlib,io,json,os,re,time,zipfile
from urllib.request import Request,urlopen
from filing_usage_directories import (M,V,PLAN,WORK,RULE,INDEX,BIND,RAW,guard,external_output_lock,check,read,save_new,sha,now,retryable,POLICY as BASE)
from filing_directory_match import clean
from pathlib import Path
SCRIPT=Path(__file__)
OUT=WORK/'引用申报全目录'/sha(SCRIPT)[:16]
TASK=OUT/'清单.json'
RECEIPT=OUT/'取得件.json'
POLICY=dict(BASE,限定='按原 SEC 目录定位同路径 index.json。仅下载目录实际列出且有大小的完整包。目录公布长度与网络传输长度分别记录，前者不符独立待核。',安全='只读 ZIP 成员，拒绝重名、路径穿越或不完整包。不能作为独立供应商。')
def plan():
    check(sha(INDEX)=='f294c0afcfcb20f116b7555559cbde5eecf9936ab1c951720c7710fb6ad36023' and
          read(INDEX)['scope']==sha(BIND) and sha(PLAN)==read(BIND)['plan'],'依据')
    rows={}
    for k,v in read(INDEX)['files'].items():
        p=Path(v['path']);z=p.with_name(k+'.zip')
        check(sha(p)==v['digest'] and sha(p.with_suffix('.htm.json'))==v['receipt'],'SEC 目录')
        rel=str(z.relative_to(RAW));check(re.fullmatch(r'\d+/\d{18}/\d{10}-\d\d-\d{6}\.zip',rel),'路径')
        html=p.read_bytes()
        m=re.search(r'Complete submission files archive '+re.escape(z.name)+r' (\d+)',clean(html))
        check(bool(m)==(('href="/Archives/edgar/data/'+rel+'"').encode() in html),'完整包')
        rows[k]=dict(directory=str(p.with_name('index.json')),archive=str(z) if m else None,size=int(m[1]) if m else None)
    check(len(rows)==70 and sum(bool(v['archive']) for v in rows.values())==31,'分母')
    return dict(source=sha(INDEX),policy=POLICY,program=sha(SCRIPT),rows=rows,eligible=False,version=RULE,snapshot=V)
def validate(data,k,kind):
    if kind=='directory':
        obj=json.loads(data)['directory'];names=[i['name'] for i in obj['item']]
        check(k+'.txt' in names and len(names)==len(set(names)),'目录')
    else:
        with zipfile.ZipFile(io.BytesIO(data)) as z:
            names=z.namelist()
            check(len(names)==len(set(names)) and all('/' not in x and '\\' not in x for x in names)
                  and k+'.txt' in names and k+'-index.json' in names and sum(i.file_size for i in z.infolist())<256<<20 and z.testzip() is None,'包')
def run(n):
    guard(OUT,3<<30);OUT.mkdir(exist_ok=True,parents=True)
    cfg=plan();key=save_new(TASK,cfg);files={};count=0
    if n:check(not list(OUT.glob('停止-*')),'核实上次错误')
    for cycle in range(3):
        for kind in ('directory','archive'):
            for k,row in sorted(cfg['rows'].items()):
                code=k+'-'+kind
                if not row[kind] or code in files:continue
                p=Path(row[kind]);tmp=Path(str(p)+'.part');m=Path(str(p)+'.json')
                url='https://www.sec.gov/Archives/edgar/data/'+str(p.relative_to(RAW))
                if not p.exists():
                    if tmp.exists() and m.exists():
                        check(read(m)['url']==url and sha(tmp)==read(m)['sha256'],'恢复')
                        validate(tmp.read_bytes(),k,kind);tmp.rename(p)
                    else:
                        if count>=n:continue
                        fail=sorted(OUT.glob('网关-'+code+'-*.json'))
                        if len(fail)!=cycle:continue
                        if fail:
                            check(read(fail[-1])['binding']==key,'恢复依据')
                            time.sleep(max(0,30*cycle-(time.time()-fail[-1].stat().st_mtime)))
                        guard(p,3<<30);check(not tmp.exists() and not m.exists(),'临时文件待核')
                        time.sleep(1.2);count+=1
                        try:
                            with urlopen(Request(url,headers={'User-Agent':'Quant research contact contact.invalid'}),timeout=60) as r:
                                cap=32<<20 if kind=='archive' else 2<<20
                                data=r.read(cap+1);length=r.headers.get('Content-Length')
                                check(r.status==200 and r.geturl()==url and 0<len(data)<=cap and
                                  (length is None or int(length)==len(data)),'传输')
                            validate(data,k,kind)
                        except Exception as e:
                            wait=getattr(e,'headers',{}).get('Retry-After')
                            safe=retryable(e) and not wait
                            out=OUT/(('网关-' if safe else '停止-')+code+f'-{cycle+1}.json')
                            save_new(out,dict(binding=key,at=now(),error=type(e).__name__,code=getattr(e,'code',None),retry=wait))
                            print(out.name,flush=True)
                            if not safe:raise
                            continue
                        with tmp.open('xb') as f:f.write(data);f.flush();os.fsync(f.fileno())
                        h=hashlib.sha256(data).hexdigest();check(sha(tmp)==h,'落盘')
                        save_new(m,dict(url=url,at=now(),bytes=len(data),length=length,sha256=h));tmp.rename(p)
                r=read(m);check(r['url']==url and r['bytes']==p.stat().st_size and r['sha256']==sha(p),'回读')
                validate(p.read_bytes(),k,kind)
                files[code]=dict(path=str(p),digest=sha(p),receipt=sha(m))
                if len(files)%10==0:print(len(files),flush=True)
    if len(files)==101:print(save_new(RECEIPT,dict(task=key,files=files,eligible=False)))
    print(len(files),count,flush=True)
if __name__=='__main__':
    ap=argparse.ArgumentParser();ap.add_argument('--limit',type=int,default=0);n=ap.parse_args().limit
    check(0<=n<=303,'次数')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
