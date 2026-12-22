"""Require full legacy SEC envelopes and a byte-identical repeat on the 2010 interruption."""
import argparse,time,hashlib,re,os
from pathlib import Path
from urllib.request import Request,urlopen
from filing_flow_sources import M,V,guard,read,sha,check,external_output_lock,now,WORK,PLAN,RULE,save_new
from filing_flow_sources import SCOPE,OUT as ORIGINAL,accepted,freeze,path,ALL,POLICY as BASE
from filing_shift_resume import RAW,structure,tests,SCRIPT as CHECKER
SCRIPT=Path(__file__)
OUT=WORK/'金额方向与数量级续取'/sha(SCRIPT)[:16]
BOUND=OUT/'续取依据.json'
PROOF=OUT/'复验.json'
POLICY=dict(BASE,失败恢复='旧版 SEC 外层必须成对，内部必须完整，原响应复取逐字节相同再提交。每件核验索引长度、结构、申报号、文件与来源回执。签名有效性未经认证。')
KEY='0000055785-10-000019'
def retrieve(row,key):
    f=path(row)
    guard(f,4<<30)
    f.parent.mkdir(exist_ok=True,parents=True)
    piece=f.with_suffix('.part')
    meta=f.with_suffix('.txt.json')
    k=row['accessionNumber'];n=row['size']
    check(not f.exists() and not meta.exists(),'禁止覆盖')
    relative=str(f.relative_to(RAW))
    check(re.fullmatch(r'\d+/\d{18}/\d{10}-\d\d-\d{6}\.txt',relative),'路径')
    url='https://www.sec.gov/Archives/edgar/data/'+relative
    time.sleep(1.1)
    with urlopen(Request(url,headers={'User-Agent':'Quant research contact contact.invalid'}),timeout=65) as r:
        length=r.headers.get('Content-Length')
        check(r.status==200 and r.geturl()==url and (not length or int(length)==n),'响应')
        raw=r.read(n+1)
    form=structure(raw,k)
    check(form and len(raw)==n,'结构或长度')
    guard(f,3<<30)
    repeat=piece.exists()
    if repeat:check(piece.read_bytes()==raw,'已有中断件内容有差异')
    else:
        with piece.open('xb') as w:
            w.write(raw);w.flush();os.fsync(w.fileno())
    digest=hashlib.sha256(raw).hexdigest()
    check(sha(piece)==digest and not f.exists(),'摘要')
    save_new(meta,dict(at=now(),sha256=digest,bytes=n,url=url,length=length,binding=sha(SCOPE),program=sha(SCRIPT),
        resume=key,envelope=form,duplicate_read=repeat))
    piece.rename(f)

def run(limit):
    guard(OUT,8<<30);c=read(SCOPE)
    check(sha(SCOPE)=='823f204724353ae2541874b5531a854202b8bbaabf90ae119df4b8c66b3f1f97' and c==freeze(),'范围')
    defects={str(p):sha(p) for p in ORIGINAL.glob('失败-*.json')}
    check(list(defects.values())==['8a7ff057dfc18eb4e7c6b67e60ff0b4ac7c0a5be3b3f2790fa9d82b07890b2be'],'首件')
    first=path(c['tasks'][KEY])
    b=first if first.exists() else first.with_suffix('.part')
    check(sha(b)=='1a01a911ae5b699595933f195cc2428328074cdbeeba92ab765e011b46f09c8e' and
         structure(b.read_bytes(),KEY)=='WRAPPED' and b.stat().st_size==c['tasks'][KEY]['size'],'封装')
    OUT.mkdir(exist_ok=True,parents=True)
    key=save_new(BOUND,dict(scope=sha(SCOPE),policy=POLICY,checker=sha(CHECKER),program=sha(SCRIPT),plan=sha(PLAN),
       version=RULE,snapshot=V,errors=defects,tests=tests(),eligible=False))
    if limit:check(not list(OUT.glob('失败-*.json')),'诊断异常')
    files={};forms={};n=0
    for k in c['order']:
        r=c['tasks'][k];f=path(r)
        if not f.exists():
            if n>=limit:continue
            try:
                retrieve(r,key);n+=1
            except Exception as e:
                save_new(OUT/('失败-'+str(time.time_ns())+'.json'),dict(at=now(),key=k,binding=key,
                  reason=type(e).__name__,code=getattr(e,'code',None),retry=getattr(e,'headers',{}).get('Retry-After'),message=str(e)[:120]))
                raise
        files[k]=accepted(r);forms[k]=structure(f.read_bytes(),k)
        check(files[k]['same_length'] and forms[k],'完整性')
        if k==KEY:check(read(f.with_suffix('.txt.json'))['duplicate_read'],'复取')
        if len(files)%15==0:print(len(files),n,flush=True)
    if len(files)==len(c['tasks']):
        final=dict(binding=sha(SCOPE),files=files,eligible=False)
        digest=save_new(ALL,final)
        result=dict(source=digest,binding=key,forms=forms,eligible=False)
        print(save_new(PROOF,result));check(read(ALL)==final and read(PROOF)==result,'完整回读')
    print(key,len(files),n)
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--fetch-limit',type=int,default=0)
    n=p.parse_args().fetch_limit;check(0<=n<=218,'取件数')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
