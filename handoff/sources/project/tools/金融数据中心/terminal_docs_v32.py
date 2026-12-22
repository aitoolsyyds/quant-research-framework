"""Reuse or retrieve only public SEC originals already indexed for historical top seats."""
from pathlib import Path
import sys,re,time
from center import M,sha,guard,check,read,write,external_output_lock,now,ROOT
from trial_v32 import task_check,record
from terminal_links_v32 import OUT as ARCH,REPORT as LINKS
from normalize import connect
from settlement_sample import RAW,fetch

SCRIPT=Path(__file__).resolve()
DIGEST='c931d7ea024e6db8b7336aa8d768935beec535066c76640d96981d1cdc12bfe9'
OUT=ARCH/('原报-'+sha(SCRIPT)[:12])
REPORT=OUT/'主件核对.json'
def work(db):
    check(sha(LINKS)==DIGEST and not read(LINKS)['returns_read'],'link evidence')
    p=ARCH/'前20待查原件.parquet'
    check(sha(p)==read(LINKS)['files'][p.name],'list')
    docs={}
    for sid,cik,acc,doc,notice in db.execute("""select sid,cik,acc,doc,accession from read_parquet(?)
          order by priority desc,seats desc,sid,acc,accession""",[str(p)]).fetchall():
        check(re.fullmatch(r'[0-9]{10}',cik) and re.fullmatch(r'[0-9]{10}-[0-9]{2}-[0-9]{6}',acc)
              and re.fullmatch(r'[\w.-]+\.(htm|txt)',doc),'document name')
        rel=str(int(cik))+'/'+acc.replace('-','')+'/'+doc
        docs.setdefault(rel,[]).append([sid,acc,notice])
    for name in ['证券末日','表单核对']:
        p=ARCH/(name+'.parquet')
        check(sha(p)==read(LINKS)['files'][p.name],name)
        db.read_parquet(str(p)).create_view(name)
    rows=db.execute("""select sid,cik,acc,doc from 表单核对 join 证券末日 using(sid,cik,last_d)
       where seats>0 and deal and vintage='BOTH' order by priority desc,seats desc,sid,acc""").fetchall()
    for sid,cik,acc,doc in rows:
        if not re.fullmatch(r'[\w.-]+\.(htm|txt)',doc):raise ValueError('unsupported format '+doc)
        check(re.fullmatch(r'[0-9]{10}-[0-9]{2}-[0-9]{6}',acc),'accession')
        rel=str(int(cik))+'/'+acc.replace('-','')+'/'+doc
        if not any(r[0]==sid for r in docs.get(rel,[])):docs.setdefault(rel,[]).append([sid,acc,None])
    return docs
def verify_doc(rel):
    p=RAW/rel
    guard(p)
    r=p.with_suffix(p.suffix+'.json')
    d=read(r)
    check(d['url']=='https://www.sec.gov/Archives/edgar/data/'+rel and d['bytes']==p.stat().st_size
      and d['sha256']==sha(p) and p.resolve().is_relative_to(RAW.resolve()) and
      (p.suffix=='.txt' or b'</html>' in p.read_bytes().lower()),'content '+rel)
    return dict(sha256=d['sha256'],receipt=sha(r),bytes=d['bytes'],at=d['at'])

def main(limit):
    with external_output_lock(M/'V3.2.lock'),external_output_lock(M/'SEC新增历史包.lock'),connect() as db:
        task_check()
        docs=work(db)
        check(len(docs)==261 and len({r[0] for v in docs.values() for r in v})==259,'queue')
        guard(OUT,4<<30)
        OUT.mkdir(exist_ok=True)
        files={}
        attempts=0
        for rel in docs:
            f=RAW/rel
            if not f.exists():
                if attempts>=limit:continue
                guard(f,4<<30)
                check(not f.with_suffix('.part').exists() and not f.with_suffix(f.suffix+'.json').exists(),'incomplete '+rel)
                attempts+=1
                try:fetch(rel)
                except Exception as exc:
                    failure=dict(relative=rel,at=now(),status=getattr(exc,'code',None),error=type(exc).__name__,
                       retry_after=getattr(exc,'headers',{}).get('Retry-After'))
                    write(OUT/('异常-'+str(time.time_ns())+'.json'),failure)
                    print(failure,flush=True)
                    if failure['status']==404:continue
                    raise
            files[rel]=verify_doc(rel)
            if len(files)%40==0:print(len(files),flush=True)
        body=dict(program=sha(SCRIPT),index=DIGEST,queue=docs,files=files,missing=[k for k in docs if k not in files],
          returns_read=False,paid_verified=0,eligible=False)
        receipt=REPORT if len(files)==len(docs) else OUT/('部分-'+str(len(files))+'-'+str(time.time_ns())+'.json')
        if not receipt.exists():write(receipt,body)
        check(read(receipt)==body,'saved')
        record('04',receipt)
        print(receipt,sha(receipt),len(files),len(docs))
if __name__=='__main__':
    check(len(sys.argv)==1 or (len(sys.argv)==3 and sys.argv[1]=='--fetch-limit' and 1<=int(sys.argv[2])<=261),'arguments')
    main(int(sys.argv[-1]) if len(sys.argv)>1 else 0)
