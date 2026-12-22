"""Read official 10-K originals, in priority order, reusing checked files. No results or returns."""
from fy_priority_v321 import OUT as SOURCE,REPORT as PLAN,task_check,sha,read,write,record,rows,Path,M,check,guard,external_output_lock,Counter
from terminal_docs_v32 import RAW,verify_doc,fetch
from urllib.error import HTTPError,URLError
import sys
CODE=Path(__file__).resolve()
OUT=SOURCE/('申报原件-'+sha(CODE)[:12])
def schedule():
    check(sha(PLAN)=='407d85ce5f0a7807e15ec2930b47a6c92c5139fc815439c01f8f964202869eef','plan')
    name='申报核查顺序.csv'
    check(sha(SOURCE/name)==read(PLAN)['files'][name],'queue')
    all0=rows(SOURCE/name)
    check(len(all0)==len({r['原件路径'] for r in all0})==405,'queue coverage')
    return all0
def run(limit):
    task_check()
    queue=schedule()
    got={}
    errors={}
    count=0
    OUT.mkdir(exist_ok=True)
    for r in queue:
        if int(r['优先级'])>2:continue
        rel=r['原件路径']
        check(rel.split('/')[:2]==[str(int(r['CIK'])),r['申报编号'].replace('-','')],'document')
        p=RAW/rel
        if not p.exists():
            if count>=limit:continue
            guard(p,4<<30)
            check(not p.with_suffix('.part').exists() and not p.with_suffix(p.suffix+'.json').exists(),'partial '+rel)
            count+=1
            try:fetch(rel)
            except (HTTPError,URLError,TimeoutError,ValueError) as exc:
                errors[rel]=str(getattr(exc,'code',type(exc).__name__))
                print(r['代码'],errors[rel],flush=True)
                if errors[rel] in ('403','429') or len(errors)>=6:break
                continue
        got[rel]=verify_doc(rel)
        if len(got)%10==0:print('verified',len(got),flush=True)
    doc=dict(code=sha(CODE),plan=sha(PLAN),got=got,errors=errors,expected=106,formal=False,returns_read=False,
     scope='原始申报文件后补，实际收件按原回执。此步只核文件与申报路径，未核金额或交易。')
    import hashlib,json
    sig=hashlib.sha256(json.dumps(doc,sort_keys=True).encode()).hexdigest()[:12]
    p=OUT/('申报收件-'+sig+'.json')
    if not p.exists():write(p,doc)
    check(read(p)==doc,'receipt')
    record('05',p)
    print(p.name,sha(p),len(got),Counter(errors.values()),flush=True)
if __name__=='__main__':
    guard(OUT,5<<30)
    with external_output_lock(M/'V3.2.lock'),external_output_lock(M/'SEC新增历史包.lock'):
        run(int(sys.argv[1]) if len(sys.argv)>1 else 106)
