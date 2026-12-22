"""Retrieve the separately served primary statements and missing attachment directories for the four-year study."""
import argparse,time
from pathlib import Path
from center import M,V,guard,check,external_output_lock,read,sha,now
from governance import PLAN,WORK,RULE
from filing_split_sources import BIND,RAW,path,accepted,POLICY as BASE
from filing_history import fetch
from filing_shift_sources import RAW as SEC
from evidence import save_new
SCRIPT=Path(__file__)
OUT=WORK/'原季与年度主件'/sha(SCRIPT)[:16]
SCOPE=OUT/'冻结.json'
REPORT=OUT/'文件.json'
POLICY=dict(BASE,目标='按提交号和原始文件名读取单独主件和目录，交叉核对完整公开提交包。',
 范围='16 个主件和 16 个公开目录。只读复用既有目录，保留重复发布文件的原始时间和摘要。')
def run(limit):
    guard(OUT,4<<30)
    cfg=read(BIND);src=read(RAW)
    check(sha(RAW)=='c177220926a2645784bf6a2467a79f3fe8c2ab1cbeaf8eda1e7e90133e786d9f' and sha(BIND)==src['source'],'绑定')
    targets={}
    for k,t in cfg['tasks'].items():
        check(accepted(t)==src['files'][k],'原件')
        f=path(t)
        targets[k]=[str(f.with_name(t['primaryDocument'])),str(f.with_name(k+'-index.htm'))]
    check(len(targets)==16 and len({p for pair in targets.values() for p in pair})==32,'原件')
    OUT.mkdir(exist_ok=True,parents=True)
    binding=save_new(SCOPE,dict(policy=POLICY,snapshot=V,plan=sha(PLAN),version=RULE,program=sha(SCRIPT),source=sha(RAW),targets=targets,eligible=False))
    files={};new=0
    for k,pair in targets.items():
        for p in map(Path,pair):
            if not p.exists():
                if new>=limit:continue
                check(not p.with_suffix('.part').exists() and not p.with_suffix('.htm.json').exists()
                   and not list(OUT.glob(p.name+'-失败*')),'先核实失败和残件')
                time.sleep(.65);new+=1
            try:meta=fetch(str(p.relative_to(SEC)))[0]
            except Exception as e:
                save_new(OUT/(p.name+'-失败-'+str(time.time_ns())+'.json'),dict(at=now(),binding=binding,key=k,
                   error=type(e).__name__,code=getattr(e,'code',None),delay=getattr(e,'headers',{}).get('Retry-After')))
                raise
            check(sha(p)==meta['sha256'] and p.stat().st_size==meta['bytes'],'字节')
            files[str(p)]=dict(digest=sha(p),meta=sha(p.with_suffix('.htm.json')))
            if len(files)%8==0:print(len(files),new,flush=True)
    if len(files)==32:
        result=dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,source=binding,files=files,eligible=False)
        print(save_new(REPORT,result))
        check(read(REPORT)==result,'回读')
if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--fetch-limit',type=int,default=0)
    n=p.parse_args().fetch_limit;check(0<=n<=32,'件数')
    with external_output_lock(M/'机构持仓取证.lock'):run(n)
