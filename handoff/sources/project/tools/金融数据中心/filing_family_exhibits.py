"""Obtain the EDGAR filing index and individual exhibit evidence after three documented 502 responses."""
import argparse,re,hashlib,time,os
from pathlib import Path
from urllib.request import Request,urlopen
from center import V,M,check,guard,sha,read,external_output_lock,now
from governance import PLAN,RULE,WORK
from evidence import save_new
from filing_amendment_family import SCOPE,OUT as ORIGINAL,POLICY as BASE,path
from filing_history import fetch
from symbol_filings import RAW
SCRIPT=Path(__file__)
OUT=WORK/'申报整包故障分件核对'/sha(SCRIPT)[:16]
BOUND=OUT/'范围.json'
POLICY=dict(BASE,目标='已达原始整包重试上限后，独立获取对应公开目录、正文和实例。',范围='三次 502，未取得整包的申报。完整文件状态单列。',判断规则='同一 CIK、申报号、登记长度、主文件及 XBRL 附件。逐件在官方目录内定位，原整包不重试，不合成。',失败恢复='仅按官方目录获取明确列出的附件。任何获取失败保留证据并停止，不覆盖部分文件。')
def freeze():
    check(sha(SCOPE)=='7c22b492450774c4045fdf4e90431a8bc54c87f6237605f25c28459100ef428a','范围')
    cfg=read(SCOPE);pending={}
    for k,t in cfg['tasks'].items():
        f=path(t)
        if f.exists():continue
        errors=sorted(ORIGINAL.glob('网关-'+k+'-*.json'))
        if len(errors)!=3:continue
        check(all(read(p)['scope']==sha(SCOPE) and read(p)['code']==502 and not read(p)['retry'] for p in errors),'异常类型')
        pending[k]=dict(task=t,errors={str(p):sha(p) for p in errors})
    check(pending and not list(ORIGINAL.glob('停止-*')),'无可补范围或有其他故障')
    return dict(snapshot=V,plan=sha(PLAN),version=RULE,scope=sha(SCOPE),policy=POLICY,program=sha(SCRIPT),pending=pending,eligible=False)
def files(t,directory):
    k=t['accessionNumber'];base=path(t).parent;index=base/(k+'-index.htm')
    check(k in directory and (t['cik'] in directory or str(int(t['cik'])) in directory) and t['filingDate'] in directory,'目录身份')
    pattern=r'(?i)href=["\'](/Archives/edgar/data/'+re.escape(str(base.relative_to(RAW)))+r'/([\w.-]+))["\']'
    names={m[1] for m in re.findall(pattern,index.read_text(errors='replace'))}
    primary=t['primaryDocument'];check(primary in names and k+'.txt' in names,'申报和正文链接')
    xml=[n for n in names if n.endswith('.xml') and not n.endswith(('_cal.xml','_def.xml','_lab.xml','_pre.xml'))]
    check(len(xml)==1,'独立实例目录')
    return [base/primary,base/xml[0]]
def read_xml(f):
    url='https://www.sec.gov/Archives/edgar/data/'+str(f.relative_to(RAW))
    rec=Path(str(f)+'.json');partial=Path(str(f)+'.partial');guard(f,3<<30)
    if not f.exists():
        check(not rec.exists() and not partial.exists() and re.fullmatch(r'[\w.-]+\.xml',f.name),'分件路径')
        time.sleep(1.1)
        with urlopen(Request(url,headers={'User-Agent':'Quant research contact contact.invalid'}),timeout=65) as r:
            check(r.status==200 and r.geturl()==url,'来源')
            data=r.read(48000000)
            check(1000<len(data)<48000000 and (not r.headers.get('Content-Length') or int(r.headers['Content-Length'])==len(data))
              and b'xbrl' in data[:8000].lower() and b'</' in data[-300:] and b'<html' not in data[:300].lower(),'实例')
        with partial.open('xb') as w:w.write(data);w.flush();os.fsync(w.fileno())
        check(sha(partial)==hashlib.sha256(data).hexdigest() and not f.exists(),'写后内容')
        save_new(rec,dict(url=url,at=now(),sha256=sha(partial),bytes=len(data)));partial.rename(f)
    check(sha(f)==read(rec)['sha256'] and read(rec)['url']==url,'原件')
def run(stage):
    guard(OUT,3<<30);OUT.mkdir(exist_ok=True,parents=True)
    cfg=freeze();digest=save_new(BOUND,cfg)
    for k,v in cfg['pending'].items():
        t=v['task'];base=path(t).parent;index=base/(k+'-index.htm')
        if stage=='audit' and not index.exists():continue
        check(not list(OUT.glob('停止-*')),'诊断故障')
        f=index
        try:
            if not index.exists():check(not index.with_suffix('.part').exists() and not Path(str(index)+'.json').exists(),'残留文件')
            _,text=fetch(str(index.relative_to(RAW)))
            print(k,text[:530],flush=True)
            if stage=='index':continue
            found={};targets=files(t,text)
            if stage=='audit' and not all(t.is_file() for t in targets):continue
            for f in targets:
                if f.suffix=='.xml':read_xml(f)
                else:
                    if not f.exists():check(not f.with_suffix('.part').exists() and not Path(str(f)+'.json').exists(),'残留文件')
                    fetch(str(f.relative_to(RAW)))
                found[str(f)]=dict(digest=sha(f),source=sha(Path(str(f)+'.json')))
            print(save_new(OUT/(k+'.json'),dict(binding=digest,index=str(index),digest=sha(index),source=sha(Path(str(index)+'.json')),files=found,package=False,eligible=False)))
        except Exception as e:
            save_new(OUT/('停止-'+k+'.json'),dict(at=now(),binding=digest,file=str(f),code=getattr(e,'code',None),reason=type(e).__name__,retry=getattr(e,'headers',{}).get('Retry-After')))
            raise
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--stage',choices=['index','parts','audit'],default='audit')
    with external_output_lock(M/'机构持仓取证.lock'):run(p.parse_args().stage)
