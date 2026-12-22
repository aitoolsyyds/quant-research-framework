"""Enumerate all related filings for the full statement sample before inspecting the amendment text."""
import argparse,json,zipfile,time
from pathlib import Path
from center import M,V,guard,check,now,read,sha,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new
from filing_statement_directories import BOUND,INDEX
from filing_statement_attachments import REPORT as ATT
from filing_statement_unit_sources import FREEZE,REPORT as UNIT,PACKAGE
from filing_statement_unit_review import RESULT,POLICY as BASE
from filing_history import fetch
from filing_flow_resume import retrieve,accepted,path,structure,RAW
from filing_shift_sources import locate
SCRIPT=Path(__file__)
OUT=WORK/'金额原报与修订回查'/sha(SCRIPT)[:16]
SCOPE=OUT/'冻结.json'
REPORT=OUT/'申报与目录.json'
POLICY=dict(BASE,目标='检查归档覆盖范围内优先原报和季报佐证的全部同主体、同报告期、同类表单版本。追加单位冲突核对所涉比较件的目录。',
 范围='252 件及单位对照新增 4 件。既有件按申报号复用，其他申报不因当前版本未标记修订而略去。归档本身仍受截止日及 SEC 字段完整性限制。',
 输入='SEC 申报索引归档及分卷、完整报送与逐项公开目录。缺件只按 SEC 公开路径补取，默认离线。',
 判断规则='表单只去掉修订后缀，核实相同 CIK、报告期、主件、申报号、实际接收记录和全部页签。多版本先核原因，禁止无条件覆盖原报。',
 独立验收='按原索引逐行重建集合。目录序号、名称、字节、时钟独立复验，需要正文、标签与实际金额才能裁决。',
 失败恢复='只拉取缺失且无冲突的文件。限速或拒绝停止，不改旧文件。每件落盘重新验哈希，失败事件保留。')
def enumerate_groups(tasks,archive):
 out={}
 with zipfile.ZipFile(archive) as z:
  for cik in sorted({t['cik'] for t in tasks.values()}):
   doc=json.loads(z.read('CIK'+cik+'.json'))
   entries=[doc['filings']['recent']]+[json.loads(z.read(b['name'])) for b in doc['filings']['files']]
   for k,t in tasks.items():
    if t['cik']!=cik:continue
    group=[(a['filingDate'][i],v,a['accessionNumber'][i],a['size'][i]) for a in entries for i,v in enumerate(a['form']) if a['reportDate'][i]==t['reportDate'] and v.removesuffix('/A')==t['form'].removesuffix('/A')]
    check(k in [v[2] for v in group],'原件')
    if len(group)>1:out[k]=[list(tup) for tup in sorted(group)]
 return out

def freeze():
    check(sha(ATT)=='aa617c9e150169290bb70562900efce413cdf0da678c149d6a3adbce5ad4f8e6' and
        sha(RESULT)=='c1fdccab4dfd244fa21ef6d4004b90d6c23feac7e25f9bb71b24de1a0ccfabb6' and
        sha(UNIT)==read(RESULT)['source'] and sha(INDEX)==read(ATT)['index'] and sha(BOUND)==read(INDEX)['scope']
        and sha(FREEZE)==read(UNIT)['source'] and sha(PACKAGE)==read(FREEZE)['archive'],'来源')
    original=read(BOUND)['tasks'];groups=enumerate_groups(original,PACKAGE)
    extra=set(read(FREEZE)['tasks'])-set(original)
    targets={a[2]:original[k]['cik'] for k,group in groups.items() for a in group}
    targets.update({k:read(FREEZE)['tasks'][k]['cik'] for k in extra})
    tasks,missing=locate([dict(possible_id=k,cik=c) for k,c in targets.items()])
    check(not missing and len(original)==252 and len(extra)==4 and len(groups)==29 and
          len(set(targets)-set(original)-extra)==33,'范围')
    for k,group in groups.items():
        for day,form,acc,size in group:
            t=tasks[acc];check([day,form,size]==[t['filingDate'],t['form'],t['size']],'索引冲突')
    return dict(program=sha(SCRIPT),policy=POLICY,version=RULE,plan=sha(PLAN),snapshot=V,archive=sha(PACKAGE),
        previous=sha(BOUND),comparison=sha(FREEZE),tasks=tasks,groups=groups,extra=sorted(extra),
        order=sorted(tasks,key=lambda k:(k not in extra,not tasks[k]['form'].endswith('/A'),tasks[k]['size'],k)),eligible=False)
def run(limit):
    guard(OUT,5<<30);cfg=freeze();OUT.mkdir(exist_ok=True,parents=True);key=save_new(SCOPE,cfg)
    files={};count=0
    if limit:check(not list(OUT.glob('*-停止.json')),'先核失败件')
    for k in cfg['order']:
        t=cfg['tasks'][k];f=path(t);page=f.with_name(k+'-index.htm')
        for dst in (f,page):
            if dst.exists() or count>=limit:continue
            check(not dst.with_suffix(dst.suffix+'.json').exists() and not dst.with_suffix('.part').exists(),'中断件')
            try:
                count+=1
                if dst==f:retrieve(t,key)
                else:
                    time.sleep(.65)
                    fetch(str(page.relative_to(RAW)))
            except Exception as e:
                save_new(OUT/(k+'-停止.json'),dict(at=now(),path=str(dst),scope=key,kind=type(e).__name__,code=getattr(e,'code',None),
                     retry=getattr(e,'headers',{}).get('Retry-After')))
                raise
        if not (f.exists() and page.exists()):continue
        r=accepted(t);p=page.with_suffix('.htm.json');m=read(p)
        check(r['same_length'] and structure(f.read_bytes(),k) and sha(page)==m['sha256'] and
            page.stat().st_size==m['bytes'] and m['url']=='https://www.sec.gov/Archives/edgar/data/'+str(page.relative_to(RAW))
            and f.name.encode() in page.read_bytes(),'申报完整性 '+k)
        files[k]=dict(ref=r,page=str(page),digest=m['sha256'],receipt=sha(p))
        if len(files)%12==0:print(len(files),count,flush=True)
    if files.keys()==cfg['tasks'].keys():
        result=dict(scope=key,files=files,eligible=False)
        print(save_new(REPORT,result));check(read(REPORT)==result,'回读')
    print(key,len(files),count)
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--fetch-limit',type=int,default=0);limit=p.parse_args().fetch_limit
    check(0<=limit<=150,'请求')
    with external_output_lock(M/'机构持仓取证.lock'):run(limit)
