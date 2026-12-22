"""Content-addressed offline program archive. No keys, downloads or new subscriptions."""
from center import M,O,V,B,sha,guard,read,write,check,now,external_output_lock
from governance import WORK,PLAN,RULE
from evidence import save_new,commit,acquisition
from pathlib import Path
import ast,base64,hashlib,importlib.metadata as metadata,sys,platform,json,shutil,sqlite3,subprocess,re

CODE=Path(__file__).resolve().parent
ARCHIVES=O/'06_版本与恢复/程序存档'
def sources():
    programs=sorted(p for p in CODE.iterdir() if p.suffix in ('.md','.py') or p.name=='运行')
    dependencies=set()
    for p in programs:
        check(not p.is_symlink() and p.is_file(),'source link')
        if p.suffix=='.py':
            for node in ast.walk(ast.parse(p.read_text())):
                if isinstance(node,ast.Import):dependencies.update(a.name.split('.')[0] for a in node.names)
                if isinstance(node,ast.ImportFrom):dependencies.add(node.module.split('.')[0])
    external=dependencies-sys.stdlib_module_names-{p.stem for p in programs}-{'quant_results_volume'}
    check(external=={'duckdb','_duckdb'},'untracked dependency '+repr(external))
    src={'tools/金融数据中心/'+p.name:p for p in programs}
    src.update({'tools/quant_results_volume.py':CODE.parent/'quant_results_volume.py',
                'requirements.txt':B/'environment/requirements.txt','AGENTS.md':Path('AGENTS.md')})
    for p in src.values():
        check(not re.search(r'(?i)(?:api_key=|bearer |X-Amz-Signature=|PRIVATE KEY-----)[A-Za-z0-9_./+=-]{12,}',p.read_text()),'possible embedded secret '+p.name)
    dist=metadata.distribution('duckdb')
    check(src['requirements.txt'].read_text().strip()=='duckdb=='+dist.version,'runtime drift')
    for f in dist.files:
        if '__pycache__' in f.parts or f.suffix=='.pyc' or f.name in ('INSTALLER','REQUESTED','RECORD','direct_url.json'):continue
        p=Path(f.locate())
        check(not p.is_symlink() and not f.is_absolute() and '..' not in f.parts,'package path')
        check(f.hash and f.hash.mode=='sha256' and base64.urlsafe_b64encode(bytes.fromhex(sha(p))).decode().rstrip('=')==f.hash.value,'package digest')
        src['packages/'+str(f)]=p
    helpers={name:dict(version=subprocess.check_output([name,arg],stderr=subprocess.STDOUT,text=True).splitlines()[0],
            sha256=sha(Path(name))) for name,arg in [('/opt/homebrew/bin/tesseract','--version'),('/opt/homebrew/bin/pdftotext','-v')]}
    return src,dict(files={k:sha(p) for k,p in sorted(src.items())},duckdb=dist.version,python=sys.version,
                    interpreter=sha(Path(sys.executable).resolve()),machine=platform.machine(),macos=platform.mac_ver()[0],
                    wheel=dist.read_text('WHEEL'),sqlite=sqlite3.sqlite_version,helpers=helpers,
                    system={p:sha(Path(p)) for p in ('/usr/bin/sandbox-exec','/usr/sbin/diskutil','/bin/zsh')})

def pack():
    proof=acquisition()
    src,cfg=sources()
    number=hashlib.sha256(json.dumps(cfg,sort_keys=True).encode()).hexdigest()
    root=ARCHIVES/('env-'+number)
    guard(root,1<<28)
    root.mkdir(exist_ok=True,parents=True)
    for key,p in src.items():
        dest=root/key
        check(dest.resolve()==dest and dest.is_relative_to(root),'bundle path')
        dest.parent.mkdir(exist_ok=True,parents=True)
        if not dest.exists():
            part=dest.with_name(dest.name+'.writing')
            check(not part.exists(),'review interrupted copy')
            shutil.copy2(p,part)
            check(sha(part)==cfg['files'][key],'copy drift')
            part.rename(dest)
        check(sha(dest)==cfg['files'][key]==sha(p),'content changed')
    digest=save_new(root/'bundle.json',cfg)
    entry=root/'tools/金融数据中心'
    policy='(version 1) (allow default) (deny network*) (deny file-read* (subpath (param "VENV"))) (deny file-read* (subpath (param "WORKSPACE_CODE")))'
    output=subprocess.check_output(['/usr/bin/sandbox-exec','-D','VENV='+str(Path(sys.prefix).resolve()),
        '-D','WORKSPACE_CODE='+str(CODE),'-p',policy,str(Path(sys.executable).resolve()),'-I','-B','-S',
        str(entry/'env_probe.py'),digest],text=True)
    result=json.loads(output)
    check(result['counts']=={k:v['rows'] for k,v in proof['tables'].items()},'restored queries')
    check(result['dimensions']==read(WORK/'覆盖边界/A05.json')['tables']['fundamentals']['groups']['dimension'],'dimension drift')
    check(sources()[1]==cfg,'concurrent source change')
    receipt=root/'程序恢复.json'
    states={'A08':'VERIFIED','A10':'PARTIAL','A11':'PARTIAL'}
    save_new(receipt,dict(plan=sha(PLAN),snapshot=V,version=RULE,states=states,bundle=digest,results=result,
             limits='已恢复本机同平台程序、外盘保护入口、独立 DuckDB 包，确认主机依赖摘要。脚本依赖同版本 macOS、系统 Python、OCR 和 PDF 工具。故障多为模拟，尚未完成异机恢复、全面重建、独立介质演练。'))
    latest=dict(path=str(entry),files={p.name:sha(p) for p in entry.iterdir() if p.is_file()},
                manifest=str(root/'bundle.json'),digest=digest,probe=sha(receipt))
    with external_output_lock(M/'中心.lock'):
        write(M/'程序存档.json',dict(at=now(),**latest))
        current=read(M/'程序存档.json')
        check(all(current[k]==v for k,v in latest.items()),'archive pointer')
    with sqlite3.connect((M/'tasks.sqlite3').as_uri()+'?mode=ro',uri=True) as db:
        pending={k:(s,receipt) for k,s in states.items() if db.execute("select state from work_units where version=? and id=?",(RULE,k)).fetchone()==('PENDING',)}
    if pending:commit(pending)
    print(len(latest['files']),len(cfg['files']),len(result['tests']),sum(result['counts'].values()),str(receipt))
if __name__=='__main__':
    guard()
    with external_output_lock(M/'程序存档.lock'):pack()
