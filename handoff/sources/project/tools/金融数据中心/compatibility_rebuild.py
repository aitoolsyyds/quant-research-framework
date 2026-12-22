"""A11 rebuild. Place a new offline venv on the guarded volume and compare all 255 partitions."""
from pathlib import Path
import sys,os,sqlite3,subprocess,venv,json,shutil,tempfile,hashlib,csv
from center import O,M,ROOT,V,read,guard,sha,check,external_output_lock
from governance import WORK,RULE,PLAN,SNAP,QUEUE
from evidence import save_new,acquisition
from verify_offline import compare,probe
from normalize import connect
from offline_rebuild import HIDDEN,RECOVERY
SCRIPT=Path(__file__).resolve()
WORKER=SCRIPT.with_name('compatibility_worker.py')
SOURCE=O/'06_版本与恢复/程序存档/env-53b251477e4a6c4fd3fd691e1f1fad9185dd69009e9156267e5aa525df3ff13e'
OUT=WORK/'独立环境重建'/sha(SCRIPT)[:16]/sha(WORKER)[:16]
SCOPE=OUT/'环境绑定.json'
REPORT=OUT/'全表比对.json'
POLICY=dict(目标='A11 用独立 Python 环境、存档的程序和依赖验证当前快照能否重建并逐项查回。',
 范围='20261213-r1 的 14 个授权归档、全部原字段与全部 255 个冻结标准数据分区。',
 业务边界='同一台 Mac 上新建隔离虚拟环境。与生产环境共享操作系统和基础标准库，使用锁定版本。财务质量、许可、正式发布、异机或独立介质恢复仍单独验收。',
 输入='原始 ZIP、下载凭据、冻结字段与任务表、已校验的 T7 程序包。构建时拒绝网络、工作区、项目虚拟环境、旧恢复目录、全部标准化与质量及正式和索引目录。',
 输出='逐表保存环境标识、完整字段与数据量、按年度或类型分组、首尾主键查回摘要、逐分区多重集差异和原始版本。',
 判断规则='新环境以独立解释器副本启动，仅从归档核实依赖和恢复程序。重建进程禁用网络并证实各旧目录不可读取。原环境逐列查两个方向的缺行、多行与重复，并独立构造相同查询。临时重建不写正式库。',
 核验依据='所有原始包、压缩结构、字段顺序、完整记录、定位查询与版本逐项一致，临时输出不能以记录数量替代逻辑全量比对。',
 容差='所有列按字符串和空值原样对照，重复计数精确，差异零。',异常分类='文件损坏、版本或解释器漂移、不可用包、未隔离、覆盖损失或查询差异拒绝通过。',
 修复方法='保留旧回执，先诊断原始归档和环境，再重建受影响的隔离表。',修复边界='不更改原环境和外盘原数据，不引入外部依赖。',
 关联影响='A08、A09、A10、A11、Q01、Q22。',独立验收='原环境用冻结数据逐分区双向 EXCEPT ALL，完整重查分组与主键并回读证据，独立验证程序核验实际回执及反例。',
 失败恢复='分表暂存，提交点只在对照全部通过后产生，续作重新校验旧回执和每个来源。',完成条件='全量重建、版本、分组及查回一致，缺失或多余记录均为零且反例被识别。',
 持续维护='绑定原始快照、环境与程序摘要。版本变化须重做相关验收。')
def scope():
    guard(OUT,10<<30)
    a=acquisition();bundle=SOURCE/'bundle.json';config=read(bundle)
    check(sha(bundle)=='65f7ac71c2178ea2eef14c941592381babe433e9382ad7fe7f6d51d03a361f7b'
      and config['python']==sys.version and config['interpreter']==sha(Path(sys.executable).resolve())
      and config['sqlite']==sqlite3.sqlite_version and config['duckdb']==a_version(),'存档环境')
    check(sha(PLAN)=='c00380477deb9a62d454bb3619f658541408e6fcb5061206b93d03b2fd35384e' and
          sha(QUEUE)==read(PLAN)['artifacts'][QUEUE.name] and sha(SNAP)==read(PLAN)['binding']['inventory'],'清单')
    files=config['files']
    check(all((SOURCE/k).resolve().is_relative_to(SOURCE) and sha(SOURCE/k)==h for k,h in files.items()),'存档依赖')
    check(all(sha(SCRIPT.with_name(p))==files['tools/金融数据中心/'+p] for p in
        ['offline_rebuild.py','verify_offline.py','normalize.py','center.py','governance.py','evidence.py']),'恢复程序')
    with QUEUE.open(encoding='utf-8-sig') as f:
        queue=[r for r in csv.DictReader(f) if r['parent']=='Q01']
    pins={v['input']:v['expected_sha256'] for v in queue}
    check(len(pins)==len(queue)==255 and len(a['tables'])==14 and sum(r['rows'] for r in a['tables'].values())==205208582,'分母')
    return dict(program=sha(SCRIPT),worker=sha(WORKER),policy=POLICY,snapshot=V,version=RULE,plan=sha(PLAN),inventory=sha(SNAP),
        bundle=sha(bundle),files=files,python=config['python'],sqlite=config['sqlite'],duckdb=config['duckdb'],
        queue=sha(QUEUE),pins=pins,sources=a['tables'],eligible=False)
def a_version():
    import duckdb
    return duckdb.__version__
def make_runtime(base,cfg):
    rt=base/'environment'
    venv.EnvBuilder(with_pip=False,symlinks=False).create(rt)
    exe=rt/'bin/python'
    check(exe.resolve().is_relative_to(rt) and not exe.samefile(sys.executable),'解释器隔离')
    lib=rt/'lib'/('python%d.%d'%sys.version_info[:2])/'site-packages'
    check(lib.is_dir(),'安装目录')
    for name,h in cfg['files'].items():
        p=lib/name[9:] if name.startswith('packages/') else base/name
        check(p.resolve().is_relative_to(base) and not p.exists(),'输出')
        p.parent.mkdir(exist_ok=True,parents=True)
        shutil.copyfile(SOURCE/name,p);check(sha(p)==h,'包内容')
    shutil.copyfile(WORKER,base/'run.py');shutil.copyfile(SCOPE,base/'scope.json')
    check(sha(base/'run.py')==cfg['worker'] and sha(base/'scope.json')==sha(SCOPE),'隔离入口')
    return exe
def launch(base,exe,table):
    paths=[Path.cwd().resolve(),Path(sys.prefix).resolve(),SOURCE.parent,RECOVERY]+[O/k for k in HIDDEN]
    profile='(version 1) (allow default) (deny network*)';cmd=['/usr/bin/sandbox-exec']
    for i,p in enumerate(paths):
        cmd.extend(['-D',f'R{i}={p}']);profile+=f' (deny file-read* (subpath (param "R{i}")))'
    cmd.extend(['-p',profile,str(exe),'-I','-B',str(base/'run.py'),sha(SCOPE),table,*map(str,paths)])
    env={k:os.environ[k] for k in ('PATH','TMPDIR','LANG','LC_ALL','TZ') if k in os.environ}
    env['HOME']=str(base)
    subprocess.run(cmd,cwd=base,env=env,check=True)
    return read(base/'probe.json')
def checks(db,table,item,paths,worker):
    db.read_parquet(paths,hive_partitioning=False).create_view('live',replace=True)
    fields=item['fields'];keys=item['pk']
    group='"dimension"' if table=='fundamentals' else '"table"' if 'table' in fields else 'substr("date",1,4)' if 'date' in fields else 'substr("ticker",1,1)'
    groups=db.execute('select '+group+',count(1) from live group by 1 order by 1 nulls first').fetchall()
    check([list(r) for r in groups]==worker['groups'] and len(worker['probes'])==4,'分组')
    for a in worker['probes']:
        check(len(a['key'])==len(keys),'主键')
        where=' and '.join('"'+k+'" is not distinct from ?' for k in keys)
        rows=sorted(db.execute('select * from live where '+where,a['key']).fetchall())
        check(len(rows)==a['n']>0 and hashlib.sha256(json.dumps(rows).encode()).hexdigest()==a['digest'],'查询差异')
def test_table(base,exe,t,cfg,inventory):
    guard(base,12<<30)
    expected=cfg['sources'][t]
    src=Path(inventory[t]['path']);mf=O/'02_标准化数据'/t/V/'manifest.json'
    check(sha(src)==expected['sha256'] and sha(mf)==expected['manifest'],'输入')
    manifest=read(mf);paths=manifest['files']
    check(all(cfg['pins'][p]==h==sha(Path(p)) for p,h in paths.items()),'冻结分区')
    dest=OUT/(t+'.json')
    if not dest.exists():
        worker=launch(base,exe,t)
        check(worker['table']==t and worker['source_access']==worker['network']=='DENIED' and worker['venv_isolated']
             and worker['scope']==sha(SCOPE) and worker['executable']==sha(exe),'隔离证明')
        folder=base/'scratch'/cfg['files']['tools/金融数据中心/offline_rebuild.py'][:16]/t
        m=folder/'rebuild.json';meta=read(m)
        check(sha(m)==worker['build'] and meta['binding']['archive']==expected['sha256']
           and meta['binding']['fields']==inventory[t]['fields'] and len(meta['parts'])==worker['parts']==len(paths),'重建元数据')
        result={}
        with connect() as db:
            probe(db)
            checks(db,t,inventory[t],list(paths),worker)
            for f,h in sorted(paths.items()):
                p=Path(f);part=p.parent.name if p.parent.name.startswith('year=') else 'ALL'
                ref=meta['parts'][part];new=folder/ref['file']
                check(new.resolve().is_relative_to(folder) and sha(new)==ref['sha256'] and sha(p)==h,'文件变化')
                v=compare(db,t,inventory[t]['fields'],p,new)
                check(v['rows']==ref['rows'],'记录数')
                result[f]=dict(input=h,key=part,**v)
        check(sha(src)==expected['sha256'] and sha(mf)==expected['manifest'] and sha(m)==worker['build'],'并发变化')
        save_new(dest,dict(binding=sha(SCOPE),worker=worker,manifest=meta,result=result,eligible=False))
    obj=read(dest)
    check(obj['binding']==sha(SCOPE) and obj['result'].keys()==paths.keys() and
          sum(v['rows'] for v in obj['result'].values())==expected['rows'],'回执覆盖')
    return sha(dest)
def run():
    cfg=scope();OUT.mkdir(exist_ok=True,parents=True);key=save_new(SCOPE,cfg)
    inv=read(SNAP);files={}
    with tempfile.TemporaryDirectory(dir=ROOT/'.临时计算') as tmp:
        base=Path(tmp);exe=make_runtime(base,cfg)
        for table in sorted(inv,key=lambda k:cfg['sources'][k]['bytes']):
            files[table]=test_table(base,exe,table,cfg,inv)
            print(table,len(files),'checked',flush=True)
    check(scope()==cfg,'前后版本')
    doc=dict(binding=key,files=files,eligible=False)
    print(save_new(REPORT,doc));check(read(REPORT)==doc,'回读')
if __name__=='__main__':
    with external_output_lock(M/'离线重建.lock'):run()
