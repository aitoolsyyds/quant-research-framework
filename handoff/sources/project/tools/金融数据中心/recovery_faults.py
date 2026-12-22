"""Probe actual isolation, resource rejection and interrupted checkpoint recovery without detaching T7."""
import os,sys,io,subprocess,resource,signal,shutil,tempfile,errno,socket
from pathlib import Path
from center import O,ROOT,M,V,guard,read,check,sha,external_output_lock
from governance import RULE,PLAN,WORK,SNAP
from evidence import save_new,acquisition
from acquire import receive,validate
import quant_results_volume as volume
from offline_search_faults import OUT as PREVIOUS
from offline_rebuild import assert_offline
from compatibility_check import PROOF as VERIFICATION
SCRIPT=Path(__file__).resolve()
OUT=WORK/'故障后逐表恢复'/sha(SCRIPT)[:16]
SCOPE=OUT/'范围.json'
PROOF=OUT/'故障实测.json'
FAULTS=PREVIOUS/'断网故障复核.json'
POLICY=dict(目标='A10 数据源和分区故障测试。在隔离目录核实已有断点保持、异常拒绝写入、独立副本可恢复和重复执行一致。',
 范围='14 表原包全读、真实小表和行情分区、原始包临时副本、独立子进程与 T7 校验入口。',业务边界='同机同盘。断盘采用操作系统拒绝读取挂载点元数据，在写入阶段撤销子进程目标访问。空间不足按真实剩余空间判定并通过子进程文件大小硬限制实测写入失败。未物理拔盘、未填满硬盘、未断电，不证明灾难恢复。',
 输入='冻结 ZIP 清单、真实原件、原有隔离副本恢复回执、外盘保护脚本。',输出='逐表验证结果、受控故障返回值、未提交临时件及恢复后摘要。',判断规则='断开或不可写不启动业务程序，无本机回退。空间不足时拒绝，损坏与半成品不可使用。重连取健康副本恢复并重新打开核对。',核验依据='系统沙箱、实际内核写失败、程序意外退出、恢复前后字节与 ZIP 结构、复验可查询记录。',容差='长度、摘要、结构、原件、断点和数据量逐项一致。',
 异常分类='未启动、写入失败、读取失败、错误副本、部分输出、恢复后错误接受。',修复方法='拒绝不完整副本，校验仍有效的原件和检查点，临时恢复后原子提交。',修复边界='同名原始件只读。全部故障限 T7 临时目录。',关联影响='A08、A09、A10、A11、Q01、Q22。',独立验收='由父进程重新验退出码、原始文件和回执、失败副本与恢复后的读取，复用双向全量重建对照。',
 失败恢复='故障演练中断保留完整回执，临时件不发布。',完成条件='五类故障均未进入正式使用，能凭健康来源及断点重新查询，旧结果未被覆盖。',持续维护='原始包、程序、外盘保护或平台变更须重验。')
def child(case,root):
    assert_offline()
    check(root.parent==OUT and root.name.startswith('tmp'),'隔离')
    meta=read(root/'checkpoint.json');target=root/'candidate.partial'
    if case=='write_denied':
        try:guard(target);target.write_bytes(b'invalid')
        except (PermissionError,RuntimeError):return 31
        raise ValueError('写保护失效')
    guard(root)
    src=root/'backup.zip';size=src.stat().st_size
    if case=='insufficient':
        stream=io.BytesIO(b'not enough')
        stream.headers={'Content-Length':str(shutil.disk_usage(root).total+1)}
        try:receive(stream,target)
        except ValueError as ex:
            check(str(ex)=='insufficient space' and stream.tell()==0,'空间前置条件')
            return 32
    if case=='exit':
        with target.open('xb') as out,src.open('rb') as source:
            out.write(source.read(137));out.flush();os.fsync(out.fileno())
        os._exit(33)
    if case=='limit':
        signal.signal(signal.SIGXFSZ,signal.SIG_IGN)
        resource.setrlimit(resource.RLIMIT_FSIZE,(1024,1024))
        try:
            with src.open('rb') as f:
                f.headers={'Content-Length':str(size)}
                receive(f,target)
        except OSError as e:
            check(e.errno==errno.EFBIG,'内核限制')
            return 34
    if case=='restore':
        with src.open('rb') as f:
            f.headers={'Content-Length':str(size)}
            r=receive(f,target)
        check(r['bytes']==size and r['sha256']==meta['hash'],'恢复回执')
        validate(target,meta['fields'],meta['hash'])
        guard(target)
        check(not (root/'candidate.zip').exists(),'禁止覆盖')
        target.rename(root/'candidate.zip');return 0
    raise ValueError('未检测异常')
def trial(case,root):
    dest=root/'candidate.partial'
    profile='(version 1) (allow default) (deny network*)'
    if case=='write_denied':profile+=' (deny file-write* (subpath (param "TEST")))'
    if case=='detached':profile+=' (deny file-read-metadata (literal (param "VOL")))'
    cmd=['/usr/bin/sandbox-exec','-D','TEST='+str(root),'-D','VOL='+str(volume.MOUNT),'-p',profile,sys.executable,'-B']
    if case=='detached':
        cmd.extend([str(Path(volume.__file__).resolve()),'--output',str(dest),'--','/usr/bin/true'])
    else:cmd.extend([str(SCRIPT),case,str(root)])
    run=subprocess.run(cmd,capture_output=True,text=True)
    check(run.returncode=={'detached':2,'write_denied':31,'insufficient':32,'exit':33,'limit':34,'restore':0}[case],
        case+' '+str(run.returncode)+' '+run.stderr[-600:])
    if case=='detached':check('Required external volume is not available' in run.stderr,'卷错误')
    return run.returncode
def run():
    guard(OUT,5<<30);OUT.mkdir(exist_ok=True,parents=True)
    check(sha(FAULTS)=='fa3c1f735f3704f2459bd590a447e2d8ca888d2db54a3b41c69bf6e2a083cf6c' and
       sha(VERIFICATION)=='c9962c826b4d553131ee6eff898babc2062e13c020ad7ed57ada61f56191b3ea' and
       all(sha(PLAN)==read(p)['plan'] for p in (FAULTS,VERIFICATION)),'前件')
    sources=acquisition()['tables'];inventory=read(SNAP)
    cfg=dict(policy=POLICY,program=sha(SCRIPT),version=RULE,snapshot=V,plan=sha(PLAN),inputs=sources,
        guard=sha(Path(volume.__file__)),reader=sha(SCRIPT.with_name('acquire.py')),offline=sha(FAULTS),logical=sha(VERIFICATION),eligible=False)
    key=save_new(SCOPE,cfg)
    src=Path(inventory['descriptions']['path']);digest=sources['descriptions']['sha256']
    check(sha(src)==digest,'原件')
    with tempfile.TemporaryDirectory(dir=OUT) as tmp:
        root=Path(tmp);backup=root/'backup.zip';shutil.copyfile(src,backup)
        partial=root/'candidate.partial';finished=root/'candidate.zip';pin=root/'checkpoint.json'
        fields=inventory['descriptions']['fields']
        checkpoint=save_new(pin,dict(table='descriptions',hash=digest,fields=fields,binding=key,eligible=False))
        check(backup.stat().st_ino!=src.stat().st_ino and sha(backup)==digest and backup.stat().st_size>1024,'原件副本')
        results={}
        for case in ('detached','write_denied','insufficient','exit','limit','restore'):
            status=trial(case,root)
            check(sha(pin)==checkpoint and sha(src)==sha(backup)==digest,'原件或断点变化')
            check(finished.exists()==(case=='restore'),'提前提交')
            size=partial.stat().st_size if partial.exists() else 0
            if case in ('exit','limit'):
                check(0<size<=1024 and size==(137 if case=='exit' else 1024),'断点大小')
                try:validate(partial,fields,digest)
                except ValueError as e:check(str(e)=='hash mismatch','错误原因')
                else:raise AssertionError('半成品错误放行')
                partial.rename(root/(case+'.rejected'))
            else:check(not partial.exists(),'未预期写入')
            results[case]=dict(exit=status,partial=size,committed=finished.exists(),checkpoint=sha(pin))
        check(sha(finished)==digest and validate(finished,fields,digest)==validate(src,fields,digest),'读取恢复件')
        broken=root/'corrupt.zip';bad=bytearray(finished.read_bytes());bad[len(bad)//2]^=1;broken.write_bytes(bad)
        try:validate(broken,fields,digest)
        except ValueError as e:check(str(e)=='hash mismatch','同长破坏')
        else:raise AssertionError('损坏误放行')
        check(sha(finished)==digest and sha(broken)!=digest and finished.stat().st_size==broken.stat().st_size,'副本隔离')
    table_checks={}
    for k,it in inventory.items():
        f=Path(it['path']);row=sources[k];meta=read(f.with_suffix('.json'))
        v=validate(f,it['fields'],row['sha256'])
        check(v=={a:meta[a] for a in v} and row['bytes']==f.stat().st_size,'原件恢复验证')
        table_checks[k]=v
    check(len(table_checks)==14 and sources==acquisition()['tables'],'覆盖')
    doc=dict(scope=key,tests=results,full=table_checks,hash=digest,eligible=False)
    print(save_new(PROOF,doc),{k:v['exit'] for k,v in results.items()});check(read(PROOF)==doc,'回读')
if __name__=='__main__':
    if len(sys.argv)==3:sys.exit(child(sys.argv[1],Path(sys.argv[2])))
    check(len(sys.argv)==1,'参数')
    with external_output_lock(M/'离线重建.lock'):run()
