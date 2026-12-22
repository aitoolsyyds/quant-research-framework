"""Independently verify recovery evidence and exercise storage errors in an offline scratch area."""
import errno, hashlib, os, subprocess, sys, tempfile, zipfile
from pathlib import Path
from unittest.mock import patch
from center import M,V,guard,sha,check,read,external_output_lock
from governance import RULE,PLAN,WORK,SNAP
from evidence import save_new,acquisition
from recovery_faults import PROOF as REPORT,SCOPE,FAULTS,VERIFICATION,SCRIPT as TEST,volume
from offline_search_faults import restore,SCRIPT as RESTORER
from offline_rebuild import assert_offline
SCRIPT=Path(__file__).resolve()
OUT=WORK/'故障恢复独立复核'/sha(SCRIPT)[:16]
PROOF=OUT/'恢复复核.json'
def trial(src,digest,code):
    with tempfile.TemporaryDirectory(dir=OUT) as tmp:
        root=Path(tmp);backup=root/'source.zip';target=root/'result.zip'
        raw=src.read_bytes();backup.write_bytes(raw)
        target.write_bytes(raw[:-1]+bytes([raw[-1]^1]))
        before=target.read_bytes()
        def fail(a,b):
            b.write(a.read(211));b.flush();os.fsync(b.fileno())
            raise OSError(code,os.strerror(code))
        with patch('offline_search_faults.shutil.copyfileobj',fail):
            try:restore(root,target,backup,digest)
            except OSError as exc:check(exc.errno==code,'错误类型')
            else:raise AssertionError('写入中断误放行')
        check(target.read_bytes()==before and (root/'recover.part').read_bytes()==raw[:211],'提前提交')
        check(backup.read_bytes()==src.read_bytes()==raw and restore(root,target,backup,digest)=='RESTORED','恢复失败')
        check((root/'interrupted').read_bytes()==raw[:211] and (root/'bad').read_bytes()==before,'隔离')
        check(restore(root,target,backup,digest)=='REUSED' and target.read_bytes()==raw and
              hashlib.sha256(raw).hexdigest()==digest,'重复恢复')
        with zipfile.ZipFile(target) as z:
            check(z.testzip() is None and len(z.namelist())==1,'恢复后完整性')
        return dict(error=code,partial=211,isolated=True,repeated=True,final=digest)
def audit():
    assert_offline()
    guard(OUT,3<<30)
    report=read(REPORT);cfg=read(SCOPE);previous=read(FAULTS)
    check(sha(REPORT)=='c35e4d0d5da52be7a8b2055f3a6d38af3015687c4f4b75ccad0c3e23b89a4194'
      and report['scope']==sha(SCOPE) and sha(TEST)==cfg['program'] and sha(RESTORER)==previous['program']
      and sha(FAULTS)==cfg['offline'] and sha(VERIFICATION)==cfg['logical']
      and cfg['plan']==previous['plan']==sha(PLAN) and cfg['guard']==sha(Path(volume.__file__))
      and cfg['reader']==sha(TEST.with_name('acquire.py')) and not any(o['eligible'] for o in (report,cfg,previous)),'来源')
    expected={'detached':(2,0,False),'write_denied':(31,0,False),'insufficient':(32,0,False),
              'exit':(33,137,False),'limit':(34,1024,False),'restore':(0,0,True)}
    check({k:(v['exit'],v['partial'],v['committed']) for k,v in report['tests'].items()}==expected
       and len({v['checkpoint'] for v in report['tests'].values()})==1,'受控故障')
    check({c['table']:c['restored_rows'] for c in previous['cases']}=={'stocks':7890,'descriptions':385}
       and all(c['refused_invalid_backup'] and c['missing_query_denied'] and c['digest']!=c['damaged']
         and c['exit']==29 and c['interrupted_bytes']==63 and c['second_action']=='REUSED' for c in previous['cases']),'查询验证')
    catalog=read(SNAP);sources=acquisition()['tables']
    check(set(report['full'])==set(catalog)==set(sources) and sources==cfg['inputs'] and len(catalog)==14,'覆盖')
    for k,t in catalog.items():
        src=Path(t['path'])
        with src.open('rb') as f:
            h=hashlib.sha256()
            for b in iter(lambda:f.read(4<<20),b''):h.update(b)
        check(h.hexdigest()==sources[k]['sha256'] and src.stat().st_size==sources[k]['bytes'],'原始包')
        with zipfile.ZipFile(src) as z:
            info,=z.infolist()
            check(report['full'][k]==dict(member=info.filename,crc=info.CRC,expanded=info.file_size),'压缩成员')
    src=Path(catalog['descriptions']['path'])
    check(report['hash']==sources['descriptions']['sha256'],'小表')
    attempts=[trial(src,report['hash'],n) for n in (errno.ENOSPC,errno.ENODEV,errno.EIO)]
    doc=dict(program=sha(SCRIPT),plan=sha(PLAN),snapshot=V,version=RULE,source=sha(REPORT),scope=sha(SCOPE),
           offline=sha(FAULTS),tests=attempts,tables=len(sources),eligible=False)
    print(save_new(PROOF,doc),len(attempts));check(read(PROOF)==doc,'读回')
if __name__=='__main__':
    if sys.argv[1:]==['--isolated']:audit()
    else:
        check(len(sys.argv)==1,'参数')
        with external_output_lock(M/'离线重建.lock'):
            guard(OUT,3<<30);OUT.mkdir(parents=True,exist_ok=True)
            subprocess.run(['/usr/bin/sandbox-exec','-p','(version 1) (allow default) (deny network*)',
                            sys.executable,'-B',str(SCRIPT),'--isolated'],check=True)
