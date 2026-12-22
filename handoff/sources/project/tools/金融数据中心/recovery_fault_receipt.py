"""Register only A10 after exact comparison in the isolated runtime, retaining the old receipt."""
import json,sqlite3,argparse
from pathlib import Path
from center import O,M,V,guard,sha,check,read,now,external_output_lock
from governance import RULE,PLAN,WORK,DB,CONFIG
from recovery_faults_check import PROOF,SCRIPT as VERIFIER
from recovery_faults import PROOF as REPORT,SCOPE,POLICY,FAULTS,SCRIPT as TEST,volume
from evidence import save_new,acquisition
SCRIPT=Path(__file__)
OUT=WORK/'故障恢复验收'/sha(SCRIPT)[:16]
RECEIPT=OUT/'A10.json'
OLD=O/'06_版本与恢复/程序存档/env-5874bda69b2131dff76223f679ce48667c4b9c779d4c096636124a27eb66fb36/程序恢复.json'
def prepare():
    guard(OUT,3<<30);v=read(PROOF);report=read(REPORT);cfg=read(SCOPE)
    check(sha(PROOF)=='80634fc107c7032f9709ed4b17d57a430b78ec6860fbb6462523de5d5c051711'
      and sha(VERIFIER)==v['program'] and v['source']==sha(REPORT) and v['scope']==report['scope']==sha(SCOPE)
      and v['offline']==sha(FAULTS) and sha(TEST)==cfg['program'] and cfg['inputs']==acquisition()['tables']
      and cfg['guard']==sha(Path(volume.__file__)) and cfg['reader']==sha(TEST.with_name('acquire.py'))
      and v['plan']==sha(PLAN) and v['snapshot']==V and v['version']==RULE,'验收关联')
    check(len(v['tests'])==3 and len(report['tests'])==6 and not v['eligible'] and v['tables']==14,'故障覆盖')
    check(sha(OLD)=='2f0473f600477c7262364e51124c36b28f4d10db273e39a1943cdd2375bf2851'
       and read(OLD)['states']['A10']=='PARTIAL' and sha(CONFIG)==read(PLAN)['artifacts'][CONFIG.name],'旧回执')
    return dict(policy=POLICY,program=sha(SCRIPT),version=RULE,plan=sha(PLAN),snapshot=V,scope=sha(SCOPE),data=sha(REPORT),
        source=sha(PROOF),offline=sha(FAULTS),spec=read(CONFIG)['rules']['A10'],prior=dict(path=str(OLD),sha256=sha(OLD)),states={'A10':'VERIFIED'},
        tables=14,tests=report['tests'],injected=v['tests'],eligible=False,
        limits='受控故障演练，仅验证指定快照的程序拒绝、隔离和恢复。卷不可见与写入受限为子进程级，写入中的设备和空间错误为注入。未物理拔盘或填满磁盘，未验证异地介质、整库灾难恢复或业务使用。')
def change(db,data,ptr,apply):
    state,raw,spec=db.execute("select state,evidence,spec from work_units where version=? and id='A10' and parent='A'",(RULE,)).fetchone()
    def exists(r):
        return db.execute("select count(*) from evidence_files where version=? and kind='A10' and path=? and digest=?",
           (RULE,r['path'],r['sha256'])).fetchone()==(1,)
    check(json.loads(spec)==data['spec'] and exists(data['prior']),'规格或旧登记')
    if state=='VERIFIED':
        check(json.loads(raw)==ptr and exists(ptr),'与已有回执冲突')
        return
    check(state=='PARTIAL' and json.loads(raw)==data['prior'],'旧状态变化')
    if apply:
        db.execute("insert into evidence_files values(?,'A10',?,?,?)",(RULE,ptr['path'],ptr['sha256'],now()))
        result=db.execute("""update work_units set state='VERIFIED', evidence=? where id='A10' and version=?
             and parent='A' and state='PARTIAL' and evidence=?""",(json.dumps(ptr,ensure_ascii=False),RULE,raw))
        check(result.rowcount==1,'并发更新')
def run(apply):
    doc=prepare();OUT.mkdir(exist_ok=True,parents=True)
    ptr=dict(path=str(RECEIPT),sha256=save_new(RECEIPT,doc))
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as src,sqlite3.connect(':memory:') as trial:
        src.backup(trial)
        trial.execute("savepoint test")
        trial.execute("update work_units set state='PARTIAL',evidence='{}' where id='A10' and version=?",(RULE,))
        try:change(trial,doc,ptr,True)
        except ValueError as e:check(str(e)=='旧状态变化','回退异常')
        else:raise AssertionError('未拒绝漂移')
        trial.execute("rollback to test")
        change(trial,doc,ptr,True);change(trial,doc,ptr,True)
        check(trial.execute("select count(*) from evidence_files where kind='A10' and version=?",(RULE,)).fetchone()==(2,),'幂等')
    if apply:
        guard(DB,3<<30)
        with sqlite3.connect(DB) as db:
            db.execute('pragma foreign_keys=on');db.execute('begin immediate')
            check(sha(RECEIPT)==ptr['sha256'] and sha(PROOF)==doc['source'] and sha(PLAN)==doc['plan'],'写前回读')
            change(db,doc,ptr,True)
            check(db.execute('pragma integrity_check').fetchall()==[('ok',)] and not db.execute('pragma foreign_key_check').fetchall(),'完整性')
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as db:
        change(db,doc,ptr,False)
        state=db.execute("select state from work_units where version=? and id='A10'",(RULE,)).fetchone()[0]
        if apply:check(state=='VERIFIED','未登记')
        print(ptr,state)
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--register',action='store_true')
    with external_output_lock(M/'中心.lock'):run(p.parse_args().register)
