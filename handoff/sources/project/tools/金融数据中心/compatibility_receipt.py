"""Register only A11 after exact comparison in the isolated runtime, retaining the old receipt."""
import json,sqlite3,argparse
from pathlib import Path
from center import O,M,V,guard,sha,check,read,now,external_output_lock
from governance import RULE,PLAN,WORK,DB,CONFIG
from compatibility_check import PROOF,SCRIPT as VERIFIER,PRIOR
from compatibility_rebuild import REPORT,SCOPE,OUT as BUILD,POLICY,scope
from evidence import save_new
SCRIPT=Path(__file__)
OUT=WORK/'独立环境兼容性验收'/sha(SCRIPT)[:16]
RECEIPT=OUT/'A11.json'
OLD=O/'06_版本与恢复/程序存档/env-5874bda69b2131dff76223f679ce48667c4b9c779d4c096636124a27eb66fb36/程序恢复.json'
def prepare():
    guard(OUT,3<<30);v=read(PROOF);report=read(REPORT)
    check(sha(PROOF)=='c9962c826b4d553131ee6eff898babc2062e13c020ad7ed57ada61f56191b3ea' and
      sha(VERIFIER)==v['program'] and v['source']==sha(REPORT) and v['scope']==report['binding']==sha(SCOPE)
      and read(SCOPE)==scope() and sha(PRIOR)==v['prior'] and v['plan']==sha(PLAN) and v['snapshot']==V and v['version']==RULE,'验收关联')
    fields=read(SCOPE)['pins'];details=v['details']
    check(set(details)==set(report['files']) and len(details)==14 and v['rows']==205208582 and not v['eligible'] and v['tests']==13
       and sum(d['groups'] for d in details.values())==336 and sum(d['keys'] for d in details.values())==56,'环境覆盖')
    for k,d in details.items():
        p=BUILD/(k+'.json')
        check(sha(p)==d['source']==report['files'][k],'表来源')
        for path,x in read(p)['result'].items():
            check(x['reference_only']==x['recovered_only']==0 and sha(Path(path))==fields.pop(path)==x['input'],'原件与差异')
    check(not fields and sha(OLD)=='2f0473f600477c7262364e51124c36b28f4d10db273e39a1943cdd2375bf2851'
       and read(OLD)['states']['A11']=='PARTIAL' and sha(CONFIG)==read(PLAN)['artifacts'][CONFIG.name],'旧回执')
    return dict(policy=POLICY,program=sha(SCRIPT),version=RULE,plan=sha(PLAN),snapshot=V,scope=sha(SCOPE),data=sha(REPORT),
        source=sha(PROOF),tests=v['tests'],spec=read(CONFIG)['rules']['A11'],prior=dict(path=str(OLD),sha256=sha(OLD)),states={'A11':'VERIFIED'},
        tables=14,rows=v['rows'],partitions=255,lookup=56,groups=336,eligible=False,
        limits='同机独立虚拟环境和独立程序包，对冻结快照的逻辑内容、版本和查询。未验证其他操作系统、异机恢复、独立介质、数据业务正确性或许可。')
def change(db,data,ptr,apply):
    state,raw,spec=db.execute("select state,evidence,spec from work_units where version=? and id='A11' and parent='A'",(RULE,)).fetchone()
    def exists(r):
        return db.execute("select count(*) from evidence_files where version=? and kind='A11' and path=? and digest=?",
           (RULE,r['path'],r['sha256'])).fetchone()==(1,)
    check(json.loads(spec)==data['spec'] and exists(data['prior']),'规格或旧登记')
    if state=='VERIFIED':
        check(json.loads(raw)==ptr and exists(ptr),'与已有回执冲突')
        return
    check(state=='PARTIAL' and json.loads(raw)==data['prior'],'旧状态变化')
    if apply:
        db.execute("insert into evidence_files values(?,'A11',?,?,?)",(RULE,ptr['path'],ptr['sha256'],now()))
        result=db.execute("""update work_units set state='VERIFIED', evidence=? where id='A11' and version=?
             and parent='A' and state='PARTIAL' and evidence=?""",(json.dumps(ptr,ensure_ascii=False),RULE,raw))
        check(result.rowcount==1,'并发更新')
def run(apply):
    doc=prepare();OUT.mkdir(exist_ok=True,parents=True)
    ptr=dict(path=str(RECEIPT),sha256=save_new(RECEIPT,doc))
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as src,sqlite3.connect(':memory:') as trial:
        src.backup(trial)
        trial.execute("savepoint test")
        trial.execute("update work_units set state='PARTIAL',evidence='{}' where id='A11' and version=?",(RULE,))
        try:change(trial,doc,ptr,True)
        except ValueError as e:check(str(e)=='旧状态变化','回退异常')
        else:raise AssertionError('未拒绝漂移')
        trial.execute("rollback to test")
        change(trial,doc,ptr,True);change(trial,doc,ptr,True)
        check(trial.execute("select count(*) from evidence_files where kind='A11' and version=?",(RULE,)).fetchone()==(2,),'幂等')
    if apply:
        guard(DB,3<<30)
        with sqlite3.connect(DB) as db:
            db.execute('pragma foreign_keys=on');db.execute('begin immediate')
            check(sha(RECEIPT)==ptr['sha256'] and sha(PROOF)==doc['source'] and sha(PLAN)==doc['plan'],'写前回读')
            change(db,doc,ptr,True)
            check(db.execute('pragma integrity_check').fetchall()==[('ok',)] and not db.execute('pragma foreign_key_check').fetchall(),'完整性')
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as db:
        change(db,doc,ptr,False)
        state=db.execute("select state from work_units where version=? and id='A11'",(RULE,)).fetchone()[0]
        if apply:check(state=='VERIFIED','未登记')
        print(ptr,state)
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--register',action='store_true')
    with external_output_lock(M/'中心.lock'):run(p.parse_args().register)
