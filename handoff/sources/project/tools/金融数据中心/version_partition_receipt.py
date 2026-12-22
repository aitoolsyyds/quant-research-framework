"""Register only completed Q20 no-change checks. Retain all prior evidence pointers."""
import json,sqlite3,sys
from pathlib import Path
from center import M,V,guard,sha,read,check,external_output_lock,now
from governance import PLAN,RULE,DB,WORK
from evidence import save_new
from version_stream_check import OUT as RAW,scope
from version_identity_check import SCRIPT as AUDIT,PROOF,POLICY
from version_delta import OUT as DELTA
SCRIPT=Path(__file__)
OUT=WORK/'版本分区验收'/sha(SCRIPT)[:16]
RECEIPT=OUT/'无变化分区.json'
def prepare():
    guard(OUT,3<<30)
    config=scope()
    check(read(RAW/'范围.json')==config and sha(RAW/'范围.json')==read(RAW/'汇总.json')['binding'],'范围')
    proof=read(PROOF)
    check(sha(PROOF)=='57ebc2c9edf2425f0c398393b84677c28bd577465321be8fd4c4515b5a666a72' and
        sha(AUDIT)==proof['program'] and sha(RAW/'汇总.json')==proof['source'] and proof['tests']==8,'独立实现')
    tasks=config['unchanged']
    check(proof['states']=={j['id']:'VERIFIED' for j in tasks} and len(tasks)==3 and not proof['eligible'],'候选范围')
    for ref in proof['masters'].values():check(sha(Path(ref['path']))==ref['digest'],'证券主档')
    old={}
    for t,record in proof['tables'].items():
        report=RAW/(t+'.json')
        check(sha(report)==record['archive'],'数据摘要')
        for ref in read(report)['archives'].values():check(sha(Path(ref['path']))==ref['digest'],'源包')
        for j in tasks:
            if j['dataset']!=t:continue
            k=j['id']
            item=record['blocks'][k]
            p=DELTA/t/'历史对账.json'
            check(j['parent']=='Q20' and item['rows']>0 and item['input']==j['expected_sha256']==sha(Path(j['input']))
                and item['prior']==sha(p) and read(p)['states'][k]=='PARTIAL','证据')
            old[k]=dict(path=str(p),sha256=sha(p))
    check(old.keys()==proof['states'].keys(),'替换范围')
    return dict(version=RULE,snapshot=V,plan=sha(PLAN),program=sha(SCRIPT),policy=POLICY,prior=old,states=proof['states'],
        tasks=tasks,source=sha(PROOF),review=str(PROOF),scope=sha(RAW/'范围.json'),limits=proof['limits'],eligible=False,corrected=0)
def apply(db,doc,pointer,write):
    for spec in doc['tasks']:
        k=spec['id']
        state,evidence,detail=db.execute("select state,evidence,spec from work_units where version=? and parent='Q20' and id=?",(RULE,k)).fetchone()
        check(spec==json.loads(detail),'任务绑定')
        before=doc['prior'][k]
        def exists(ref):
            return db.execute('select count(*) from evidence_files where version=? and kind=? and path=? and digest=?',
                (RULE,k,ref['path'],ref['sha256'])).fetchone()==(1,)
        check(exists(before),'旧回执未登记')
        if state=='VERIFIED':
            check(json.loads(evidence)==pointer and exists(pointer),'更新版本冲突')
            continue
        check(state=='PARTIAL' and json.loads(evidence)==before,'部分证据已变')
        if write:
            db.execute('insert into evidence_files values(?,?,?,?,?)',(RULE,k,pointer['path'],pointer['sha256'],now()))
            n=db.execute("""update work_units set state='VERIFIED',evidence=? where version=? and id=? and state='PARTIAL' and evidence=?""",
                    (json.dumps(pointer,ensure_ascii=False),RULE,k,evidence))
            check(n.rowcount==1,'状态竞争')
def simulate(doc,ptr):
    with sqlite3.connect(':memory:') as db:
        db.execute('create table work_units(version,id,parent,state,evidence,spec)')
        db.execute('create table evidence_files(version,kind,path,digest,created)')
        for j in doc['tasks']:
            k=j['id'];ref=doc['prior'][k]
            db.execute("insert into work_units values(?,?,'Q20','PARTIAL',?,?)",(RULE,k,json.dumps(ref),json.dumps(j)))
            db.execute('insert into evidence_files values(?,?,?,?,?)',(RULE,k,ref['path'],ref['sha256'],now()))
        db.commit()
        db.execute('savepoint trial')
        db.execute("update work_units set evidence='{}' where id=?",(doc['tasks'][-1]['id'],))
        try:apply(db,doc,ptr,True)
        except ValueError as e:check('部分证据已变' in str(e),'异常来源')
        else:raise AssertionError('未拒绝漂移')
        db.execute('rollback to trial')
        check(db.execute("select count(*) from work_units where state='PARTIAL'").fetchone()==(3,),'事务恢复')
        apply(db,doc,ptr,True);apply(db,doc,ptr,True)
        check(db.execute("select count(*) from evidence_files").fetchone()==(6,),'旧回执与幂等')
def run(register):
    doc=prepare()
    OUT.mkdir(exist_ok=True,parents=True)
    ref=dict(path=str(RECEIPT),sha256=save_new(RECEIPT,doc))
    simulate(doc,ref)
    if register:
        guard(DB,3<<30)
        with sqlite3.connect(DB) as db:
            db.execute('pragma foreign_keys=on')
            db.execute('begin immediate')
            check(sha(RECEIPT)==ref['sha256'] and doc['source']==sha(PROOF) and doc['plan']==sha(PLAN),'写前漂移')
            apply(db,doc,ref,True)
            check(db.execute('pragma integrity_check').fetchall()==[('ok',)] and not db.execute('pragma foreign_key_check').fetchall(),'完整性')
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as db:
        apply(db,doc,ref,False)
        rows=db.execute("select id from work_units where version=? and parent='Q20' and state='VERIFIED'",(RULE,)).fetchall()
        if register:check(doc['states'].keys()<={x[0] for x in rows},'读回')
        print(ref,len(rows),'Q20')
if __name__=='__main__':
    check(sys.argv[1:] in ([],['--register']),'参数')
    with external_output_lock(M/'中心.lock'):run('--register' in sys.argv)
