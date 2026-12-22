"""A09: reconcile the prior and offline receipts. Only --register can advance the frozen task."""
import argparse,json,sqlite3
from pathlib import Path
from center import M,V,guard,sha,check,read,now,external_output_lock
from governance import RULE,PLAN,DB,CONFIG,bind
from evidence import save_new
from offline_acceptance import OUT,REPORT,PINS,BASE,Q01,SCRIPT as REVIEW
from offline_rebuild import launch
from verify_quote_receipts import registry
SCRIPT=Path(__file__)
RECEIPT=OUT/('A09-'+sha(SCRIPT)[:16]+'.json')
EXPECTED='caed8aaf2cc6db2f222043386b5c160e6f1d319655eee8573d0b318cb31d4e94'

def prepare():
    guard(OUT,3<<30)
    check(sha(REPORT)==EXPECTED and read(PLAN)['binding']==bind() and sha(CONFIG)==read(PLAN)['artifacts'][CONFIG.name],'版本')
    v=read(REPORT);s=v['stats'];original=read(BASE);q=read(Q01)
    check((v['snapshot'],v['plan'],v['version'],v['program'])==(V,sha(PLAN),RULE,sha(REVIEW)) and
       v['network']=='DENIED' and not v['eligible'] and v['applied']==0 and len(v['policy'])==16,'复验元数据')
    check(all(v['sources'][str(p)]==h for p,h in PINS.items()) and
          all(sha(Path(p))==h for p,h in v['sources'].items()),'复验证据变化')
    check(original['states']=={'A09':'PARTIAL'} and original['network']=='DENIED' and
          s['differences']==0 and s['partitions']==read(PLAN)['partitions']==len(original['files'])==255 and
          s['rows']==original['rows']==q['rows']==205208582 and s['tables']==len(q['tables'])==14,'原件覆盖')
    check(s['fields']==sum(s['quality_labels'].values())==2199403963 and s['sparse']==13346515 and
          s['identity_tables']==12 and s['history_intervals']==53898 and
          s['proposals']==dict(keys=40,fields=105,days=4,applied=0),'质量、身份与更正')
    ref=dict(path=str(BASE),sha256=PINS[BASE])
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as db:
        tasks=db.execute("select id,state,evidence from work_units where parent='Q01' and version=?",(RULE,)).fetchall()
        check(len(tasks)==255 and {k for k,state,p in tasks if state=='VERIFIED' and
           json.loads(p)==dict(path=str(Q01),sha256=PINS[Q01])}==set(q['cases']),'Q01 交叉索引')
        b07,=db.execute("select evidence from work_units where id='B07' and version=?",(RULE,)).fetchone()
        proof=json.loads(b07)
        check(proof['sha256']==sha(Path(proof['path']))==read(next(p for p in PINS if p.name=='恢复复核.json'))['source'],'质量版本')
    return dict(plan=v['plan'],snapshot=V,version=RULE,program=sha(SCRIPT),policy=v['policy'],stats=s,
       prior=ref,spec=read(CONFIG)['rules']['A09'],states={'A09':'VERIFIED'},proof=str(REPORT),source=EXPECTED,
       eligible=False,applied=0,limits=['只验证本快照在同一物理盘的断网重建。新快照、B07 或更正变化须重新核验。',
       '质量状态按原样还原，包含未核及冲突。更正仅试用后回退。未验证许可、独立介质、正式发布或任何用途。'])

def register(db,doc,ptr,apply):
    state,raw,spec=db.execute("select state,evidence,spec from work_units where version=? and id='A09' and parent='A'",(RULE,)).fetchone()
    recorded=set(db.execute("select path,digest from evidence_files where version=? and kind='A09'",(RULE,)).fetchall())
    old=doc['prior']
    prior={(old['path'],old['sha256'])}
    check(json.loads(spec)==doc['spec'] and prior<=recorded,'规格或旧回执')
    if state=='VERIFIED':
        check(json.loads(raw)==ptr and recorded==prior|{(ptr['path'],ptr['sha256'])},'已登记回执变化')
        return
    check(state=='PARTIAL' and json.loads(raw)==old and prior==recorded,'旧状态变化')
    if apply:
        db.execute("insert into evidence_files values(?,'A09',?,?,?)",(RULE,ptr['path'],ptr['sha256'],now()))
        result=db.execute("""update work_units set state='VERIFIED',evidence=? where version=? and id='A09'
            and parent='A' and state='PARTIAL' and evidence=?""",(json.dumps(ptr,ensure_ascii=False),RULE,raw))
        check(result.rowcount==1,'并发写入')

def run(apply):
    registry()
    doc=prepare()
    ptr=dict(path=str(RECEIPT),sha256=save_new(RECEIPT,doc))
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as src,sqlite3.connect(':memory:') as trial:
        src.backup(trial)
        trial.execute('savepoint test')
        trial.execute("update work_units set evidence='{}' where version=? and id='A09'",(RULE,))
        try:register(trial,doc,ptr,True)
        except ValueError as err:check(str(err) in ('旧状态变化','已登记回执变化'),'漂移反例')
        else:raise AssertionError('未拒绝漂移')
        trial.execute('rollback to test')
        register(trial,doc,ptr,True);register(trial,doc,ptr,True)
        check(trial.execute("select count(*) from evidence_files where kind='A09' and version=?",(RULE,)).fetchone()==(2,),'重入')
    if apply:
        guard(DB,3<<30)
        with sqlite3.connect(DB) as db:
            db.execute('pragma foreign_keys=on');db.execute('begin immediate')
            check(sha(RECEIPT)==ptr['sha256'] and sha(REPORT)==EXPECTED and sha(PLAN)==doc['plan'],'写前复验')
            register(db,doc,ptr,True)
            check(db.execute('pragma integrity_check').fetchall()==[('ok',)] and not db.execute('pragma foreign_key_check').fetchall(),'完整性')
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as db:
        register(db,doc,ptr,False)
        state=db.execute("select state from work_units where version=? and id='A09'",(RULE,)).fetchone()[0]
        if apply:check(state=='VERIFIED','未登记')
    print('A09',state,ptr,registry()[0]['linked'])

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--register',action='store_true')
    args=parser.parse_args()
    guard(OUT,4<<30)
    launch(REVIEW.name)
    with external_output_lock(M/'中心.lock'):run(args.register)
