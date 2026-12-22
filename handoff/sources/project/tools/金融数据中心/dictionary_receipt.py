"""B01 covers dictionary completeness only. Keep the original A06/B01 evidence immutable."""
import json,sqlite3,argparse
from pathlib import Path
from center import M,V,guard,sha,check,read,now,external_output_lock
from governance import RULE,PLAN,WORK,DB,CONFIG
from dictionary_index import SCOPE,BOOK,GAPS,OLD,POLICY,inputs,lookup
from dictionary_check import PROOF,SCRIPT as VERIFIER
from evidence import save_new
SCRIPT=Path(__file__)
OUT=WORK/'全量字段登记验收'/sha(SCRIPT)[:16]
RECEIPT=OUT/'B01.json'
def prepare():
    guard(OUT,3<<30);v=read(PROOF)
    check(sha(PROOF)=='cf6dcd449e9f1b6a87b89983f77d59a09893c1f4091a69ecef650c89f7f8e09e'
      and sha(VERIFIER)==v['program'] and v['scope']==sha(SCOPE) and read(SCOPE)==inputs()
      and v['dictionary']==sha(BOOK) and v['gaps']==sha(GAPS) and v['plan']==sha(PLAN) and v['snapshot']==V and v['version']==RULE,'复核关联')
    check((v['tables'],v['fields'],v['codes'],v['jobs'],v['tests'],v['eligible'])==(14,303,82,2752,14,False)
       and read(OLD)['states']['B01']=='PARTIAL' and sha(CONFIG)==read(PLAN)['artifacts'][CONFIG.name],'范围')
    for k in ('descriptions.title','fundamentals.gp','stocks.close','funds.close','insiders.transactionvalue','sp500.ticker'):
        check(lookup(k)==read(BOOK)['fields'][k],'精确查找')
    for k in ('close','fundamentals.unknown','fundamentals.GP'):
        try:lookup(k)
        except ValueError as e:check('字段名' in str(e),'拒绝原因')
        else:raise AssertionError(k)
    return dict(policy=POLICY,program=sha(SCRIPT),version=RULE,plan=sha(PLAN),snapshot=V,scope=sha(SCOPE),
        source=sha(PROOF),spec=read(CONFIG)['rules']['B01'],prior=dict(path=str(OLD),sha256=sha(OLD)),states={'B01':'VERIFIED'},
        dictionary=dict(path=str(BOOK),sha256=sha(BOOK)),gaps=dict(path=str(GAPS),sha256=sha(GAPS)),
        tables=14,fields=303,codes=82,jobs=2752,tests=14,lookups=9,eligible=False,
        limits='仅登记完整、未核定义逐项列出并保留对应规则。303 项业务核验未据此放行。6 项仅有标题，单位、真实精度、历史可用性及业务规则按 B02–B07 和 Q 分别核验。')
def change(db,data,ptr,apply):
    state,raw,spec=db.execute("select state,evidence,spec from work_units where version=? and id='B01' and parent='B'",(RULE,)).fetchone()
    def exists(r):
        return db.execute("select count(*) from evidence_files where version=? and kind='B01' and path=? and digest=?",
           (RULE,r['path'],r['sha256'])).fetchone()==(1,)
    check(json.loads(spec)==data['spec'] and exists(data['prior']),'规格或旧登记')
    if state=='VERIFIED':
        check(json.loads(raw)==ptr and exists(ptr),'与已有回执冲突')
        return
    check(state=='PARTIAL' and json.loads(raw)==data['prior'],'旧状态变化')
    if apply:
        db.execute("insert into evidence_files values(?,'B01',?,?,?)",(RULE,ptr['path'],ptr['sha256'],now()))
        result=db.execute("""update work_units set state='VERIFIED', evidence=? where id='B01' and version=?
             and parent='B' and state='PARTIAL' and evidence=?""",(json.dumps(ptr,ensure_ascii=False),RULE,raw))
        check(result.rowcount==1,'并发更新')
def run(apply):
    doc=prepare();OUT.mkdir(exist_ok=True,parents=True)
    ptr=dict(path=str(RECEIPT),sha256=save_new(RECEIPT,doc))
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as src,sqlite3.connect(':memory:') as trial:
        src.backup(trial)
        trial.execute("savepoint test")
        trial.execute("update work_units set state='PARTIAL',evidence='{}' where id='B01' and version=?",(RULE,))
        try:change(trial,doc,ptr,True)
        except ValueError as e:check(str(e)=='旧状态变化','回退异常')
        else:raise AssertionError('未拒绝漂移')
        trial.execute("rollback to test")
        change(trial,doc,ptr,True);change(trial,doc,ptr,True)
        check(trial.execute("select count(*) from evidence_files where kind='B01' and version=?",(RULE,)).fetchone()==(2,),'幂等')
    if apply:
        guard(DB,3<<30)
        with sqlite3.connect(DB) as db:
            db.execute('pragma foreign_keys=on');db.execute('begin immediate')
            check(sha(RECEIPT)==ptr['sha256'] and sha(PROOF)==doc['source'] and sha(PLAN)==doc['plan'],'写前回读')
            change(db,doc,ptr,True)
            check(db.execute('pragma integrity_check').fetchall()==[('ok',)] and not db.execute('pragma foreign_key_check').fetchall(),'完整性')
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as db:
        change(db,doc,ptr,False)
        state=db.execute("select state from work_units where version=? and id='B01'",(RULE,)).fetchone()[0]
        if apply:check(state=='VERIFIED','未登记')
        print(ptr,state)
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--register',action='store_true')
    with external_output_lock(M/'中心.lock'):run(p.parse_args().register)
