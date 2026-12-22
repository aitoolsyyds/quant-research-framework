"""Append independently verified V2.2 base evidence, without promotion of the old Q07 checks."""
import json,sqlite3,sys
from governance import DB,QUEUE
from center import now
from volume_modes import REPORT as MAIN,M,V,guard,sha,check,read,external_output_lock,PLAN,RULE,WORK,Path,save_new,MANUAL
from volume_modes_replay import REPORT as REPLAY,H
from volume_modes_scale import REPORT as SCALE
from volume_modes_windows import REPORT as WINDOWS,PROOF
from research_quality import VOLUME_SCALE,VOLUME_WINDOWS
SCRIPT=Path(__file__)
OUT=WORK/'V2.2基础验收/Q07'/sha(SCRIPT)[:16]
REPORT=OUT/'成交量与价格规则.json'
DOCS=[(MAIN,H),(REPLAY,PROOF),(SCALE,VOLUME_SCALE),(WINDOWS,VOLUME_WINDOWS)]
def prepare():
    guard(OUT,3<<30)
    refs={str(SCRIPT):sha(SCRIPT),str(QUEUE):read(PLAN)['artifacts'][QUEUE.name]}
    for path,h in DOCS:
        item=read(path)
        check(sha(path)==h and item['manual']==sha(MANUAL) and item['version']==RULE and item['snapshot']==V
             and item['plan']==sha(PLAN) and not item['applied'] and not item['eligible'],'结论边界')
        refs[str(path)]=h
        for k,v in item['source'].items():check(refs.setdefault(k,v)==v,'输入冲突')
        refs.update({str(path.parent/k):v for k,v in item.get('files',{}).items()})
    check(all(sha(Path(k))==v for k,v in refs.items()),'证据变化')
    parts={}
    for f in read(MAIN)['source']:
        if not f.endswith('/回执.json'):continue
        part=read(Path(f));s=part['stats']
        check(s['rows']==s['distinct_keys']>0 and s['hard_errors']==s['flags_mismatch']==0 and s['controls']==1
           and part['id'] not in parts,'数值与异常覆盖')
        parts[part['id']]=dict(path=f,sha256=refs[f],stats=s,base='VERIFIED',formal=False)
    check(len(parts)==read(REPLAY)['stats']['partitions']==60,'缺分区')
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as db:
        actual=db.execute("select id,state,spec,evidence from work_units where version=? and parent='Q07'",(RULE,)).fetchall()
    check(parts.keys()=={r[0] for r in actual},'冻结范围')
    for k,state,spec,e in actual:
        s=json.loads(spec);ptr=json.loads(e);p=Path(ptr['path']);src=read(p)
        check(state=='PARTIAL' and src['states'][k]==state and sha(p)==ptr['sha256'] and
           refs[s['input']]==s['expected_sha256'] and src['version']==RULE and src['snapshot']==V,'上次范围')
        y=Path(s['input']).parent.name[5:];f=p.parent/(y+'.json')
        check(src['byyear'][y]==sha(f) and read(f)['prior_diff']==read(f)['difference']==0,'原始重放')
        stats=read(f)['totals'];v=parts[k]['stats']
        check([stats[n] for n in ('rows','zero_volume','zero_moving','fractional_volume','subunit_volume')]==
              [v[n] for n in ('rows','zero','zero_moving','fractional','subunit')],'旧分区')
        refs[str(p)]=ptr['sha256'];refs[str(f)]=sha(f)
        parts[k]['previous']=ptr
    stats=dict(partitions=len(parts),rows=sum(d['stats']['rows'] for d in parts.values()),
       formal=0,corrected=0,unpublished=True)
    return dict(source=refs,plan=sha(PLAN),manual=sha(MANUAL),snapshot=V,version=RULE,execution='V2.2',
         scope='Q07 基础值域与异常分层，原件数值与标准分区一致。零量、异码及真实成交待查，保持原 Q07 部分核验。',
         partitions=parts,stats=stats,eligible=False,applied=False)
def link(db,record,h,write):
    rows=[]
    for k,v in record['partitions'].items():
        row=db.execute("select state,evidence from work_units where version=? and id=?",(RULE,k)).fetchone()
        check(row and row[0]=='PARTIAL' and json.loads(row[1])==v['previous'],'并发变化')
        tag='V2.2.BASE.'+k
        rows.append((RULE,tag,str(REPORT),h))
    if write:
        db.executemany('insert or ignore into evidence_files values(?,?,?,?,?)',[(*r,now()) for r in rows])
    observed=db.execute("select version,kind,path,digest from evidence_files where version=? and path=?",(RULE,str(REPORT))).fetchall()
    check(set(observed)==set(rows) and len(observed)==60,'基础任务回读')
def run(register):
    data=prepare()
    if register:
        guard(DB,3<<30)
        OUT.mkdir(exist_ok=True,parents=True)
        h=save_new(REPORT,data)
        with external_output_lock(M/'中心.lock'),sqlite3.connect(DB) as db:
            db.execute('pragma foreign_keys=on')
            db.execute('begin immediate')
            check(sha(REPORT)==h and sha(PLAN)==data['plan'],'绑定')
            link(db,data,h,True)
            n=db.total_changes
            link(db,data,h,True)
            check(n==db.total_changes and not db.execute('pragma foreign_key_check').fetchall() and
                db.execute('pragma integrity_check').fetchall()==[('ok',)],'重入')
    check(read(REPORT)==data,'证据读回')
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as db:link(db,data,sha(REPORT),False)
    print(REPORT,sha(REPORT),data['stats'])
if __name__=='__main__':
    check(sys.argv[1:] in ([],['--register']),'参数')
    with external_output_lock(M/'量价基础验收.lock'):run(bool(sys.argv[1:]))
