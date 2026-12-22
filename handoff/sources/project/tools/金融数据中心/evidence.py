"""Register byte-verified evidence without mutating previous receipts or job rows."""
from center import M, V, read, write, sha, check, guard, external_output_lock, now
from governance import DB, PLAN, RULE, SNAP
from pathlib import Path
import json, sqlite3

def acquisition():
    guard(PLAN)
    with sqlite3.connect(DB.as_uri()+'?mode=ro', uri=True) as db:
        plan=read(PLAN)
        check(db.execute('select snapshot,binding from governance where version=?',(RULE,)).fetchone()==
              (V,json.dumps(plan,sort_keys=True)),'frozen governance version')
        check(plan['binding']['inventory']==sha(SNAP),'inventory changed')
        refs=db.execute("""select evidence from work_units where version=? and id in ('A01','A02','A03','A04')
            and state='VERIFIED'""",(RULE,)).fetchall()
    check(len(refs)==4 and len(set(refs))==1,'acquisition evidence missing')
    ref=json.loads(refs[0][0])
    receipt=Path(ref['path'])
    check(sha(receipt)==ref['sha256'],'acquisition evidence changed')
    acquisition=read(receipt)
    check(acquisition['snapshot']==V and acquisition['plan']==sha(PLAN) and
          set(acquisition['tables'])==set(read(SNAP)),'acquisition binding')
    return acquisition

def save_new(path, data):
    if not path.exists():
        write(path,data)
    check(read(path)==data,'receipt differs: '+path.name)
    return sha(path)

def commit(entries):
    # No automatic replacement of verified evidence or downgrade of a newer review.
    with external_output_lock(M/'中心.lock'), sqlite3.connect(DB) as db:
        db.execute('pragma foreign_keys=on')
        db.execute('begin immediate')
        pointers={}
        for unit,(state,path) in entries.items():
            guard(path)
            digest=sha(path)
            data=read(path)
            check(data['plan']==sha(PLAN) and data['snapshot']==V and data['version']==RULE,'wrong evidence version')
            check(data['states'].get(unit)==state,'evidence outcome mismatch')
            pointer=json.dumps(dict(path=str(path),sha256=digest),ensure_ascii=False)
            pointers[unit]=(state,pointer)
            db.execute('insert or ignore into evidence_files values(?,?,?,?,?)',(RULE,unit,str(path),digest,now()))
            result=db.execute("""update work_units set state=?,evidence=? where version=? and id=?
                and (state='PENDING' or (state=? and evidence=?))""",(state,pointer,RULE,unit,state,pointer))
            check(result.rowcount==1,'unknown task or different evidence: '+unit)
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as db:
        for unit,expected in pointers.items():
            check(db.execute('select state,evidence from work_units where version=? and id=?',(RULE,unit)).fetchone()==expected,unit+' readback')
