from pathlib import Path
from tempfile import TemporaryDirectory
from center import M,sha,guard,check,read,write,external_output_lock
from normalize import connect
from research_v31 import registry,register,TASKS
from research_gp_packages import persist

PLAN_HASH='cc856919aa74a2a7e04e81e9bab47585c823420e7c57d6d551ed9d906e274f49'
PRIOR=M/'V3.1研究分级/d82ed369861f51cd/同池财报线索与独立覆盖.json'
PINS={PRIOR:'751b404e04d245c5ded59d587f165e65a28cfc6512f80e6aae16e0499fe9f344'}

def pin(p,h):
    check(sha(p)==h,p.name)
    PINS[p]=h
    return str(p)


def source(db,report,name,alias):
    p=report.parent/(name+'.parquet')
    db.read_parquet(pin(p,read(report)['files'][p.name])).create_view(alias)


def run(script,title,scope,prepare):
    SCRIPT=Path(script)
    OUT=M/'V3.1研究分级'/sha(SCRIPT)[:16]
    PINS[Path(__file__)]=sha(Path(__file__))
    guard(OUT,6<<30)
    check(registry()['digest']==PLAN_HASH,'plan')
    report=OUT/(title+'.json')
    with external_output_lock(M/'V3.1分级.lock'),connect() as db,TemporaryDirectory(dir=OUT.parent) as tmp:
        db.execute("set timezone='UTC'")
        for p,h in PINS.items():
            pin(p,h)
        results,tables=prepare(db)
        plan=dict(script=sha(SCRIPT),tasks=sha(TASKS),scope=scope,results=results,
            pins={str(p):v for p,v in PINS.items()},formal=False,applied=0,returns_read=False)
        if not OUT.exists():
            doc=dict(plan,files=persist(db,Path(tmp),tables))
            write(Path(tmp)/report.name,doc)
            guard(OUT)
            Path(tmp).rename(OUT)
        saved=read(report)
        check(saved==dict(plan,files=saved['files']) and len(saved['files'])==len(tables),'receipt')
        for name,table,_ in tables:
            p=OUT/(name+'.parquet')
            check(sha(p)==saved['files'][p.name],'saved')
            db.read_parquet(str(p)).create_view('recheck')
            for t1,t2 in [('recheck',table),(table,'recheck')]:
                check(not db.execute(f'select * from {t1} except all select * from {t2} limit 1').fetchall(),'reopen')
            db.execute('drop view recheck')
    register('02',title,'PARTIAL',report)
    print(report,sha(report),results,flush=True)
