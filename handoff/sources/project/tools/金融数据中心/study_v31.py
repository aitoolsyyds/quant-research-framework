"""Immutable partition evidence for input and current-observation research."""
from diagnostic_v31 import (M, Path, PINS, PLAN_HASH, TASKS, TemporaryDirectory, guard,
    external_output_lock, connect, pin, registry, register, check, read, write, sha, persist)

def study(script,title,scope,prepare,step):
    check(step in ("03","07"),"step")
    SCRIPT=Path(script)
    OUT=M/'V3.1研究输入'/sha(SCRIPT)[:16]
    guard(OUT,6<<30)
    OUT.parent.mkdir(exist_ok=True)
    PINS[Path(__file__)]=sha(Path(__file__))
    import diagnostic_v31
    helper=Path(diagnostic_v31.__file__)
    PINS[helper]=sha(helper)
    check(registry()['digest']==PLAN_HASH,'plan')
    report=OUT/(title+'.json')
    with external_output_lock(M/'V3.1分级.lock'),connect() as db,TemporaryDirectory(dir=OUT.parent) as tmp:
        db.execute("set timezone='UTC'")
        for p,h in PINS.items():
            pin(p,h)
        results,tables=prepare(db)
        plan=dict(script=sha(SCRIPT),tasks=sha(TASKS),scope=scope,step=step,results=results,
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
    register(step,title,'PARTIAL',report)
    print(report,sha(report),results,flush=True)
