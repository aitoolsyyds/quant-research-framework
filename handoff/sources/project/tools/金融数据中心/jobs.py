from center import M,read,check,now,status
from acquire import download
import json
def run(db,cmd,args):
    inv=read(M/'冻结任务.json')
    check(cmd in ('download','verify-download','resume','normalize'),'unknown command')
    ids={i['id'] for i in inv.values()}
    check(set(args)<=ids,'unknown task')
    errors=[]
    for t,i in inv.items():
        k=i['id']
        if args and k not in args:continue
        def update(state,details):
            with db:
                db.execute('update jobs set state=?,evidence=? where id=?',(state,json.dumps(details,ensure_ascii=False),k))
        update('RUNNING',dict(start=now()))
        try:
            if cmd=='resume':
                download(t,i)
            if cmd in ('normalize','resume'):
                from normalize import normalize
                meta=normalize(t,i)
                check(not (meta['empty_keys'] or meta['conflict_excess'] or meta.get('invalid_dates')),'key or date exception')
                update('STRUCTURE_VERIFIED',meta)
            else:
                meta=download(t,i,cmd=='verify-download')
                update('ZIP_VERIFIED',meta)
            print(k,t,meta['bytes'],flush=True)
        except Exception as e:
            err=dict(at=now(),error=type(e).__name__,code=getattr(e,'code',None))
            if isinstance(e,ValueError) and 'http' not in str(e).lower():err['reason']=str(e)[:80]
            update('HOLD',err)
            errors.append(k)
            print(k,err,flush=True)
            if isinstance(e,RuntimeError) or err['code'] in (401,403,429):break
        status(db)
    if errors:raise SystemExit('HOLD '+','.join(errors))
