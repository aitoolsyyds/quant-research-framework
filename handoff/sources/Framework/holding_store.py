"""Local manual notes only. Independent from every release, ranking and account."""
import sqlite3, re, hashlib, os, json
from datetime import datetime,timezone
import journal,holding_review,fcntl
class Conflict(Exception):pass
def valid(test):
    if not test:raise ValueError('invalid record')
def item(raw):
    valid(type(raw)==dict and set(raw) in ({'line','id'},{'line','id','kind'}) and raw['line'] in ('long','short'))
    code=raw['id']
    valid(type(code)==str and re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9:._/-]{0,63}',code))
    if 'kind' not in raw:
        # Only for unchanged pre-kind keys. Never infer a permanent identity.
        return dict(line=raw['line'],id=code if ':' in code else code.upper())
    valid(raw['kind'] in ('ticker','permanent'))
    return dict(line=raw['line'],kind=raw['kind'],id=code if raw['kind']=='permanent' else code.upper())
def save(key,request,folder=None):
    valid(type(key)==str and re.fullmatch('[a-f0-9]{64}',key))
    owner=hashlib.sha256(bytes.fromhex(key)).hexdigest()
    valid(type(request)==dict)
    op=request.get('op')
    fields={'review':{'reference'},'read':set(),'add':{'items'},'remove':{'old'},'edit':{'old','new'},'purge':{'confirm'}}
    valid(op in fields and set(request)==fields[op]|({'op'} if op=='read' else {'op','revision'}))
    journal.check()
    base=journal.HERE if folder is None else folder
    valid(base.resolve()==base and base.is_relative_to(journal.HERE))
    root=base/'private'
    root.mkdir(mode=0o700,exist_ok=True)
    file=root/'holdings.sqlite3'
    if root.resolve()!=root or root.stat().st_dev!=journal.HERE.stat().st_dev or root.stat().st_mode&0o077:
        raise OSError('private directory')
    if not file.exists():
        try:os.close(os.open(file,os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600))
        except FileExistsError:pass
    if file.resolve()!=file or file.stat().st_nlink!=1 or file.stat().st_mode&0o077 or not file.is_file():
        raise OSError('private file')
    db=sqlite3.connect(file,timeout=3)
    try:
        db.execute('pragma secure_delete=ON')
        db.execute('pragma temp_store=MEMORY')
        db.execute('begin immediate')
        db.execute('create table if not exists notes(owner text primary key, revision integer not null, body text not null)')
        found=db.execute('select revision,body from notes where owner=?',(owner,)).fetchone()
        revision,body=found or (0,'{"items":[],"history":[]}')
        data=json.loads(body)
        changed=[]
        rows=data['items']
        old=None
        review=None
        if op!='read':
            valid(type(request['revision'])==int)
            if request['revision']!=revision:raise Conflict()
            if op=='review':
                review=holding_review.latest(request['reference'],rows)
                if not data['history'] or data['history'][-1].get('review')!=review:
                    changed=list(rows)
            if op=='purge':
                valid(request['confirm'] is True)
                data=dict(items=[],history=[])
            if op=='add':
                valid(type(request['items'])==list and 0<len(request['items'])<=1024)
                for entry in map(item,request['items']):
                    if entry not in rows:
                        rows.append(entry)
                        changed.append(entry)
            if op in ('edit','remove'):
                old=item(request['old'])
                valid(old in rows)
                if op=='edit':
                    new=item(request['new'])
                    if new!=old:
                        valid(new not in rows)
                        rows[rows.index(old)]=new
                        changed.append(new)
                else:rows.remove(old)
            if changed or op in ('remove','purge'):
                revision+=1
                if op!='purge':
                    step=dict(at=datetime.now(timezone.utc).isoformat(),op=op,old=old,items=changed,revision=revision)
                    if review is not None:step['review']=review
                    data['history'].append(step)
                payload=json.dumps(data,ensure_ascii=False)
                db.execute('insert or replace into notes values(?,?,?)',(owner,revision,payload))
                if db.execute('select body from notes where owner=?',(owner,)).fetchone()!=(payload,):
                    raise OSError('readback')
        if review is not None:
            with journal.event_lock(fcntl.LOCK_SH):
                if holding_review.latest(request['reference'],rows)!=review:
                    raise holding_review.Stale()
                db.commit()
        else:db.commit()
        return dict(**data,revision=revision,changed=len(changed))
    finally:db.close()

def handle(handler):
    headers=handler.headers
    host='127.0.0.1:'+str(handler.server.server_port)
    if handler.path!='/holdings' or headers.get_all('Host')!=[host] or headers.get_all('Origin')!=['http://'+host] or headers.get('Content-Type')!='application/json' or headers.get('Transfer-Encoding'):
        return handler.send_error(403)
    try:
        n=int(headers.get('Content-Length','0'))
        valid(0<n<=65536)
        request=json.loads(handler.rfile.read(n))
        result=save(headers.get('X-Local-Notes'),request,getattr(handler.server,'notes_dir',None))
        body=json.dumps(result).encode()
    except holding_review.Stale:return handler.send_error(412)
    except Conflict:return handler.send_error(409)
    except (ValueError,TypeError,KeyError,RecursionError):return handler.send_error(400)
    except (sqlite3.Error,OSError):return handler.send_error(503)
    handler.send_response(200)
    handler.send_header('Content-Type','application/json')
    handler.send_header('Cache-Control','no-store')
    handler.send_header('Content-Length',str(len(body)))
    handler.end_headers()
    handler.wfile.write(body)
