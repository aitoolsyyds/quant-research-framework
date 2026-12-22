"""Version the allowed outputs and implementation. Never copy raw market inputs or account data."""
from pathlib import Path
from hashlib import sha256
import os,json,uuid
import journal

HERE=Path(__file__).resolve().parent
def digest(raw):
    return sha256(raw).hexdigest()
def encode(value):
    return json.dumps(value,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()
def display_digest(response):
    # Per-refresh journal proof. Keep timestamps out of the reusable version identity.
    data={k:v for k,v in response.items() if k!='display_digest'}
    return digest(json.dumps(data,sort_keys=True,separators=(',',':'),ensure_ascii=True,allow_nan=False).encode('ascii'))

def area():
    folder=journal.check()/'versions'
    folder.mkdir(exist_ok=True)
    if folder.resolve()!=folder or folder.stat().st_dev!=HERE.stat().st_dev:
        raise OSError('archive path')
    return folder
def put(folder,raw):
    key=digest(raw)
    dest=folder/key
    if not dest.exists():
        tmp=folder/(uuid.uuid4().hex+'.part')
        with tmp.open('xb') as file:
            file.write(raw)
            file.flush()
            os.fsync(file.fileno())
        try:
            os.link(tmp,dest)
        except FileExistsError:
            pass
        finally:
            tmp.unlink()
        directory=os.open(folder,os.O_RDONLY|os.O_DIRECTORY)
        try:os.fsync(directory)
        finally:os.close(directory)
    if dest.is_symlink() or dest.read_bytes()!=raw:raise OSError('version mismatch')
    return key
def read(folder,key):
    if len(key)!=64 or not all(c in '0123456789abcdef' for c in key):
        raise ValueError('version key')
    path=folder/key
    if path.is_symlink():raise OSError('link')
    data=path.read_bytes()
    if digest(data)!=key:raise OSError('version digest')
    return data
def preserve(code,folder):
    for name,pin in code.items():
        path=HERE/name
        if path.parent!=HERE or path.resolve()!=path:raise ValueError('unexpected source')
        raw=path.read_bytes()
        if digest(raw)!=pin:raise OSError('code changed during run')
        put(folder,raw)

def metadata(event):
    incoming=event['incoming']
    return dict(**({k:event[k] for k in ('methods_digest','gap_digest','issuer_digest','calendar_plan') if k in event}),**({'research_meta':event['research_meta']} if 'research_meta' in event else {}),**({'risk_review_digest':digest(encode(event['risk_review']))} if 'risk_review' in event else {}),**({'freshness_digest':digest(encode(event['freshness']))} if 'freshness' in event else {}),**({'personal_digest':digest(encode(event['personal']))} if 'personal' in event else {}),**({'coverage_digest':digest(encode(event['coverage']))} if 'coverage' in event else {}),**({'sec':event['sec']} if 'sec' in event else {}),schema='01-diagnostic-version/1',program=event['code'],
        scope='C · 仅历史时钟与覆盖',selection_allowed=False,hold_allowed=False,
        rules={line:dict(definition=v['definition'],rule=v['rule'],clock=v['clock'],pool_digest=v['id_set_sha256'],
                   missing=v['missing']) for line,v in incoming.get('lines',{}).items()},
        data={k:incoming.get(k) for k in ('state','batch_id','sha256','entry_sha256','review_sha256','published_at','allowed_uses','affected')},
        archive={k:dict(version=v['archive']['version'],status='historical_only') if v['ok'] else dict(error=v['error'])
                 for k,v in event['lines'].items()},
        output_digest=digest(encode([incoming,event['lines']['long'].get('archive'),event['lines']['short'].get('archive')])))
def seal(event):
    folder=area()
    preserve(event['code'],folder)
    key=put(folder,encode(metadata(event)))
    return key
def verify(event,folder):
    key=event.get('version_key')
    if not key:return 'legacy'
    try:
        if read(folder,key)!=encode(metadata(event)):return 'invalid'
        for pin in event['code'].values():read(folder,pin)
    except (OSError,KeyError,ValueError,TypeError):
        return 'invalid'
    return 'verified'
