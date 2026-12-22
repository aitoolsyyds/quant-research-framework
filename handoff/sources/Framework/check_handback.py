"""Same-batch metadata readback only. Never invoke personal payload loaders."""
import journal,versions,receipt as r,read_guard
from pathlib import Path
from datetime import datetime,timezone
journal.check()
def read(path,key=None):
    raw=r.raw_file(r.ROOT,path)
    if key is not None and r.sha(raw)!=key:raise ValueError('binding')
    return r.parse(raw)
with r.shared(),read_guard.capture():
    progress='982e1cd142596b2baf00cd53049f74c5e1783e9aa193dcd837cced4e2eacb007'
    d=read('Data/goal-progress-v3.json',progress)
    joint=read('Data/joint-01.json',d['receiver']['prior_joint_sha256'])
    assert d['B05_signals_accepted']==0 and all(d['B04'][s]==dict(long=False,short=False) for s in ('historical','current'))
    entries={}
    for k,q in {**joint['prior'],**joint['receipts']}.items():
        entries[k]=dict(batch=q['batch_id'],manifest=q['sha256'],task=q['task'])
    for x in d['receiver']['new']:
        back=read('Data/'+x['receipt'],x['sha256'])
        assert x['manual_verified']==2 and x['signal'] is back['eligible_for_B05'] is back['signal_received'] is False
        our=next(Path.cwd().glob('01-*-receipt-'+back['receiver'][:16]+'.json'))
        doc=read('Framework/'+our.name,back['receiver'])
        assert back['task']==doc['task'] and back['manifest']==x['manifest']
        entries[x['purpose']]=dict(batch=back['batch'],manifest=back['manifest'],task=back['task'],receiver=back['receiver'])
    assert len(entries)==8
    for key,known in entries.items():
        base='Data/' if key=='historical' else 'Data/'+key+'/'
        ptr=read(base+'current.json')
        assert ptr['sha256']==known['manifest'] and ptr['batch_id']==known['batch']
        m=read(base+ptr['manifest'],ptr['sha256'])
        assert ptr['status']==m['status']=='diagnostic_only' and m['batch_id']==known['batch']
        assert all(v is False for v in m['permissions'].values())
        assert read(base+'current.json')==ptr
        known.update(scope=m['allowed_uses'],permissions=m['permissions'])
    read_guard.verify()
    raw=versions.encode(dict(asof=datetime.now(timezone.utc).isoformat(),metadata_only=True,program=r.sha(Path(__file__).read_bytes()),
                             evidence=progress,entries=entries,B04=d['B04'],B05=0))
    path=Path('01-handback-'+r.sha(raw)[:16]+'.json')
    with path.open('xb') as stream:stream.write(raw)
    assert path.read_bytes()==raw
    print(path,r.sha(raw),len(entries),'matched. No rank, current, or automatic grant.')
