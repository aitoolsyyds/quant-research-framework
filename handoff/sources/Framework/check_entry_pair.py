"""Verify one recorded selection → desk transfer without replaying the response."""
import journal,versions,hashlib,json
from pathlib import Path
origin='448434d3765841e6b4ac3812fb40335f'
desk='8cdfd4ac0fec4c0bab0201b4e0ba3785'
rows=journal.history()
folder=versions.area()
proof=[]
for key,entry,parent in ((origin,'selection',None),(desk,'desk',origin)):
    [(pos,e)]=[(i,x) for i,x in enumerate(rows) if x.get('request_id')==key]
    assert e['entry']==entry and e['from_request']==parent and e['trigger']=='manual'
    assert versions.verify(e,folder)=='verified'
    assert all(x['selection']=='unavailable' and x['candidate_count'] is None for x in e['availability'].values())
    proof.append(dict(pos=pos,**{k:e[k] for k in ('entry','request_id','from_request','checked','task','version_key','display_digest','release_state')}))
a,b=proof
assert a['pos']<b['pos'] and a['checked']<b['checked'] and a['display_digest']!=b['display_digest']
assert all(x['task']==a['task'] and x['version_key']==a['version_key'] and x['release_state']==a['release_state']=='diagnostic'
           for x in rows[a['pos']:b['pos']+1] if x['trigger']=='manual')
for record in proof:record.pop('pos')
raw=json.dumps(dict(pair=proof,current=False,signal=False,native_browser=False),sort_keys=True,indent=2).encode()
key=hashlib.sha256(raw).hexdigest()
path=Path('01-entry-pair-'+key[:16]+'.json')
if not path.exists():
    with path.open('xb') as f:f.write(raw)
assert path.read_bytes()==raw
print(path,key)
