import copy,json,uuid
from unittest.mock import patch
from pathlib import Path
from tempfile import TemporaryDirectory
import portal,versions,journal,receipt
slot='audit-'+uuid.uuid4().hex
reader=portal.Reader(persist=True)
def update():
    return reader.refresh('version_test',slot)
start=update()
folder=versions.area()
first=start['version_key']
assert update()['version_key']==first
assert versions.verify(start,folder)=='verified'
assert versions.read(folder,first)==versions.encode(versions.metadata(start))
for key in ('review_sha256','sha256','entry_sha256','batch_id'):
    wrong=copy.deepcopy(start)
    wrong['incoming'][key]='changed'
    assert versions.verify(wrong,folder)=='invalid'
with TemporaryDirectory(dir=Path.cwd()) as tmp:
    t=Path(tmp)
    for key in [first,*start['code'].values()]:
        versions.put(t,versions.read(folder,key))
    assert versions.verify(start,t)=='verified'
    (t/start['code']['rules.py']).write_bytes(b'wrong')
    assert versions.verify(start,t)=='invalid'
    assert versions.verify(start,folder)=='verified'
with patch.object(receipt,'read',return_value=receipt.blocked('withdrawn')):
    stopped=update()
    assert stopped['version_key']!=first and stopped['release_state']=='withdrawn'
    assert not versions.metadata(stopped)['rules']
    assert all(v=='isolated' for v in stopped['release_changes'].values())
assert update()['version_key']==first
with patch.object(portal,'program_now',return_value={}):
    try:update()
    except OSError:pass
    else:raise AssertionError('runtime drift missed')
rows=[v for v in journal.history() if v.get('slot')==slot]
assert len(rows)==4 and all(versions.verify(x,folder)=='verified' for x in rows)
print('archive',slot,first,len(start['code']),'files, dedup + withdrawal + restoration + drift verified')
