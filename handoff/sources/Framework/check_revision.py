from copy import deepcopy
from datetime import datetime,timedelta,timezone
import receipt as r,revision
from portal import changes
with r.shared():
    proof=r.parse(r.raw_file(r.ROOT,'Framework/accepted-dev02-686c718f28a576f159f7393d.json'))
    data=r.raw_file(r.ROOT,'Data/releases/'+proof['batch_id']+'/manifest.json')
    assert r.sha(data)==proof['sha256']
    old=r.parse(data)
def revise():
    m=deepcopy(old)
    m.update(batch_id='isolated-revision',published_at=(datetime.fromisoformat(old['published_at'])+timedelta(seconds=1)).isoformat(),
        supersedes=old['batch_id'],fingerprint='new')
    return m
def check(new,affected):
    diff=revision.changes(old,new)
    assert {k for k,v in diff.items() if v}==set(affected),diff
    for line in revision.LINES:
        if line not in affected:assert revision.line_key(old,line)==revision.line_key(new,line)
    return diff
both={'long','short'}
for line in both:
    new=revise()
    new['files'][line+'.json']='0'*64
    check(new,{line})
    assert revision.line_key(old,line)!=revision.line_key(new,line)
    new['lines'][line]['definition']='new'
    check(new,{line})
    new=revise()
    del new['lines'][line]
    check(new,{line})
for suffix,affected in [('每日诊断.parquet',{'short'}),('月末诊断.parquet',{'long'}),('开发段固定名单.parquet',both)]:
    new=revise()
    ref=next(k for k in new['sources'] if k.endswith(suffix))
    new['sources'][ref]='0'*64
    check(new,affected)
new=revise()
new['files']['scope.json']='0'*64
check(new,both)
new=revise()
new['allowed_uses']=[]
check(new,both)
new=revise()
new['permissions']['rank']=True
check(new,both)
new=revise()
new['withdrawn_at']=new['published_at']
check(new,both)
check(revise(),both)
for prop,value in [('batch_id',old['batch_id']),('supersedes','unknown'),('published_at',old['published_at']),('published_at','2199-01-01T00:00:00Z')]:
    new=revise()
    new[prop]=value
    try:revision.changes(old,new)
    except ValueError:continue
    raise AssertionError(prop)
print('2 line payloads, 2 definitions, 2 removals, 3 source changes, shared scope, permissions, withdrawal, unexplained drift and 4 lineage errors verified')
from unittest.mock import patch
original=r.raw_file
new=revise()
new['files']['long.json']='0'*64
newbytes=revision.canonical(new)
pointer=dict(batch_id=new['batch_id'],status='diagnostic_only',manifest='releases/'+new['batch_id']+'/manifest.json',
             sha256=r.sha(newbytes))
def read(root,path,*args):
    if path=='Data/current.json':return revision.canonical(pointer)
    if path=='Data/'+pointer['manifest']:return newbytes
    return original(root,path,*args)
with r.shared(),patch.object(r,'raw_file',read):
    result=r.read(review=r.verified)
    assert result['state']=='unreviewed' and result['review_required']=={'long':['payload'],'short':[]}
    assert result['lines']=={} and not result['current']
    new['permissions']['rank']=True
    newbytes=revision.canonical(new)
    pointer['sha256']=r.sha(newbytes)
    result=r.read(review=r.verified)
    assert all('permissions' in x for x in result['review_required'].values()) and not result['lines']
def incoming(m):
    return dict(sha256=r.sha(revision.canonical(m)),lines=m['lines'],line_keys={l:revision.line_key(m,l) for l in revision.LINES})
new=revise()
new['files']['long.json']='0'*64
assert changes(incoming(old),incoming(new))=={'long':'revised','short':'unchanged'}
print('revision inspection and scope separation passed. Unregistered release confers zero permissions.')
