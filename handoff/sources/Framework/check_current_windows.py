"""Same-batch 02 assessment readback and isolated invalidations. No price rows."""
from copy import deepcopy
from unittest.mock import patch
from datetime import timedelta
import json
from pathlib import Path
import portal,receipt as r,current_windows as w,clocks,versions,journal

with r.shared():
    f=portal.freshness.read({})
    cal=w.calendar()
    stamps=w.timestamps(f,{})
    m=r.parse(w.gap_review.checked(w.BASE+'manifest.json',w.EXPECTED))
    for line,n,total in [('long',0,12),('short',8,11)]:
        key=line+'.json'
        q=r.parse(w.gap_review.checked(w.BASE+key,m['files'][key]))
        good=w.verify(line,q,f,cal,stamps)
        assert good['timely']==n and good['required']==total and len(good['absent'])==total-n
        assert good['action_missed']==(line=='long') and not good['late'] and not good['current']
        assert good['candidate_count'] is good['actual_signal'] is None
        if line=='short':
            assert good['absent']==['2026-12-16','2026-12-17','2026-12-18']
        else:assert good['plan']['deadline']=='2027-01-04T09:30:00-05:00'
        for case in range(11):
            b=deepcopy(q)
            v=b['observations']
            t=stamps.copy()
            if case==0:v['utc']['planned_lock']=v['local']['planned_lock']
            if case==1:v['sessions'][0],v['sessions'][1]=v['sessions'][1],v['sessions'][0]
            if case==2:b['permissions']['rank']=True
            if case==3:v['local']['deadline']=v['local']['action']
            if case==4:b['candidate_count']=0
            if case==5:v['directory_after_cutoff']=False
            if case==6:v['validated_signal_time']=v['local']['planned_lock']
            if case==7:v['before_first_open']=not v['before_first_open']
            if case==8:v['absent_from_11_day_receipt'][0]=v['absent_from_11_day_receipt'][1]
            if case==9:t[max(t)]=clocks.local(f['captured'])+timedelta(seconds=1)
            if case==10:b['freshness']='changed'
            try:w.verify(line,b,f,cal,t)
            except ValueError:pass
            else:raise AssertionError((line,case))
        print(line,n,total,'11 negative controls')
reader=portal.reader
a=reader.refresh()
windows=a['freshness']['windows']
assert all(v['state']=='not_issued' for v in windows.values())
raw=r.raw_file
for line,other in [('long','short'),('short','long')]:
    def drift(root,path,*args):
        value=raw(root,path,*args)
        return value+b' ' if path==w.BASE+line+'.json' else value
    with patch.object(r,'raw_file',drift):
        x=reader.refresh()
        win=x['freshness']['windows']
        assert win[line]['state']=='unavailable' and win[other]==windows[other]
        assert x['task']!=a['task'] and x['version_key']!=a['version_key'] and not x['candidates']
assert all(x['state']=='unavailable' for x in w.read({},f,{}).values())
b=reader.refresh()
assert b['task']==a['task'] and b['version_key']==a['version_key'] and b['freshness']['windows']==windows
assert reader.refresh('offline_export')['freshness']=={'state':'manual_only'}
times=[a['checked'],b['checked']]
events=[e for e in journal.history() if e['checked'] in times]
assert len(events)==2 and all(versions.verify(e,versions.area())=='verified' and e['freshness']['windows']==windows for e in events)
out=dict(assessment=w.EXPECTED,clock=w.extension_review.PIN,freshness=f['sha256'],times=times,
         version=a['version_key'],task=a['task'],code=a['code'],lines=windows,rank=False,prices_read=False,returns_read=False)
p=Path('01-window-receipt-'+a['task'][:16]+'.json')
if not p.exists():
    with p.open('x') as output:json.dump(out,output,indent=2)
assert r.parse(p.read_bytes())['lines']==windows
print(p,r.sha(p.read_bytes()),'both line-specific losses, manual-only scope and restoration verified')
