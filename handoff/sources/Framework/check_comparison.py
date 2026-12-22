import portal,comparison as c,gap_review as g,receipt as r,read_guard
from unittest.mock import patch
reader=portal.Reader()
good=reader.refresh()
assert len(good['methods']['rows'])==5 and good['gaps']['state']=='not_issued'
assert good['gaps']['lines']['short']['scientific']==11
real=r.raw_file
for end in ['五榜历史表现.html','复验.json','volume-check.json','current-21c52614a50fa1fb3e0c/short.json']:
    def drift(root,name,*args):
        raw=real(root,name,*args)
        return raw+b'x' if name.endswith(end) else raw
    with patch.object(r,'raw_file',drift):
        bad=reader.refresh()
        target='methods' if end in ('五榜历史表现.html','复验.json') else 'gaps'
        other='methods' if target=='gaps' else 'gaps'
        assert bad[target]['state']=='unavailable' and bad[other]==good[other]
        assert bad['task']!=good['task'] and bad['current']=='unavailable' and not bad['candidates']
assert reader.refresh()['task']==good['task']
off=reader.refresh('offline_export')
assert not off['gaps'] and off['methods']==good['methods']
print('five diagnostic methods, 4 independent drifts, restoration, no private gaps exported',good['task'])
