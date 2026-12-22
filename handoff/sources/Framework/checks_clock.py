"""Manual clock injection only. No service or real calendar schedule."""
import portal as p
from unittest.mock import patch
class Timer:
    def __init__(self):
        self.reader=p.Reader()
        self.seen={}
    def tick(self,slot):
        if slot not in self.seen or self.seen[slot]['status']!='verified':
            self.seen[slot]=self.reader.refresh('isolated_timer')
        return self.seen[slot]

test=Timer()
a=test.tick(1)
assert test.tick(1) is a
with patch.object(test.reader,'load',side_effect=OSError()):
    b=test.tick(2)
    assert b['status']=='failed' and b['lines']['long']['last']['checked']==a['checked']
def changed(line):
    if line=='long':raise ValueError('wrong pin')
    return p.diagnostic(line)
with patch.object(test.reader,'load',changed):
    c=test.tick(2)
    assert c['status']=='partial' and c['lines']['short']['ok']
d=test.tick(2)
assert d['status']=='verified' and test.tick(2) is d
assert all(x['versions']==a['versions'] and not x['candidates'] for x in [b,c,d])
print('isolated slots 1,1,2,2,2,2',[(i['status'],i['checked']) for i in [a,b,c,d]])
