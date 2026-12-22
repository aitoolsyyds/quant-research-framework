from clocks import *
from collections import Counter
cal=schedule()
source=(ROOT/'Windows-Framework/224-calendar.csv').read_bytes()
assert hashlib.sha256(source).hexdigest()=='de1b3ed9da703df63446c18e5c4db47399e4e25e2157802ab840d30836161d9c'
seen=set()
counts=Counter()
for row in csv.DictReader(io.StringIO(source.decode())):
    if row['horizon']!='1' or row['group'] not in ('month','roc'):continue
    line='long' if row['group']=='month' else 'short'
    key=(line,row['observed'])
    assert key not in seen
    seen.add(key)
    w=window(*key,cal)
    for name,col in [('signal','lock'),('action','entry'),('first','input_start'),('end','exit')]:
        assert w[name]==row[col],(key,w[name],row[col])
    counts[line]+=1
    counts['early_close']+=local(w['cutoff']).hour<16
    counts['dst_transition']+=local(w['cutoff']).utcoffset()!=local(w['action']).utcoffset()
    counts[line+'_lookback_gap']+=not w['first']
assert counts['long']==70 and counts['short']==1508
assert counts['early_close'] and counts['dst_transition']
print(counts)
for line,day in [('long','2019-05-01'),('short','2019-07-04'),('short','2020-12-31'),('long','2021-01-29')]:
    try:window(line,day,cal)
    except ValueError:continue
    raise AssertionError((line,day))
for line,observed in [('long','2019-04-30'),('short','2019-07-02')]:
    w=window(line,observed,cal)
    packet=dict(w,line=line,expires=w['end'])
    rule='momentum_12_1' if line=='long' else 'roc10_trend'
    verify(packet,rule)
    for name in ('first','last','cutoff','signal','action','expires'):
        bad=dict(packet)
        bad[name]='2020-11-02T16:00:00-05:00'
        try:verify(bad,rule)
        except ValueError:continue
        raise AssertionError(name)
    print(line,w)
