"""Independent ZIP-level check for the two HEICO share classes."""
from distributions import *
import zipfile,csv,io
from decimal import Decimal as D
def replay():
    prior=read(Q/'Q08_heico.json')
    task=read(M/'冻结任务.json')
    state=read(M/'当前执行状态.json')
    counts={}
    source={}
    checks=[]
    for t in ('actions','stocks'):
        p=Path(task[t]['path'])
        source[t]=sha(p)
        check(source[t]==state['tables'][t]['hash'],'archive changed')
        with zipfile.ZipFile(p) as z,z.open(z.namelist()[0]) as stream:
            fields=next(csv.reader([stream.readline().decode('utf-8-sig')]))
            check(fields==task[t]['fields'],'fields')
            for b in stream:
                if b'HEI' not in b:continue
                row=dict(zip(fields,next(csv.reader([b.decode('utf-8')]))))
                k=row['ticker']
                if k not in ('HEI','HEI.A'):continue
                day=row['date']
                if day<'2012-12-01':continue
                if t=='actions':
                    if row['action']=='dividend' and day<'2013':checks.append([k,day,row['value']])
                    continue
                mult=D(1)
                for event in ['2013-10-23','2017-04-19','2018-01-18','2018-06-28']:
                    if day<event:mult*=D(5)/4
                outside=abs(D(row['close'])-D(row['closeunadj'])/mult)>D('.0005')*(1+1/mult)
                stats=counts.setdefault(k,[0,0])
                stats[0]+=1
                stats[1]+=int(outside)
    for k in ('HEI','HEI.A'):
        check(counts[k]==[sum(r[i] for r in prior['prices'] if r[0]==k) for i in [4,5]],'price mismatch')
        check(sorted([r[1:] for r in checks if r[0]==k])==sorted(prior['dividends'][k]['dividends']),'action mismatch')
    write(Q/'Q22_heico_raw.json',dict(at=now(),catalog=prior['catalog'],status='PARTIAL',scope='Raw source inconsistency reproduced. Not a validation of unadjusted prices or ex dates.',sources=source,prior=sha(Q/'Q08_heico.json'),counts=counts,dividends=checks))
    print(counts,checks)
if __name__=='__main__':
    guard()
    with external_output_lock(M/'回溯.lock'):replay()
