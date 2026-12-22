"""Fault injection with a local, synthetic fixture; also validates the real checkpoint hash."""
from pathlib import Path
from fractions import Fraction as F
from tempfile import TemporaryDirectory
from center import read,write,sha,guard,check,external_output_lock,M
from trial_v32 import record,task_check
from delta_engine_v321 import apply,risk_step
from delta_watch_v321 import restore,REPORT,STATE,OUT,ENGINE
from copy import deepcopy

SCRIPT=Path(__file__).resolve()
DEST=OUT/('反例复验-'+sha(SCRIPT)[:12]+'.json')
TOKEN='REDACTED'


def fixture(line):
    days=['2025-%02d-10'%m for m in range(1,13)] if line=='long' else ['2026-12-%02d'%d for d in [1,2,3,4,7,8,9,10,11,14,15]]
    meta=dict(clock='2026-12-16T02:00:00+00:00',signal_days=days,
              received={'test':'2026-12-16T01:00:00Z'},outcomes_read=False)
    pool={}
    quotes={}
    reports={}
    for j,t in enumerate('ABCD'):
        pool[t]=dict(symbol=t,security_id='S'+t,decision='ELIGIBLE_OBSERVED',vendor_exchange='NASDAQ',
           vendor_delisted='N',vendor_category='Common',directory_name=t,vendor_first_price_date='2014-01-02',
           financial_status='N',missing=[],flagged=[],actions=[])
        quotes[t]={d:('10','100',d,'9','16','10') for d in days}
        c=str([15,13,13,11][j])
        quotes[t][days[-1]]=(c,'100',days[-1],'9','16',c)
        if line=='long':reports[t]=('2024-12-31',str(10+j),'50',t,'2025-03-10','EQUAL','EQUAL')
    return meta,pool,quotes,{},reports


def exercise():
    tests=[]
    def ok(name,value):
        check(value,name)
        tests.append(name)
    def reject(name,func,why):
        try:func()
        except ValueError as ex:
            ok(name,str(ex)==why)
        else:raise ValueError('silently accepted '+name)
    base=fixture('short')
    orig=apply('short',base,{})
    days=base[0]['signal_days']
    update=lambda obj:apply('short',obj,{},orig)
    ok('tie direction and stable identity',orig['boards'][3]['SB']==(2,F(125,2)) and orig['boards'][4]['SC']==(3,F(125,2)))
    ok('same frame no computation',not update(base)['dirty'] and not update(base)['rebuilt'])
    for key,value,why in [('received',{'test':'2026-12-16T02:00:01Z'},'late'),
                         ('received',{'test':'2026-12-16T02:00:00'},'missing zone'),
                         ('outcomes_read',True,'calendar'),('signal_days',days[:-1]+days[-2:-1],'calendar')]:
        obj=deepcopy(base)
        obj[0][key]=value
        reject(why+' '+key,lambda:update(obj),why)
    x=deepcopy(base)
    x[1]['A']['security_id']='SB'
    reject('duplicate permanent ID',lambda:update(x),'universe')
    x=deepcopy(base)
    x[1]['A']['directory_name']='Other'
    reject('unproven identity',lambda:update(x),'identity revision requires separate check')
    x=deepcopy(base)
    del x[2]['A']
    v=update(x)
    ok('absent history preserved',len(v['raw'])==4 and v['raw']['SA'][0] is None and v['rebuilt']==[3,4])
    x=deepcopy(base)
    x[3]['A']={'split'}
    ok('split isolation',update(x)['raw']['SA'][0] is None)
    for label,j,value in [('zero volume',1,'0'),('high below close',4,'8'),('bad date',2,'2026-12-18'),('invalid quote',0,'NaN')]:
        x=deepcopy(base)
        z=list(x[2]['A'][days[-1]])
        z[j]=value
        x[2]['A'][days[-1]]=tuple(z)
        ok(label,update(x)['raw']['SA'][0] is None)
    x=deepcopy(base)
    x[2]['A'][days[6]]=('11','100',days[6],'7','18','11')
    anchor={'through':'2026-11-30','base':(1,10)}
    first=risk_step(anchor,days,base[2]['A'],'2026-12-16')
    after=risk_step(anchor,days,x[2]['A'],'2026-12-16',first)
    ok('risk prefix invalidation',after['first']==days[6] and after['value']!=first['value'] and
         after['value']==risk_step(anchor,days,x[2]['A'],'2026-12-16')['value'] and not update(x)['rebuilt'])
    del x[2]['A'][days[7]]
    ok('risk missing remains unknown',risk_step(anchor,days,x[2]['A'],'2026-12-16',first) is None)
    long=fixture('long')
    prior=apply('long',long,{})
    x=deepcopy(long)
    x[4]['B']=('2024-12-31','90','50','B2','2025-07-10','EQUAL','EQUAL')
    changed=apply('long',x,{},prior)
    ok('revised fiscal recomputes paired ranks',changed['rebuilt']==[1,2] and changed['dirty']==['B'] and changed['boards']==apply('long',x,{})['boards'])
    x[4]['B']=('2024-12-31','90','50','B3','2026-12-17','EQUAL','EQUAL')
    reject('future filing',lambda:apply('long',x,{},prior),'future filing')
    x=deepcopy(long)
    del x[2]['A'][x[0]['signal_days'][1]]
    ok('missing intermediate month',apply('long',x,{},prior)['rebuilt']==[0,2])
    held=apply('long',long,{'SA':('gp',)},prior)
    ok('hold and release',held['rebuilt']==[1,2] and apply('long',long,{},held)['boards']==prior['boards'])
    with TemporaryDirectory(dir=OUT) as td:
        tmp=Path(td)
        dest=tmp/'原状态.json'
        dest.write_bytes((STATE/dest.name).read_bytes())
        idx=tmp/'索引.json'
        idx.write_bytes((STATE/idx.name).read_bytes())
        pins=read(idx)['pins']
        with dest.open('r+b') as stream:stream.write(b'!')
        reject('same byte count damage',lambda:restore(tmp,TOKEN,pins),'checkpoint hash')
        reject('altered inputs',lambda:restore(tmp,TOKEN,{}),'source drift')
        reject('incorrect checkpoint digest',lambda:restore(tmp,'0'*64,pins),'checkpoint identity')
    return tests


def run():
    task_check()
    guard(DEST)
    check(sha(REPORT)=='e896c9cb367a6e68ccd185e9bff2e36178b91c1905948730a9baa998c5ae9de9' and sha(ENGINE)==read(REPORT)['engine'],'version')
    proof=dict(tests=exercise(),code=sha(SCRIPT),engine=sha(ENGINE),source=sha(REPORT),formal=False,returns_read=False)
    if not DEST.exists():write(DEST,proof)
    check(read(DEST)==proof,'proof')
    record('03',DEST)
    print(DEST,sha(DEST),len(proof['tests']))

if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):run()
