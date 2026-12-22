"""Bounded offline recovery using a synthetic 2019 clock and real diagnostic journal.
The published sources remain historical, never signals for the injected dates.
"""
import sys,os,json,tempfile,subprocess,uuid
from pathlib import Path
from unittest.mock import patch
import recovery_plan as plan,isolated_update as timer,journal,versions,receipt as r

def case(folder,run,stamp,fault):
    requests=[]
    def slot(key):return 'test-'+r.sha((run+key).encode())[:32]+'-1'
    def local(line,day,key):
        def source(name):
            if fault=='loss' and line==name=='short':raise FileNotFoundError()
            return timer.portal.diagnostic(name)
        value=timer.receive(slot(key),source)
        requests.append(dict(slot=slot(key),line=line,reused=value['reused'],task=value['task'],checked=value['checked']))
        if fault=='exit':os._exit(73)
        if (value['status']!='verified' or value['release_state']!='diagnostic'
            or value['current']!='unavailable' or value['candidates'] or value['hold']!='pending'
            or value['personal']['state']!='manual_only' or value['sec']['state']!='manual_only'):
            raise ValueError('not verified')
        return dict(kind='fixture',line=line,day=day,key=key,current=False)
    def recheck(line,day,key):
        if not any(e.get('slot')==slot(key) and e['trigger']=='isolated_timer' for e in journal.history()):
            return 'absent'
        try:local(line,day,key)
        except ValueError:return False
        return requests[-1]['reused']
    def no_contact(*a,**kw):raise AssertionError('unexpected data access')
    with patch.object(timer.portal.filing,'read',no_contact),patch.object(timer.portal.freshness,'read',no_contact),patch.object(timer.portal.historical,'manual',no_contact):
        rows=plan.tick(Path(folder),'2019-07-31T15:59:00-04:00',stamp,powered=fault!='off',
                       online=fault!='offline',enabled=fault!='stopped',allowed=dict(long=True,short=True),
                       limit=2,receive=local,recheck=recheck)
    return dict(states={v['line']:v['status'] for v in rows},visible=[v['line'] for v in rows if v['visible']],reads=requests)

def run():
    journal.check()
    key=uuid.uuid4().hex
    with tempfile.TemporaryDirectory(prefix='clock-test-',dir=journal.HERE) as tmp:
        def step(stamp,mode='ok',day='2019-07-31'):
            args=[sys.executable,'-B',__file__,tmp,key,day+'T'+stamp+'-04:00',mode]
            proc=subprocess.run(args,stdout=subprocess.PIPE,timeout=35)
            if mode=='exit':
                assert proc.returncode==73
                return
            proc.check_returncode()
            return json.loads(proc.stdout)
        assert not step('16:00:01','off')['reads']
        offline=step('16:01:00','offline')
        assert sorted(offline['states'].values())==['offline']*2 and not offline['reads']
        step('16:02:00','exit')
        first=step('16:02:01')
        assert len(first['visible'])==2 and [v['reused'] for v in first['reads']]==[True,False]
        lost=step('16:03:00','loss')
        assert lost['states']=={'short':'source_changed','long':'verified'} and lost['visible']==['long']
        fixed=step('16:04:00')
        assert len(fixed['visible'])==2
        retry=step('16:05:00')
        assert all(x['reused'] for x in retry['reads']) and [x['checked'] for x in retry['reads']]==[x['checked'] for x in fixed['reads']]
        stop=step('16:06:00','stopped')
        assert not stop['reads'] and not stop['visible']
        late=step('09:30:00',day='2019-08-01')
        assert not late['reads'] and not late['visible'] and set(late['states'].values())=={'missed_action'}
        events=journal.history()
        refs={}
        for row in first['reads']:
            seq=[e for e in events if e.get('slot')==row['slot']]
            expected=['verified','partial','verified'] if row['line']=='short' else ['verified']
            assert [e['status'] for e in seq]==expected and seq[0]['checked']==row['checked']
            assert all(versions.verify(e,versions.area())=='verified' for e in seq)
            refs[row['line']]=[dict(task=e['task'],slot=e['slot'],time=e['checked'],state=e['status'],version=e['version_key']) for e in seq]
        result=dict(id=key,events=refs,scope='offline diagnostic drill only',signal=False,scheduled=False,external_calls=0,
                    recovery=[offline['states'],first['states'],lost['states'],fixed['states'],stop['states'],late['states']])
        raw=json.dumps(result,indent=2,sort_keys=True).encode()
        dest=journal.HERE/('01-recovery-'+r.sha(raw)[:16]+'.json')
        with dest.open('xb') as f:f.write(raw)
        assert dest.read_bytes()==raw
        print('Recovery drill OK. One interrupted receipt reused. Long 1, short 3 journal entries. No schedule.')
        print(dest.name,r.sha(raw))
if __name__=='__main__':
    if len(sys.argv)==1:run()
    else:print(json.dumps(case(*sys.argv[1:])))
