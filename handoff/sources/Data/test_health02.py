"""One-shot local tests of the sealed inspection route. All mutations use memory or a temporary fixture."""
from health02 import *
from receiver02 import quality
from archive02 import permit,PLAN,RIGHTS
from windowproof02 import POLICY
from datetime import timedelta
from email.utils import parsedate_to_datetime,format_datetime
from copy import deepcopy
from unittest.mock import patch
from decimal import Decimal
import socket
import health02
import gate02

def retry_model(t,policy,n,after=None,remaining=0):
    """Pure calculations only. Nothing scheduled, written or sent. Zero budget has no due time."""
    if not policy['access']['automatic_use_allowed'] or not policy['access']['rate_limit_confirmed'] or type(remaining)!=int or remaining<=0:
        return None
    require(type(n)==int and n>0 and t.utcoffset() is not None,'attempt and UTC required')
    if not (0<remaining<=policy['recovery']['active_request_quota']):return None
    t=t.astimezone(timezone.utc)
    wait=t+timedelta(seconds=min(900,30*(2**min(n-1,5))))
    if after is None:return wait
    if type(after)!=str or not after.strip():return None
    try:
        field=after.strip()
        if field.isascii() and field.isdecimal():
            cap=t+timedelta(seconds=int(field))
        else:
            cap=parsedate_to_datetime(field)
            if cap.utcoffset() is None:return None
        return max(wait,cap.astimezone(timezone.utc))
    except (OverflowError,ValueError,TypeError,IndexError):return None

def exercise():
    personal_checks()
    src=Sources()
    for f in ['health02.py','gate02.py','test_health02.py','receiver02.py','Verify-Data.cmd','handoff.py','exercise.py']:src.code(f)
    inputs=src.read(DATA/'provider-boundary.json',POLICY)
    permit_plan=src.read(DATA/'personal-scope.json',PLAN)
    grant=src.read(DATA/'entitlement-personal.json',RIGHTS)
    permit(permit_plan,grant)
    results=[]
    def ok(test,condition):
        require(condition,test)
        results.append(test)
    def reject(test,thunk):
        try:thunk()
        except (ValueError,TypeError,KeyError,FileNotFoundError):results.append(test)
        else:raise AssertionError(test)
    fixture=deepcopy(inputs)
    fixture['access'].update(automatic_use_allowed=True,rate_limit_confirmed=True)
    fixture['recovery']['active_request_quota']=1
    planned=datetime(2020,11,27,18,0,1,tzinfo=timezone.utc)
    ok('zero provider budget',retry_model(planned,inputs,1,remaining=1) is None)
    ok('no budget left',retry_model(planned,fixture,1) is None)
    for i,delay in enumerate([30,60,120,240,480,900,900],1):
        ok('fixture delay '+str(i),retry_model(planned,fixture,i,remaining=1)==planned+timedelta(seconds=delay))
    for after,secs in [('180',180),('12',30),(format_datetime(planned+timedelta(seconds=125)),125)]:
        ok('cooldown '+after,retry_model(planned,fixture,1,after,1)==planned+timedelta(seconds=secs))
    for i,err in enumerate(['-1','unknown','9'*100,'Mon, 07 Sep 2020 01:01:00']):
        ok('bad cooldown '+str(i),retry_model(planned,fixture,1,err,1) is None)
    require(not inputs['access']['automatic_use_allowed'] and not inputs['access']['rate_limit_confirmed'],'real limits')
    for k,v in [('0','zero'),('-1','invalid'),('0.2','fractional'),('9.0','integer'),('3e-2','fractional'),
                ('1.000000000000000001','fractional'),('NaN','invalid'),('','missing'),('Infinity','invalid')]:
        ok('quantity '+k,quality(k)==v)
    for field in ['automatic_refresh','export','current_candidate_permission','historical_signal_permission']:
        bad=deepcopy(grant)
        bad['granted_scope'][field]=True
        reject('grant extension '+field,lambda:permit(permit_plan,bad))
    bad=deepcopy(grant)
    bad['confirmation']['active_as_confirmed']=False
    reject('subscription no longer active',lambda:permit(permit_plan,bad))
    for name,(folder,mode,pin) in PROOFS.items():
        m=src.read(folder/'manifest.json',pin)
        for lane in ('long','short'):
            key=mode+'/'+lane
            data=src.read(folder/(lane+'.json'),m['files'][lane+'.json'])
            validate(mode,lane,encode(data))
            for field,value in [('candidate_count',0),('assessment','released'),('actual_signal_at',planned.isoformat()),
                    ('no_candidates_result',True),('withdrawn_at',planned.isoformat()),('holding','hold'),('exit','sell'),
                    ('release_id','pretend'),('sources_for_ranking',['a']),('lane','short' if lane=='long' else 'long'),
                    ('scope','test'),('current',True),('eligibility_documented_for_selection',1)]:
                bad=deepcopy(data)
                bad[field]=value
                def read():
                    b=encode(bad)
                    check=validate(mode,lane,b)
                    require(sha(b)==m['files'][lane+'.json'],'payload no longer pinned')
                reject(key+' '+field,read)
            for f in ('current','positions','automated_schedule','historical_picks','rank'):
                bad=deepcopy(data)
                bad['permissions'][f]=True
                reject(key+' permission '+f,lambda:validate(mode,lane,encode(bad)))
            bad=deepcopy(data)
            bad['observations']['utc']['action']=planned.isoformat()
            reject(key+' timezone',lambda:validate(mode,lane,encode(bad)))
            validate(mode,lane,encode(data))
    return src,results
def run():
    with patch.object(socket,'create_connection',side_effect=AssertionError('offline only')):
        src,done=exercise()
        with locked(MVP,False):
            ptr={q:digest((DATA if q=='historical' else DATA/q)/'current.json') for q in PINS}
            def unavailable(self,role,pin):
                if role=='personal':raise FileNotFoundError('fixture during health check')
                return ordinary(self,role,pin)
            ordinary=Recheck.purpose
            with patch.object(Recheck,'purpose',unavailable):
                held=Recheck().run()
            require(held[OPTIONS['personal']]!='一致' and held[OPTIONS['sec']]=='一致' and held['当期缺件']=='一致','isolation')
            done.append('personal missing with independent SEC still available')
            restored=Recheck().run()
            require(len(restored)==11 and all(v=='一致' for v in restored.values()),'recovery')
            done.append('offline restored')
            require(all(digest((DATA if q=='historical' else DATA/q)/'current.json')==h for q,h in ptr.items()),'real pointers')
            done.append('no state change')
    verify_sources(src.pins)
    require(len(done)==len(set(done)),'test IDs')
    result=dict(schema='02-local-verification/1',inputs=src.pins,tests=done,policies='in-memory test only',actual_request_budget=0,
                schedule_created=False,external_requests=0,returns_read=False,signal_issued=False,
                pointers=ptr,actual_recovery='injected failure restored in the next read',post_checks=restored)
    out=DATA/'health-tests.json'
    with locked(MVP,True):
        if not out.exists():put(out,encode(dict(result,checked=utc())))
        doc=json.loads(out.read_bytes())
        doc.pop('checked')
        require(doc==result,'receipt drift')
        print('test controls',len(done),'working groups',len(restored),digest(out))
if __name__=='__main__':run()
