import sys
sys.dont_write_bytecode=True
from pathlib import Path
from datetime import datetime,timezone
from copy import deepcopy
import json
from consumer import consume
H=Path(__file__).resolve().parent
clock=datetime(2021,1,4,21,tzinfo=timezone.utc)
def row(day,p,ordinal,mask=0):
    return dict(session_date=day,close=p,parquet_physical_ordinal=ordinal,field_issue_mask=mask,
        source_observation_present=True,assumed_available_at=clock,published_at=None,available_at=None,
        fixture_namespace='HIGH52_NULL_BOUNDARY')
a=row('2020-12-30',8.,1);b=row('2020-12-31',None,2,8)
checks=[]
def check(name,rows,state,raw=None,proof=False):
    v=consume(rows,'2020-12',registered_null_evidence=H/'fixture_null_evidence.json' if proof else None,fixture_only=proof)
    assert v['status']==state,(name,v)
    if raw is not None:assert v['raw']==raw,(name,v)
    checks.append({'name':name,'pass':True,'result':v})
check('actual_guard_then_finite', [a,row('2020-12-31',10.,2)],'VALID',1.)
check('proven_source_null_uses_last_nonnull',[a,b],'VALID',1.,True)
check('same_null_without_proof_is_held',[a,b],'INPUT_PURPOSE_HOLD')
c=deepcopy(b);c['field_issue_mask']|=256
check('confirmed_null_cannot_clear_invalid_session',[a,c],'INPUT_PURPOSE_HOLD',proof=True)
c=deepcopy(b);c['assumed_available_at']=datetime(2021,1,5,21,tzinfo=timezone.utc)
check('confirmed_null_cannot_clear_late_clock',[a,c],'INPUT_PURPOSE_HOLD',proof=True)
c=deepcopy(b);c['fixture_namespace']='REAL'
check('fixture_proof_cannot_authorize_real_row',[a,c],'INPUT_PURPOSE_HOLD',proof=True)
check('nan_is_never_source_null',[a,row('2020-12-31',float('nan'),2,8)],'INPUT_PURPOSE_HOLD',proof=True)
check('finite_bad_close_mask_is_not_cleared',[a,row('2020-12-31',10.,2,8)],'INPUT_PURPOSE_HOLD',proof=True)
check('all_current_source_values_confirmed_null',[b],'MISSING_CURRENT_P',proof=True)
c=deepcopy(b);c['source_observation_present']=False
check('grid_absence_not_source_null',[c],'NO_CURRENT_SOURCE_MONTH')
c=deepcopy(b);c['field_issue_mask']|=1
check('unrelated_open_quality_retained_not_close_blocker',[a,c],'VALID',1.,True)
try:consume([a,a],'2020-12')
except ValueError as e:assert str(e)=='DUPLICATE_NATIVE_DATE';checks.append({'name':'duplicate_source_date_rejected','pass':True})
else:raise AssertionError('duplicate accepted')
report={'checks':checks,'count':len(checks),'actual_stage5_guard_calls':len(checks),'real_cache_decodes':0,'original_source_reads':0,'controller_signoff':None}
(H/'test_result.json').write_text(json.dumps(report,indent=2,default=str,allow_nan=False)+'\n')
print(json.dumps({'checks':len(checks),'status':'PASS_ARTIFICIAL_CONSUMER_BOUNDARY','original_source_reads':0}))
