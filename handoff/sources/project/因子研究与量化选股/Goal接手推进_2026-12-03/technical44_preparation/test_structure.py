"""Small structural fixtures only; no financial source or numerical kernel execution."""
from copy import deepcopy
from prepare import projected_binding
from adapter import validate_source,ANNUAL

def tests():
    binding=dict(schedule='old',input='fixed-input',mode='prepared_real',format='NATIVE_SHARED_COMPACT_V1',chunk_days=4,scope=[122988])
    original=dict(native_schedule={'122988':dict(days=['2010-01-04','2010-01-05'])})
    source=dict(native=122988,dates=original['native_schedule']['122988']['days'],keys=632,output_root=str(ANNUAL/'capacity_122988_2010'),expected_binding=projected_binding(binding,122988,original['native_schedule']['122988']['days']))
    validate_source(source,original,binding)
    failures=0
    for field,value in [('dates',['2010-01-05']),('keys',316),('output_root','/tmp/unapproved'),('expected_binding',source['expected_binding']|{'schedule':'drift'})]:
        candidate=deepcopy(source);candidate[field]=value
        try:validate_source(candidate,original,binding)
        except ValueError:failures+=1
        else:raise AssertionError('Failed to reject '+field)
    assert failures==4
    return dict(valid_projection=True,date_key_root_binding_drift_rejected=4,numerical_calculation=False)
if __name__=='__main__':print(tests())
