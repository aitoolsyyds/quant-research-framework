"""Small synthetic fixtures only. No quote containers or production formulas."""
from pathlib import Path
import tempfile,json,copy
import numpy as np
import supplement as s
r=json.loads((s.HERE/'REQUEST.json').read_bytes());core=s.load_module(r['code']['supply'],'_test_frozen_supply')
cal=[dict(period_id='2010-12-30',input_ready_at='2010-12-31T21:00:00+00:00'),dict(period_id='2010-12-31',input_ready_at='2011-01-03T21:00:00+00:00')]
def raw(**kw):
 q=dict(native_security_id=s.NATIVE,source_namespace_id=1,published_at=None,available_at=None,origin='REAL',date='2010-12-31',source_row_id=77,field_issue_mask=0,assumed_available_at=cal[1]['input_ready_at'],open=2.,high=3.,low=1.,close=2.5,volume=100.)
 q.update(kw)
 for f in s.FIELDS:q[f+'_purpose_quality_ready']=((q['field_issue_mask']&core.PRICE_MASKS[f])==0)
 return q
def project(rows):
 a=s.populate_row(rows,cal,core,complete_frame_proof=True);s.verify_row(rows,cal,core,*a[:3],complete_frame_proof=True);return a
def reject(fn):
 try:fn()
 except (ValueError,AssertionError):return
 raise AssertionError('EXPECTED_REJECTION')
results=[]
a=project([]);assert np.isnan(a[0]).all() and (a[1]==0).all() and (a[2]==-1).all();results.append('complete-frame absence is nan/state0/ordinal-1')
a=project([raw(close=None)]);assert a[1][1,3]==2 and np.isnan(a[0][1,3]) and a[2][1]==77;results.append('real NULL retained with physical ordinal')
a=project([raw(field_issue_mask=1)]);assert a[1][1,0]==3 and a[1][1,3]==1;results.append('field-specific quality preserved')
a=project([raw(assumed_available_at='2011-01-04T21:00:00+00:00')]);assert (a[1][1]==6).all();results.append('late availability remains HELD')
reject(lambda:project([raw(native_security_id=4)]));results.append('wrong native rejected')
reject(lambda:project([raw(),raw()]));results.append('duplicate observation rejected')
reject(lambda:s.populate_row([],cal,core,complete_frame_proof=False));results.append('absence without frame closure rejected')
q=raw();q['open_purpose_quality_ready']=False;reject(lambda:project([q]));results.append('mask and role flag drift rejected')
with tempfile.TemporaryDirectory(dir=s.HERE,prefix='synthetic_') as td:
 p=Path(td);files={}
 for name,dtype,shape in [('values','<f8',(2,2,5)),('states','u1',(2,2,5)),('source_ordinals','<i8',(2,2))]:
  value=np.arange(np.prod(shape),dtype=dtype).reshape(shape);np.save(p/(name+'.npy'),value);files[name]=s.pin(p/(name+'.npy'))
 before={k:Path(v['path']).read_bytes() for k,v in files.items()};a=project([raw()]);refs,proof=s.append_arrays(files,a[:3],p/'new')
 for name in files:assert Path(files[name]['path']).read_bytes()==before[name]
 for ref in refs:
  name=Path(ref['path']).stem;new=np.load(ref['path']);old=np.load(files[name]['path']);assert new[:-1].tobytes()==old.tobytes() and Path(ref['path']).stat().st_ino!=Path(files[name]['path']).stat().st_ino
 results.append('independent files preserve all old payload bytes and old file hashes')
 reject(lambda:s.append_arrays(files,a[:3],p/'new'));results.append('existing output refused')
 result=dict(status='SYNTHETIC_BEHAVIOR_TESTS_PASSED',cases=results,count=len(results),real_quote_payload_read=False,production_formula_executed=False,real_supplement_QA=False,effects=False)
(s.HERE/'TEST_RESULTS.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result))
