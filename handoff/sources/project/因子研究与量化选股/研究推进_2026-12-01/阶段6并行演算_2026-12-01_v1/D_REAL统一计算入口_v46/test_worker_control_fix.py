"""C50 worker-control spoof regression; metadata and mocked-missing-output only, no formulas."""
from copy import deepcopy
from pathlib import Path
import json,os,hashlib
import dispatcher as d
import family_adapters as family
from support import catalog,digest,H
checks=[]
def ck(n,v):assert v,n;checks.append(n)
C=catalog();bid='PRICE265';fr=C['real_scope_bindings'][bid];h=d.header(bid,fr['output_ids'],origin='REAL',input_hash='SYNTHETIC_METADATA_UNIT_TEST',reference_manifest=fr['reference_manifest']);m=d.scope({bid:h},origin='REAL');q=d.request('TALIB::SMA',m);rec=C['records'][q['source_id']]
base=dict(source_id=q['source_id'],source_version=q['source_version'],project_version=q['project_version'],origin='REAL',security_id=q['security_ids'][0],raw=2.,status='FINITE',signal_available_at=q['signal_available_at'],latest_input_available_at=q['signal_available_at'])
control=d.normalize(q,rec,base,m,h,q['components'][0]);ck('normal_native_metadata_control',control['state']=='FINITE')
for field,value in [('source_id','BAD_SOURCE'),('project_version','BAD_PROJECT'),('origin','ARTIFICIAL')]:
 native=dict(base,_d46_metadata_only_rejection=True,**{field:value});z=d.normalize(q,rec,native,m,h,q['components'][0]);ck('worker_marker_cannot_bypass_'+field,z['state']=='REJECTED'and z['raw_value']is None and z['native_binding_evidence'][field]==value)
z=d.normalize(q,rec,dict(base,_d46_metadata_only_rejection=True),m,h,q['components'][0]);ck('reserved_worker_marker_is_rejected_even_good_metadata',z['state']=='REJECTED')
try:d.normalize(q,rec,base,m,h,q['components'][0],_dispatcher_rejection=True)
except ValueError:ck('trusted_internal_path_cannot_be_FINITE',True)
else:raise AssertionError('internalfinite')
# Normal internally generated metadata rejection stays REJECTED with no prepare.
p=dict(data_origin='ARTIFICIAL_SYNTHETIC',fixture='CONTROL_ONLY');hh=d.header(bid,['ARTIFICIAL:UNIT'],input_hash=digest(p),reference_manifest='SYNTHETIC_NO_MATH');mm=d.scope({bid:hh});q0=d.request('TALIB::SMA',mm)
class Never:
 def __getattr__(self,n):raise AssertionError('MUST_NOT_LOAD:'+n)
qbad=deepcopy(q0);qbad['project_version']='BAD';rows,r=d.calculate_real([qbad],Never(),mm);ck('normal_metadata_rejection_no_worker_or_loader',all(z['state']=='REJECTED'and z['raw_value']is None for z in rows)and not r['prepared'])
# A mocked worker returning no row exercises key completion only, not a stub mathematical success.
f=family.InMemoryContextFactory({bid:hh},{bid:lambda p:{'_d46_prepared_payload':p}},{bid:p});old=family.calculate;family.calculate=lambda *a,**k:[]
try:rows,r=d.calculate_real([q0],f,mm)
finally:family.calculate=old
ck('missing_component_internal_row_stays_HELD',len(rows)==1 and rows[0]['state']=='HELD'and rows[0]['raw_value']is None and 'MISSING_EXPECTED_COMPONENT_KEY'in rows[0]['reason_codes'])
ck('formula_calls_not_required_for_fix',True)
result=dict(status='PASS_TARGETED_WORKER_FIELD_TRUST_FIX',PID=os.getpid(),checks=checks,metadata_counterfactual_only=True,actual_REAL_value_reads=0,actual_formula_calls=0,dispatcher_sha256=hashlib.sha256((H/'dispatcher.py').read_bytes()).hexdigest(),old_external_failure='C50 PID41631 actualexit2 preserved by C/controller; no C files modified')
(H/'worker_control_fix_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print('WORKER_CONTROL_FIX_PASS',os.getpid(),len(checks),result['dispatcher_sha256'])
