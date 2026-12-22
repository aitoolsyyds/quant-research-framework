"""Actual original PublicInputs.session + original SourceSink, no numeric API."""
from pathlib import Path
from types import SimpleNamespace
import sys,json,hashlib,time
H=Path(__file__).resolve().parent;sys.path.insert(0,str(H));import bridge as B
cfg,p=B.config();ns,_,_,proof=B.bound('partial69');guard=ns['guard'];snap=guard.budget_metadata
assert B.V2 in snap.roots and H in snap.roots and set(B.O.B.budget(p).roots)<=set(snap.roots)
base=B.remaining(B.stage_scope('partial69'),p,'compute');storage=B.remaining(B.stage_scope('inspect94'),p,'inspect');assert storage['already_used_seconds']==0 and not storage['charged_sources']
assert base['already_used_seconds']==5.216391958994791 and base['remaining_seconds']==7194.783608041005 and cfg['prior_compute_charge']in base['charged_sources']
public_source=B.G.parent/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_PRICE265跨日期人工供给_v62/scoped.py';scoped=B.load(public_source,'_original_public_session_v3_fixture');public=scoped.PublicInputs();sinkmod=B.load(B.O.S/'sink.py','_original_source_sink_scoped_fixture')
root=H/('public_scope_fixture_'+str(time.time_ns()));root.mkdir(exist_ok=False)
keys=['period_id','security_id','source_id','component_id'];line=lambda r:json.dumps(r,sort_keys=True,separators=(',',':'),allow_nan=False).encode()+b'\n';wire=lambda r:json.dumps(r,sort_keys=True,separators=(',',':'),allow_nan=False).encode()
codec=SimpleNamespace(KEY=keys,fiscal=SimpleNamespace(line=line),wire=wire,raw_payload=lambda r:['FIXTURE',None]);expected={('FIXTURE_DAY','FIXTURE_SECURITY','FIXTURE_SOURCE','FIXTURE_COMPONENT')};sink=sinkmod.SourceSink(codec,root/'sources',expected)
row=dict(zip(keys,next(iter(expected))));row['status']='SOURCE_NULL';before=guard(p);blocked=0
with public.session():
 try:(B.G/'technical_recursive77_recovery_queue_v3/SCOPE_INDEX.json').read_bytes()
 except ValueError as e:assert str(e).startswith('Unlisted public dependency:');blocked+=1
 else:raise AssertionError('ORIGINAL_WHITELIST_WAS_RELAXED')
 # Actual callback path around source sink save inside the original restricted reader.
 first=guard(p);sink('FIXTURE_SOURCE','FIXTURE_DAY',[row]);after=guard(p)
assert blocked==1 and public.pins=={} and not public.reads and len(sink.entries)==1 and after>before and first==before
assert not(H/'attempts').exists()and not(H/'ROOT_SELECTION.json').exists()
# old failure/source charge still byte-identical; wrong owner remains rejected.
B.checked(cfg['prior_compute_exit']);B.checked(cfg['prior_compute_charge']);B.checked(cfg['prior_version_release']);rejected=0
try:B.remaining(H/'wrong_owner',p,'compute')
except AssertionError:rejected+=1
else:raise AssertionError('WRONG_OWNER_ACCEPTED')
result=dict(status='REAL_ORIGINAL_PUBLIC_SESSION_AND_SOURCE_SINK_GUARD0_NO_FORMULA',public_reader_source=B.pin(public_source),whitelist_unchanged=True,direct_scope_index_read_still_rejected=blocked,public_pins_added=0,inside_scope_guard_content_reads=0,original_source_sink_saved_then_actual_stat=True,bytes_before=before,bytes_after=after,annual_cap=256<<20,old_failed_v2_root_counted=True,new_root_counted=True,prior_failed_seconds=base['already_used_seconds'],remaining_compute_seconds=base['remaining_seconds'],real_prior_charge=cfg['prior_compute_charge'],metadata_fixture_only=True,formula_calls=0,negative_wrong_owner=rejected)
B.save(H/('PUBLIC_SESSION_TEST_RESULT_'+str(time.time_ns())+'.json'),result);print(json.dumps(result))
