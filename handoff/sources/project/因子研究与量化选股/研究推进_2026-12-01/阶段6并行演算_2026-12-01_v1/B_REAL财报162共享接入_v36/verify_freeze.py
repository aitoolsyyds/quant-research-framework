"""Own-output readback/binding only; no source/prepared/cache input reread."""
from pathlib import Path
from fractions import Fraction as F
from collections import Counter
from datetime import datetime,timezone
import json,hashlib,os,importlib.util
H=Path(__file__).resolve().parent;RUN=H/'actual_run_v4';N=H.parent
p=N/'B_阶段6统一调用_v18/output_handling.py';s=importlib.util.spec_from_file_location('B36_final_sink',p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);sink=m.OutputRoot(H,64*1024**2)
checks=Counter();bad=[];readbytes=0

def load(p):
 global readbytes
 p=Path(p);assert p.is_relative_to(H);b=p.read_bytes();readbytes+=len(b);return json.loads(b)
def ck(ok,k,detail=None):
 checks[k]+=1
 if not ok:bad.append(dict(check=k,detail=detail))
def put(n,x):return sink.write_json(n,x)
result=load(RUN/'result.json');deps=load(RUN/'dependencies.json');rows=[];pins=[]
for p in sorted(RUN.glob('source_*.json')):
 b=p.read_bytes();readbytes+=len(b);a=json.loads(b);rows.extend(a);pins.append(dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest()))
expected={(sid,'SHARADAR:'+str(pid),'202012')for sid in result['per_source']for pid in[107345,108317,108939,199059,165518]}
ck(len(rows)==810 and len({(r['source_id'],r['security_id'],r['period_id'])for r in rows})==810,'810_unique');ck({(r['source_id'],r['security_id'],r['period_id'])for r in rows}==expected,'810_exact_set');ck(len(result['per_source'])==162,'162_sources');ck(Counter(r['state']for r in rows)=={'FINITE':553,'SOURCE_NULL':49,'HELD':208},'state_counts')
for r in rows:
 key=r['source_id'],r['security_id'],r['period_id'];ck(r['origin']=='REAL'and r['native_security_id']==int(r['security_id'].split(':')[1])and r['score']is None and r['actual_published_at']is None and r['actual_available_at']is None,'REAL_identity_clockflags',key);ck(r['raw_kind']=='rational_exact','declared_raw_kind',key)
 if r['state']=='FINITE':ck(r['raw_exact']is not None and F(r['raw_exact'])==F(int(r['raw_numerator']),int(r['raw_denominator'])),'exact_rational_decode',key)
 else:ck(r['raw_exact']is None and r['raw_numerator']is None and r['raw_denominator']is None and bool(r['reason']),'NULL_HELD_no_zero',key)
 ck(all(k in deps for k in r['dependency_ids']),'dependency_index_closed',key)
 clocks=[datetime.fromisoformat(d[f])for rid in r['dependency_ids']for d in[deps[rid]]for f in['native_assumed_available_at','model_anchor_next_session_close']if d.get(f)]
 ck(r['latest_input_available_at']==(max(clocks).isoformat()if clocks else None),'max_dependency_clock',key)
 if r['state']=='FINITE':ck(all(c<=datetime.fromisoformat(r['signal_available_at'])for c in clocks),'finite_before_signal',key)
 if r['source_id']in['JKP-EXT251:ap_days','JKP-EXT251:inv_days','JKP-EXT251:rec_days','JKP-EXT251:cash_conversion']:ck(r['output_unit']=='DAYS','days_units',key)
 ck(r['input_manifest_sha256']=='9fe15adf5630ee065b5cab4a92d7a3924c3f75c967bef00cc9019db2366389b6','actual_input_manifest_not_basis_hash',key)
for p in RUN.glob('native_batch_*.json'):
 a=load(p);ck(len(a['rows'])==162,'native162_atomic_batch',str(p))
code=load(H/'CODE_READY_v4.json')
for e in code['code_pins']:
 p=Path(e['path']);b=p.read_bytes();readbytes+=len(b);ck(len(b)==e['bytes']and hashlib.sha256(b).hexdigest()==e['sha256'],'active_code_binding',str(p))
by=result['per_source'];finiteids=sorted(s for s,x in by.items()if x['states'].get('FINITE',0));nofinite={s:x for s,x in by.items()if not x['states'].get('FINITE',0)}
put('exact_coverage_v4.json',dict(source_ids=sorted(by),sources=162,request_keys=810,finite_source_ids=finiteids,finite_source_count=len(finiteids),no_finite_sources=nofinite,no_claim='No new mathcount; this is fixedREAL bridge execution, not allhistory/allparams/universal suppliedcontexts or effectiveness'))
ledger=load(RUN/'input_read_ledger.json');audits=[load(H/f'recovery_observed_open_audit_v{i}.json')for i in[2,3,4]]
meta_known=50330044+13367507+sum(a['metadata_full_open_conservative_upper_bound']for a in audits)
resource=dict(active_peak_RSS_bytes=result['peak_RSS_bytes'],RSS_cap=1073741824,whole_output_root_bytes_now=sink.used(),output_cap=64*1024**2,original_source_payload_bytes=15536696,original_source_opens=124,source_payload_cap=32*1024**2,local_checkpoint_recovery_runs=[dict(version='v3',bytes=15536696,opens=124),dict(version='v4',bytes=15536696,opens=124)],cumulative_physical_payload_bytes=46610088,private_source_reopens_after_first_read=0,metadata_original_cap_before_revision=33554432,metadata_original_phase='NONCOMPLIANT_REPEATED_PUBLIC_PREFLIGHT_RECORDED_NOT_REWRITTEN',metadata_revised_cumulative_cap=134217728,metadata_known_metered_lower_plus_fullopen_conservative_charges=meta_known,earlier_additional_unmetered_metadata='UNKNOWN; includes early manual reads and initial import-side reads; estimates retained separately, no exacttotalPASS',metadata_remaining_to_cap_before_unmetered=134217728-meta_known,metadata_budget_status='ESTIMATED_WITH_UNMETERED_EARLY_GAP_NOT_EXACT_TOTAL_CERTIFIED',active_result_source_math='None ofthese resource statements certify effectiveness')
put('resource_accounting_v4.json',resource)
put('output_readback_v4.json',dict(status='PASS_SCOPED_OWN_OUTPUT_READBACK'if not bad else'ISSUES',PID=os.getpid(),actual_exit=0 if not bad else 1,checks=checks,findings=bad,own_output_read_bytes=readbytes,source_input_reads=0,pins=pins,source_count=162,rows=810,states=Counter(r['state']for r in rows)))
print(json.dumps(dict(PID=os.getpid(),checks=sum(checks.values()),findings=len(bad),finite_sources=len(finiteids),no_finite_sources=len(nofinite),root_bytes=sink.used(),meta_known=meta_known),ensure_ascii=False))
assert not bad
