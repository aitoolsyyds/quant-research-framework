"""Cheap public interface regressions. No paid values or actual REAL computation."""
from copy import deepcopy
from pathlib import Path
from fractions import Fraction
from decimal import Decimal
import os,json,sys,math
sys.dont_write_bytecode=True
import dispatcher as api
from support import catalog,digest,canonical,H,READS
from family_adapters import InMemoryContextFactory,state
from public_smoke import BUILDERS,T,SIGNAL
import beta_facade
checks=[]
def ck(n,v):assert v,n;checks.append(n)
class Never:
 calls=0
 def describe(self,b):self.calls+=1;raise AssertionError('NO_LOADER_EXPECTED')
 def fingerprint(self,b):self.calls+=1;raise AssertionError('NO_LOADER_EXPECTED')
 def prepare(self,b):self.calls+=1;raise AssertionError('NO_LOADER_EXPECTED')

# Exact527 sources and578 actual native component/field selectors, skip6 remain outside.
C=catalog();ck('catalog527_exact_nooverlap',len(C['records'])==527 and sum(len(v)for v in C['sets']['sets'].values())==527 and len(set().union(*(set(v)for v in C['sets']['sets'].values())))==527)
ck('native578_component_contracts',sum(len(r['components'])for r in C['records'].values())==578 and all(r['component_schema']['kind']in ['EXPORTED_NATIVE_COMPONENT_ID','NATIVE_SCALAR_FIELD_SELECTOR']for r in C['records'].values()))
headers={bid:api.header(bid,['ARTIFICIAL:ADMISSION'],input_hash='PUBLIC_METADATA_ONLY',reference_manifest='PUBLIC_NO_VALUE_BODY')for bid in C['batches']};meta=api.scope(headers);qs=[]
for sid in C['records']:
 q=api.request(sid,meta);q['source_version']={'WRONG':'publicnegative'};qs.append(q)
f=Never();out,receipt=api.calculate_real(qs,f,meta);ck('all527_wrongversion_rejected_before_factory',len(out)==578 and all(r['state']=='REJECTED'and r['raw_value']is None for r in out)and f.calls==0)
for sid in C['sets']['skip6']:
 try:api.request(sid,meta)
 except ValueError:pass
 else:raise AssertionError('skipadmitted:'+sid)
ck('skip6_not_silently_aliased',True)
# Caller cannot use request() to legitimize foreign IDs in REAL fixed scope. Metadata-only rejection, no REAL values.
bid='PRICE265';frozen=C['real_scope_bindings'][bid];hh=api.header(bid,['SHARADAR:999999999'],origin='REAL',input_hash='METADATA_NEGATIVE',reference_manifest=frozen['reference_manifest']);real=api.scope({bid:hh},origin='REAL');q=api.request('TALIB::SMA',real);f=Never();out,r=api.calculate_real([q],f,real);ck('REAL_foreign_ID_rejected_before_factory',f.calls==0 and all(x['state']=='REJECTED'for x in out)and not r['actual_REAL_execution'])
# Exact source-specific long11 exception; no broader long-ID admission.
bid='MONTH56';fr=C['real_scope_bindings'][bid];sid=next(iter(fr['output_ids_by_source']));hh=api.header(bid,fr['output_ids'],origin='REAL',input_hash='META',reference_manifest=fr['reference_manifest']);mm=api.scope({bid:hh},origin='REAL');q=api.request(sid,mm)
try:api.validate_context(q,C['records'][sid],hh,mm)
except ValueError:ck('missing_signed_long11_ID_rejected',True)
else:raise AssertionError('missinglong')
# Actual input and prepared hashes, not nonempty strings supplied by caller.
payload=dict(data_origin=T,n=1);hh=api.header('PRICE265',['ARTIFICIAL:X'],input_hash='WRONG_NONEMPTY',reference_manifest='PUBLIC_DECLARED');mm=api.scope({'PRICE265':hh});fac=InMemoryContextFactory({'PRICE265':hh},{'PRICE265':lambda p:dict(_d46_prepared_payload=p)},{'PRICE265':payload})
try:api.calculate_real([api.request('TALIB::SMA',mm)],fac,mm)
except ValueError as e:ck('actual_input_hash_mismatch_before_prepare','ACTUAL_INPUT_HASH'in str(e)and not fac.prepare_counts)
else:raise AssertionError('badinputhash')
hh=api.header('PRICE265',['ARTIFICIAL:X'],input_hash=digest(payload),reference_manifest='PUBLIC_DECLARED');mm=api.scope({'PRICE265':hh});fac=InMemoryContextFactory({'PRICE265':hh},{'PRICE265':lambda p:dict(_d46_prepared_payload=dict(data_origin=T,n=9))},{'PRICE265':payload})
try:api.calculate_real([api.request('TALIB::SMA',mm)],fac,mm)
except ValueError as e:ck('actual_prepared_hash_mismatch','PREPARED_HASH'in str(e))
else:raise AssertionError('badpreparedhash')
# Native output metadata is checked before canonical fields are filled.
hh=api.header('PRICE265',['SHARADAR:990001'],input_hash='PUBLIC',reference_manifest='PUBLIC');mm=api.scope({'PRICE265':hh});q=api.request('TALIB::SMA',mm);rec=C['records'][q['source_id']]
native=dict(source_id=q['source_id'],source_version=q['source_version'],project_version=q['project_version'],origin='REAL',test_only=True,security_id=q['security_ids'][0],raw=2.,status='FINITE',signal_available_at=SIGNAL,latest_input_available_at=SIGNAL)
for field,value in [('source_id','WRONG'),('source_version','WRONG'),('project_version','WRONG')]:
 x=dict(native,**{field:value});z=api.normalize(q,rec,x,mm,hh,q['components'][0]);ck('native_'+field+'_not_overwritten_to_success',z['state']=='REJECTED'and z['raw_value']is None and z['native_binding_evidence'][field]==value)
x=dict(native,status='FINITE_UNKNOWN_PLUGIN');z=api.normalize(q,rec,x,mm,hh,q['components'][0]);ck('unknown_FINITE_prefix_is_HELD',z['state']=='HELD'and z['raw_value']is None)
for origin in ['ARTIFICIAL','ARTIFICIAL_SYNTHETIC']:
 x=dict(native,origin=origin);mr=dict(mm,origin='REAL');z=api.normalize(q,rec,x,mr,hh,q['components'][0]);ck('no_'+origin+'_to_REAL_relabel',z['state']=='REJECTED'and z['raw_value']is None)
x=dict(native,latest_input_available_at='2021-01-05T21:00:00+00:00');z=api.normalize(q,rec,x,mm,hh,q['components'][0]);ck('future_required_clock_no_relaxation',z['state']=='HELD')
x=dict(native,latest_input_available_at=None);z=api.normalize(q,rec,x,mm,hh,q['components'][0]);ck('missing_clock_no_signal_fallback',z['state']=='HELD'and z['latest_input_available_at']is None)
# Counterfactual Beta proof-origin rejection precedes numerical beta_window.
try:beta_facade.calculate('OSAP:2026.10:BetaTailRisk',dict(module=None,reference_proof={'origin':T},_d46_input_origin='REAL'),['SHARADAR:1'],'202012',SIGNAL,'REAL')
except ValueError as e:ck('Beta_publicproof_cannot_bypass_REAL_domain','ORIGIN_MISMATCH'in str(e))
else:raise AssertionError('prooforigin')
# One shared invocation across all8 families, different native DTOs, one prepare per family.
headers={};payloads={};builders={};sids=[]
for bid,builder in BUILDERS.items():
 ids,p,b,ss=builder();headers[bid]=api.header(bid,ids,input_hash=digest(p),reference_manifest='SYNTHETIC_DECLARED_COMPLETE_'+bid);payloads[bid]=p;builders[bid]=b;sids+=ss
m=api.scope(headers);fac=InMemoryContextFactory(headers,builders,payloads);qs=[api.request(s,m)for s in sids];before=canonical(qs);rows,r=api.calculate_real(qs,fac,m);ck('mixed8_actual_entry_no_allHELD',len(fac.prepare_counts)==8 and all(n==1 for n in fac.prepare_counts.values())and all(any(x['state']=='FINITE'for x in rows if C['records'][x['source_id']]['batch_id']==bid)for bid in headers));ck('all_declared_keys_native_types',len(rows)==sum(len(api.rows_expected(q))for q in qs)and r['expected_keys']==r['actual_keys']);ck('requests_not_mutated',canonical(qs)==before)
# Literal checks use only new generated fixture values, never old accepted factor answers.
fin=[x for x in rows if x['state']=='FINITE']
for x in rows:
 if x['raw_value']is not None:
  ck('declaredtype:'+x['raw_kind'],type(x['raw_value'])is int if x['raw_kind']=='integer'else isinstance(x['raw_value'],Fraction)if x['raw_kind']=='rational_exact'else isinstance(x['raw_value'],Decimal)if x['raw_kind']=='decimal80_text'else type(x['raw_value'])is float)
 if x['source_id']=='JKP153:cash_at':ck('literal_cash_at_1_10',x['raw_value']==Fraction(1,10))
 if x['source_id']=='JKP153:op_at':ck('literal_op_at_4Q_4_5',x['raw_value']==Fraction(4,5))
 if x['source_id']=='OSAP:2026.10:BetaTailRisk':ck('literal_beta2_or3',abs(x['raw_value']-(2 if x['security_id'].endswith('401')else 3))<1e-10)
 if x['source_id']=='OSAP:2026.10:RDAbility'and x['security_id'].endswith(('305','306')):ck('literal_RD1_or2',abs(x['raw_value']-Decimal(1 if x['security_id'].endswith('305')else 2))<Decimal('1e-60'))
# Reverse mixed module/call order: stable value/state/clock/type, reference pools unchanged.
fac2=InMemoryContextFactory(headers,builders,payloads);rows2,r2=api.calculate_real(list(reversed(qs)),fac2,m)
def signature(xs):return {(x['source_id'],x['component_id'],x['security_id']):(x['raw_value'],x['raw_kind'],x['state'],x['latest_input_available_at'])for x in xs}
ck('mixed8_reverse_order_value_state_clock_equal',signature(rows)==signature(rows2))
(H/'public_mixed_rows.json').write_text(json.dumps(rows,ensure_ascii=False,indent=2,default=str)+'\n');(H/'public_boundary_result.json').write_text(json.dumps(dict(status='PASS_PUBLIC_BOUNDARIES_AND_MIXED8_ACTUAL_CALCULATE',PID=os.getpid(),checks=checks,registry_sources=527,declared_components=578,actual_sources=len(sids),actual_rows=len(rows),finite_rows=len(fin),first_receipt=r,reverse_receipt=r2,REAL_value_reads=0,actual_REAL_component_calls=0,metadata_counterfactual_REAL_tests_only=True),ensure_ascii=False,indent=2,default=str)+'\n');print('PUBLIC_BOUNDARIES_MIXED8_PASS',os.getpid(),len(checks),len(rows),len(fin),flush=True)
