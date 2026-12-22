"""Exact old A-minus-B supplementary scope and input-window metadata; no numerical work."""
from pathlib import Path
import json,hashlib
H=Path(__file__).resolve().parent;G=H.parent;BH=G/'month61_remaining_preparation/bucket_26'
def doc(p):return json.loads(p.read_bytes())
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
s=doc(BH/'prespecified_scope.json');a=doc(Path(s['source_readset']['path']));i=doc(Path(a['input_index']['path']));gap=doc(G/'month61_A_C79_B_oracle_sample_gap_audit_v1/AUDIT.json');keys=sorted(tuple(k)for y in gap['findings']for k in y['missing_A_keys']);assert len(keys)==len(set(keys))==1403
per={};source=set()
for y in gap['findings']:
 p=doc(G/f'month61_remaining_native/runs/month61.26.{y["year"]}/plan.json');source.update(p['exact_scope']['source_ids'])
 for mo,n in y['missing_A_native_months']:
  c=p['exact_scope']['scheduled_clocks'][mo];per.setdefault(n,[]).append(dict(period_id=mo,observation_endpoint=c['observation_endpoint'],score_at=c['signal_available_at']))
frames=[];caps={n:max(x['observation_endpoint']for x in ts)for n,ts in per.items()};paths={r['path']:r for r in a['base_readset']['parts']}
for n,cap in caps.items():
 for w in i['observations'][str(n)]['windows']:
  if w['day_start']<=cap:frames.append(dict(native=n,cap=cap,**w))
parts=[paths[p]for p in sorted({w['path']for w in frames})];originalcaps={n:max([v['selected_native_caps'].get(str(n),'')for v in s['years'].values()])for n in caps};r=dict(status='METADATA_READY_SUPPLEMENT_ONLY_NO_FORMULA_OR_PRODUCTION_RECOMPUTE',keys=[list(k)for k in keys],keys_count=1403,source_ids=sorted(source),per_native=per,caps=caps,old_B_maximum_verified_caps=originalcaps,input_reuse=dict(native110554='Old full-field independent QA/checkpoint through2023-09-29 covers all20 requested anchors; rehash and typed prefix-bound validation required before inheritance.',native113562='Old checkpoint onlythrough2020-03-31; use original full D74 windows through2023-12-29, full frame/hash/namespace/domain/calendar QA required.'),exact_source_frames=frames,exact_prepared_parts=parts,encoded_prepared_bytes=sum(x['bytes']for x in parts),original_B_budgets=doc(BH/'execution_scope.json')['budgets'],original_B_receipt_preserved=pin(BH/'verified_input_v1/input_receipt.json'),original_B_scope_preserved=pin(BH/'prespecified_scope.json'),original_A_gap_evidence=pin(G/'month61_A_C79_B_oracle_sample_gap_audit_v1/AUDIT.json'),input_index=pin(Path(a['input_index']['path'])),original_readset=pin(Path(s['source_readset']['path'])),original_B_public_reference_pins=s['public_reference_pins'],selection_origin='original A production-before-fixed keys; this new supplement is not original B selected sample',formula_implementation='Frozen B101.bootstrap -> B92/B84/B80 input verifier + B71/C76 independent oracle; custom exact per_native/wanted adapter only; no production calculator',comparison='Original B numerical comparison primitives with new exact supplementary expectation/sample binding; actual values read from existing immutable production commits only',fixed_tolerance=dict(abs=1e-12,rel=1e-10),resource_wait='No numerical launch while current CPU idle0%; no budget reset',completed=['exact A-minus-B keyset metadata','original source window/part allowlist metadata','original caps and inherited/new input QA distinction'],not_completed=['new full field/frame input QA for113562 extended anchors','independent expected compute/readback','existing production supplemental sample comparison'],formal_write=False)
assert len(source)==61 and sum(len(v)for v in per.values())==23 and r['encoded_prepared_bytes']<=r['original_B_budgets']['encoded_prepared']
(H/'PLAN.json').write_text(json.dumps(r,ensure_ascii=False,indent=2));print(dict(keys=1403,anchors=23,caps=caps,source_frames=len(frames),parts=len(parts),encoded=r['encoded_prepared_bytes']))
