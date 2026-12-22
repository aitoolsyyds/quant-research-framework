from pathlib import Path
import json,hashlib
H=Path(__file__).resolve().parent;A=H.parent/'A_REAL月龄FAMBeta三项接入_v46'
b=(A/'delivery_manifest.json').read_bytes();assert hashlib.sha256(b).hexdigest()=='6b1634a0992fd242cfbd10638eb2e6db9facb4d463c53d2c2af0e5d4cdd7b078';m=json.loads(b);by={r['path']:r for r in m['files']};p=json.loads((A/'age_fam_input_plan.json').read_text())
def rec(path,domain):
 r=by[str(path)];assert path.stat().st_size==r['bytes'];return dict(path=str(path),bytes=r['bytes'],sha256=r['sha256'],domain=domain)
refs=[rec(A/'prepared/age_fam_context_REAL.parquet','input'),rec(A/'qualification_context.json','input')];refs.append(dict(**p['target_pool'],domain='input'))
for r in p['monthly_parts']:
 if r['bucket'] in [11,17,29]:refs.append(dict(path=r['path'],bytes=r['bytes'],sha256=r['existing_checksum'],domain='source_sample',bucket=r['bucket'],columns=r['columns']))
for n in ['age_REAL.json','fam_REAL.json','age_fixed3_REAL.json']:refs.append(rec(A/n,'comparison'))
assert sum(r['bytes'] for r in refs if r['domain']=='source_sample')<=8*1024**2
assert sum(r['bytes'] for r in refs if r['domain']=='input')<=64*1024**2
assert sum(r['bytes'] for r in refs if r['domain']=='comparison')<=64*1024**2
scope=dict(status='FROZEN_EXACT_QA_SCOPE',producer_manifest=dict(path=str(A/'delivery_manifest.json'),bytes=len(b),sha256=hashlib.sha256(b).hexdigest()),producer_root=str(A),month='2020-12',decision_at=p['decision_at'],source_ids=p['source_ids'],project_versions=p['project_versions'],readset=refs,budgets=dict(input=64*1024**2,comparison_and_public_metadata=64*1024**2,source_sample=8*1024**2,RSS=1024**3,output=32*1024**2,threads=2),source_sample_bytes=sum(r['bytes'] for r in refs if r['domain']=='source_sample'),metadata_note='Initial code/manifest/plan/footer inspection only; not a full numeric body read. Managed payloads below once samebufferSHAdecode. Source samples buckets11/17/29 chosen from originalfixed3 IDs, before outcomes. NoBeta/oldanswers/originaldaily.',output_compare_only_after_own_answers_frozen=True,own_answer_method='oracle.py scalar sorting and Fraction independent; no producer import',math_tolerance='abs1e-12+rel1e-10 fixed before producerbody',effects=0)
(H/'scope.json').write_text(json.dumps(scope,ensure_ascii=False,indent=2)+'\n');print('SCOPE',sum(r['bytes'] for r in refs),scope['source_sample_bytes'])
