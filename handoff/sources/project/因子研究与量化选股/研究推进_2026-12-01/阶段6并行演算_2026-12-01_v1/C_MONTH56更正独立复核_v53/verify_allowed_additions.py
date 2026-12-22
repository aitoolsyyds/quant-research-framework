"""Independent metadata-only reconstruction; no A53/B41 implementation executed.
An exact match to the previously verified A53 part SHA proves ALL added values
without reopening the new part. Numeric wire dictionaries/tags are only copied.
"""
from pathlib import Path
import json,gzip,hashlib,os,sys,time,resource
from collections import Counter
H=Path(__file__).resolve().parent;N=H.parent;C=N/'C_统一REAL结果对照_v51';B=N/'B_MONTH56输出说明修正_v41'
CTL=N.parents[1]/'中控/新中控接手_2026-12-01'
def sha(b):return hashlib.sha256(b).hexdigest()
def main():
 start=time.monotonic();reads=[];cache={}
 def read(p,pin=None):
  p=Path(p)
  if str(p)in cache:return cache[str(p)]
  b=p.read_bytes();digest=sha(b);reads.append({'path':str(p),'bytes':len(b),'sha256':digest,'opens':1,'domain':'OWN_C51_CHECKPOINT'if 'verified_buffers'in str(p)else'CONTROL_OR_OWN_RESULT'})
  if pin:assert len(b)==pin['bytes']and digest==pin['sha256']
  cache[str(p)]=b;return b
 result=json.loads(read(H/'result.json'));ledger=json.loads(read(H/'read_ledger.json'));known={r['path']:r for r in ledger['reads']}
 authority_path=CTL/'月窗56输出说明边界代码验收与同值更正放行_v1.json'
 authority=json.loads(read(authority_path))
 assert authority['status']=='PASS_METADATA_BOUNDARY_CODE_PUBLIC_ONLY_REAL_OVERLAY_PENDING'
 assert authority['actual_overlay_release']['allowed_existing_fields']==['unit_basis','project_version']
 manifest_bytes=read(B/'delivery_manifest.json');assert sha(manifest_bytes)==authority['manifest_sha256']=='1a8817fd763a1d6bd612364cc73bff08d3e7ff0969ffe53a5202be0e7759a74c'
 pins={x['relative_path']:x for x in json.loads(manifest_bytes)['files']}
 code=read(B/'output_metadata.py',pins['output_metadata.py']);assert sha(code)==authority['boundary_sha256']=='dcf391e5fecd9492ffa02b286a29cd062084178cb9249ee36eb5781279221617'
 # Static verify the declared set from the frozen code, not executing Boundary.
 import ast
 tree=ast.parse(code);assignment=next(x for x in tree.body if isinstance(x,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='FEATURE_ADDED'for t in x.targets))
 allowed=ast.literal_eval(assignment.value.args[0]);assert set(allowed)=={'metadata_overlay_version','input_role_units','native_component_project_version','native_component_unit','approved_math_project_version'}
 mapping=json.loads(read(B/'metadata_mapping.json',pins['metadata_mapping.json']))
 assert len(mapping['sources'])==56 and mapping['expected_fixed_keys']==179 and mapping['value_changes_allowed']is False
 def buffer(index):
  p=C/'actual_two_v2/verified_buffers'/f'{index:04}.gz';return gzip.decompress(read(p,known[str(p)]))
 oldpart=buffer(273);assert sha(oldpart)==result['parent_part_sha256']
 rows=[json.loads(x)for x in gzip.decompress(oldpart).splitlines()]
 reference=json.loads(buffer(275));ref={(x['source_id'],x['security_id']):x for x in reference}
 keys=set();expected=[];added_counts=Counter();changed=Counter();checks=Counter()
 for old in rows:
  sid=old['source_id'];rule=mapping['sources'][sid];reference_row=ref[(sid,old['security_id'])]
  key=(sid,old['security_id'],old['component_id'],old['period_id']);assert key not in keys;keys.add(key)
  assert int(old['security_id'].split(':')[1])in rule['allowed_native_ids']and old['component_id']in rule['components']
  assert old['source_version']==rule['source_version']==reference_row['source_version']
  assert old['parameters']==rule['parameters']==reference_row['parameters']
  assert old['project_version']==rule['native_project_version']
  assert rule['approved_project_version']==reference_row['project_version']
  assert rule['output_unit']==reference_row['output_unit']
  assert rule['input_role_units']==reference_row['input_role_units']
  assert old['raw_kind']==rule['raw_kind']==reference_row['scalar_kind']
  assert old['unit_basis']==rule['native_unit']
  evidence=old['native_binding_evidence'];native=evidence.get('native_component_project_version',evidence.get('project_version'))
  assert native==rule['native_project_version']
  # Independent assignment of the declared metadata fields. Original exact wire
  # representations are never decoded to float, never transformed numerically.
  new=dict(old)
  updates={'unit_basis':reference_row['output_unit'],'project_version':reference_row['project_version'],
    'metadata_overlay_version':mapping['version'],'input_role_units':reference_row['input_role_units'],
    'native_component_project_version':native,'native_component_unit':old['unit_basis']}
  if sid=='OSAP:2026.10:High52':updates['approved_math_project_version']=reference_row['approved_math_project_version']
  else:assert rule['native_project_version']==rule['approved_project_version']
  new.update(updates)
  assert set(new)-set(old)<=set(allowed)
  for k in old:
   if old[k]!=new[k]:changed[k]+=1;assert k in ('unit_basis','project_version')
  for k in set(new)-set(old):added_counts[k]+=1
  for k in old:
   if k not in ('unit_basis','project_version'):assert type(old[k])is type(new[k])and old[k]==new[k]
  expected.append(new);checks['all_original_fields_except_two_exact']+=1;checks['all_metadata_values_from_mapping_and_native_reference']+=1
 assert len(rows)==len(reference)==len(keys)==179
 assert dict(changed)=={'unit_basis':179,'project_version':3}
 raw=gzip.compress(b''.join((json.dumps(row,ensure_ascii=False,separators=(',',':'),allow_nan=False)+'\n').encode()for row in expected),mtime=0)
 assert len(raw)==79649 and sha(raw)==result['new_part_sha256']=='8da3e23b6ef8a6ac0fa40e6a4d6e28d800c34ca28e34db4d56fbc42b281c3164'
 # Matching the complete verified compressed SHA ties independent expectations to
 # the actual new artifact, including the appended values, without reading it again.
 report={'status':'PASS_APPROVED_BOUNDARY_AND_ALL_ADDED_VALUES_BY_EXACT_FULL_PART_RECONSTRUCTION','pid':os.getpid(),'native_exit':0,'existing_fields_changed':dict(changed),'added_fields':dict(added_counts),'checks':dict(checks),'source_count':len(mapping['sources']),'rows':len(expected),'full_reconstructed_part_bytes':len(raw),'full_reconstructed_part_sha256':sha(raw),'matches_previously_verified_actual_part':True,'reference_units_roles_and_versions_exact':True,'native_version_and_unit_retained_exact':True,'strict_original_literal_condition':'FAIL_RETAINED_IN_RESULT_JSON_EXIT2; extra declared fields existed','approved_boundary_condition':'PASS','production_boundary_executed':False,'mathematical_functions':0,'new_part_reopens':0,'old_original_reads':0,'reads':reads,'read_bytes':sum(r['bytes']for r in reads),'elapsed_s':time.monotonic()-start,'rss_peak_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin'else 1024)}
 (H/'approved_boundary_addendum.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in report.items()if k!='reads'},ensure_ascii=False),flush=True)
if __name__=='__main__':main()
