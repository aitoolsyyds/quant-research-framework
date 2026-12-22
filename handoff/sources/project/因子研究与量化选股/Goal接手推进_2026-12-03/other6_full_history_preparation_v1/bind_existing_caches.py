"""Bind existing64 quote-cache metadata once; never read quote payloads."""
from pathlib import Path
import json,hashlib
HERE=Path(__file__).resolve().parent;NUM=HERE.parents[1]/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'

def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
def exact(ref):
 p=Path(ref['path']);actual=pin(p);assert actual['bytes']==ref['bytes'] and actual['sha256']==ref['sha256'];return json.loads(p.read_bytes())
def normalize(ref):return {k:ref[k] for k in ['path','bytes','sha256']}
def main():
 records=[];issues=[]
 for bucket in range(64):
  root=NUM/('A_首完整桶年共享输入与薄接入_v73/bucket08_input_v1' if bucket==8 else f'D_其余63桶价量共享缓存准备_v74/bucket_{bucket:02d}_input_v1')
  complete_ref=pin(root/'INPUT_COMPLETE.json');complete=exact(complete_ref);controls={Path(r['path']).name:normalize(r) for r in complete['controls']};index_ref=controls['native_index.json'];index=exact(index_ref)
  groups=complete['source_groups'];parts={r['facts']['path']:normalize(r['facts']) for r in groups};assert len(parts)==len(groups)
  for path,ref in parts.items():assert Path(path).resolve()==Path(path) and Path(path).is_relative_to(root/'parts') and Path(path).stat().st_size==ref['bytes']
  observed=index['observations'];frames=[w for info in observed.values() for w in info['windows']];assert len(frames)==len({(w['path'],w['cache_row_group']) for w in frames})
  for w in frames:assert w['path'] in parts and parts[w['path']]['sha256']==w['part_sha256']
  absent=complete['natives_without_observations'];nonempty={n:v for n,v in observed.items() if v['windows']}
  assert not set(nonempty)&set(map(str,absent)) and len(nonempty)+len(absent)==complete['candidate_natives']
  if bucket==8:assert set(observed)-set(nonempty)==set(map(str,absent)) and all(v['observations']==0 for n,v in observed.items() if n not in nonempty)
  assert all(int(n)%64==bucket for n in observed) and all(n%64==bucket for n in absent)
  public=complete['public_references'];calendar=next(normalize(r) for name,r in public.items() if name.endswith('.gz'));assert calendar['sha256']=='da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14'
  if bucket==8:
   # A73 has an older index contract. Record the exact gap rather than invent fields.
   missing=[k for k in ['natives_without_observations','native_coverage_unresolved','duplicate_native_date_rows','blocking_input_issues'] if k not in index]
   issues.append(dict(bucket=bucket,kind='A73_LEGACY_INDEX_FIELDS_REQUIRE_PROVEN_MAPPING',missing=missing,complete_absence_evidence=complete_ref))
  else:assert index['blocking_input_issues'] is False and index['native_coverage_unresolved']==[] and index['duplicate_native_date_rows']==0 and index['natives_without_observations']==absent
  census=controls.get('native_census.json')
  if census:
   c=exact(census);actual={str(r['native']) for r in c['rows']};expected=set(observed)|set(map(str,absent))
   if bucket in (27,30):
    special=str(641563 if bucket==27 else 641950);assert expected-actual=={special} and not actual-expected
    issues.append(dict(bucket=bucket,kind='ORDINARY_CENSUS_EXCLUDES_EXPLICIT_OVERLAY_NATIVE',native=int(special),ordinary_census=census,full_cohort_evidence=complete_ref))
   else:assert actual==expected
  records.append(dict(bucket=bucket,root=str(root),input_complete=complete_ref,native_index=index_ref,census=census,calendar=calendar,parts=list(parts.values()),candidate_natives=complete['candidate_natives'],known_absent=len(absent),frames=len(frames),encoded_full_cache_bytes=sum(r['bytes'] for r in parts.values()),prepared_index_contract='A73_LEGACY' if bucket==8 else 'D74',actual_frame_content_quality_rechecked=False))
 assert len(records)==64
 report=dict(status='EXISTING64_CACHE_METADATA_AND_FRAME_LINKS_BOUND_NOT_INPUT_CONTENT_ACCEPTANCE',records=records,issues=issues,quote_payload_opens=0,new_quote_materialization=0,formula_calls=0,effects=False)
 with (HERE/'CACHE64_METADATA.json').open('x') as f:json.dump(report,f,ensure_ascii=False,indent=2);f.write('\n')
 print(json.dumps(dict(buckets=64,containers=sum(len(r['parts']) for r in records),issues=issues,quote_payload_opens=0,effects=False),ensure_ascii=False))
if __name__=='__main__':main()
