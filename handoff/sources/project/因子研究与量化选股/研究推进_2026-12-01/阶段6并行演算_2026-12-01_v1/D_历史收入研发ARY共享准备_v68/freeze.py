from pathlib import Path
import hashlib
import json

H=Path(__file__).resolve().parent
B=H.parent
CTL=B.parents[1]/'中控/新中控接手_2026-12-01'

def pin(p):
 b=p.read_bytes()
 return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def j(p):return json.loads(p.read_bytes())
def save(name,obj):
 with (H/name).open('x') as f:
  json.dump(obj,f,indent=2,ensure_ascii=False);f.write('\n')

def main():
 p=j(H/'projection_plan.json');n=j(H/'node_contract.json')
 t=j(H/'artificial/result.json');m=j(H/'metadata_receipt.json')
 assert len(n['nodes'])==69 and sum(len([e for e in r['uses'] if e['use']=='POSSIBLE_RELEASE_PLUS6_COHORT']) for r in n['nodes'])==48
 assert len(p['D22_overlap_candidates_only'])==18 and len(p['missing_footer_plan'])==22
 assert p['prospective_residual_footer_cap']==1962856 and p['minimum_residual_footer_bytes']==1700712
 assert p['exact_known_bytes']=={'facts':144681976,'quality':9427874,'keys':36346067}
 assert sum(p['original_union_compressed_ceiling'].values())==199887538
 assert m['raw_source_footer_reads']==m['raw_source_page_reads']==0
 assert t['prospective_g5_source_open']==t['old_values_read']==t['formula_calls']==0
 assert len(t['checks'])==21 and t['artificial_source_page_bytes']==11300
 s=CTL/'收入研发V22修正共享输入数据语义中控验收_v1.json'
 d67=B/'D_剩余39共享输入适配_v67/readset.json'
 d22=B/'D_收入研发共享输入_v22'
 save('reuse_certificate.json',dict(
     D67_exact_cache_inventory=pin(d67),D22_active=pin(d22/'active_entry.json'),
     D22_cache_manifest=pin(d22/'cache_files.json'),controller_acceptance=pin(s),
     candidate_nodes=p['D22_overlap_candidates_only'],checklist=[
       'Independently match full per-date historical eligible and native candidate sets at each canonical reference date.',
       'Confirm old ARY projection includes every observable compatible vintage before the exact own cutoff and all scoped unknown rows.',
       'Apply mandatory identity overlay with approved no-parent/ticker-bridge currency semantics and the local field notice.',
       'Read old input blocks only, never factor result vectors, and avoid rescanning previously accepted source cells where proof complete.'
     ], status='CANDIDATE_REUSE_NOT_AUTOMATIC_NATIVE_OR_ASOF_ACCEPTANCE'))
 files={str(q.relative_to(H)):pin(q) for q in sorted(H.rglob('*')) if q.is_file()}
 assert sum(x['bytes'] for x in files.values())<32*(1<<20)
 status='D68_CODE_FROZEN_RESIDUAL_SOURCE_FOOTER_AND_G5_BODY_NOT_RUN'
 save('delivery_manifest.json',dict(status=status,members=files,
     metadata=dict(pid=m['pid'],exit=0,chunk='bfcdaf',known_exact_column_bytes=sum(p['exact_known_bytes'].values())),
     artificial=dict(pid=t['pid'],exit=0,chunk='f49689',checks=21),prior_metadata_attempt=dict(exit=1,chunk='39be41'),
     source_reads=0,formula_calls=0))
 pm=pin(H/'delivery_manifest.json')
 save('CODE_READY.json',dict(status=status,manifest=pm,nodes=69,residual_footers=22))
 assert all(pin(H/q)==v for q,v in files.items())
 print(json.dumps(dict(manifest=pm,files=len(files),bytes=sum(v['bytes'] for v in files.values())),ensure_ascii=False),flush=True)

if __name__=='__main__':main()
