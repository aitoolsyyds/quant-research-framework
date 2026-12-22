from pathlib import Path
import json,hashlib
H=Path(__file__).resolve().parent;G=H.parent;R=G/'technical_recursive77_recovery_queue_v3';V=G/'technical_recursive77_metadata_container_v1';w=V/'original_reader_canonical.jsonl.gz'
def pin(p):
 p=Path(p).resolve();h=hashlib.sha256();n=0
 with p.open('rb')as f:
  for b in iter(lambda:f.read(1<<20),b''):n+=len(b);h.update(b)
 return dict(path=str(p),bytes=n,sha256=h.hexdigest())
def main():
 roots=[R,G/'technical_recursive77_remaining_queue_v2',G/'technical_recursive77_remaining_queue_v1',G/'technical_finite209_remaining_queue_v3',G/'technical_recursive_block248_three_dates_v1',G/'technical_block248_composite_assembly_v1',G/'technical_recursive_20240102_preparation_v1',G/'technical_finite_remaining_queue_v1',G/'technical_finite188_20240103_candidate_v1',G/'technical_finite_date_queue_v1',G/'technical_finite_first8_preparation_v1'];assert not any(w.is_relative_to(r)for r in roots)
 checked=0;references=[]
 for root in roots:
  for p in root.rglob('*'):
   if p.is_file()and p.suffix in['.json','.py']:
    checked+=1
    if str(w)in p.read_text():references.append(str(p))
 # Also check the authoritative original native producer's request/pin control surface.
 own=G/'technical_ns2_production_candidate_v3/scopes/bucket_27/2024/ns1'
 for name in ['PRODUCTION_RELEASE.json','QUEUE.json','requests/109467.json']:
  p=own/name;checked+=1
  if str(w)in p.read_text():references.append(str(p))
 assert not references
 report=dict(status='ENGINEERING_QA_ARTIFACT',artifact=pin(w),purpose='failed diagnostic copy of original Reader canonical output used only as equality witness; not factor computation, recovery input or proposed published year storage',source_program=pin(V/'recover.py'),failed_native=pin(V/'native/pilot_metadata/pack.exit.json'),original_guard_roots=[str(x)for x in roots],outside_every_original_guard_root=True,production_control_documents_scanned=checked,production_reference_matches=references,exclusion_basis='ROOT instruction: pure QA duplicate witness retained in independent engineering candidate directory; original production year guard roots and failed production payload remain unchanged',old_artifact_deleted=False,old_artifact_moved=False,not_year_capacity_pass=True)
 with(H/'ENGINEERING_QA_ARTIFACT.json').open('x')as f:json.dump(report,f,ensure_ascii=False,indent=2)
 print(dict(artifact=report['artifact'],control_documents_scanned=checked,references=references))
if __name__=='__main__':main()
