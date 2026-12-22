"""Freeze only 2012 exact scope/source metadata; no payload or formula execution."""
from pathlib import Path
import hashlib,json
H=Path(__file__).resolve().parent;G=H.parent;CONT=G/'cross26_2012_artifact_continuation_v1'
def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
if __name__=='__main__':
 q=G/'cross26_2012_bucket00_segments_v2/QUEUE.json';queue=json.loads(q.read_text());assert queue['scope']=='cross26.00.2012'and(queue['keys'],queue['sample_count'],len(queue['jobs']))==(279162,312,16)
 paths=[q,CONT/'STARTED.json',CONT/'run.py',CONT/'RELEASE.json',CONT/'ORPHAN_ARTIFACT_PROOF.json',CONT/'ORPHAN_ARTIFACT_COMPLETED.json',G/'cross26_2012_runner_candidate_v1/runner.py',G/'cross26_2012_runner_candidate_v1/RELEASE.json',G/'cross26_2011_segmented_controller_candidate_v1/controller.py',G/'cross26_block_continuation_candidate_v6/execution.py',G/'cross26_block_continuation_candidate_v6/receipts.py',G/'cross26_block_continuation_candidate_v6/RELEASE.json',G/'cross26_composite_adoption_candidate_v1/formal.py',G/'cross26_check_stream_v3/post.py',G/'fiscal_partial_recovery/supervise.py',Path(queue['request']['path']),Path(queue['gold']['path'])]+[Path(j['plan']['path'])for j in queue['jobs']]
 plan=dict(status='2012_SINGLE_SCOPE_MIXED_PROVENANCE_FULL_COLLECTION_PREPARED_NOT_RUN',scope=queue['scope'],expected_keys=279162,expected_samples=312,expected_jobs=16,full_offsets=queue['full_offsets'],continuation_started_document=json.loads((CONT/'STARTED.json').read_text()),orphan_job='080_088',orphan_proof=pin(CONT/'ORPHAN_ARTIFACT_PROOF.json'),orphan_completed=pin(CONT/'ORPHAN_ARTIFACT_COMPLETED.json'),pins=[pin(p)for p in paths],compute_exit_unknown_preserved=True,fullcheck_cap=1<<30,output_cap=256<<20,formal_posted=False)
 with(H/'PLAN.json').open('x')as f:json.dump(plan,f,indent=2);f.write('\n')
 print('EXACT_2012_16GROUP_METADATA_ONLY')
