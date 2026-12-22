"""Prepare two disjoint queue manifests; no binding/oracle/production execution."""
from pathlib import Path
import json,hashlib
from evidence import HERE,GOAL,GEN,PIPE,SOURCE,pin,checked,need

def partition(scopes):
 ordered=sorted(scopes,key=lambda s:(s['year'],s['bucket']))
 return [ordered[::2],ordered[1::2]]
def main():
 original=json.loads((GEN/'PLAN.json').read_bytes());scopes=original['scopes'];need(len(scopes)==original['scope_count']==960 and len({(s['bucket'],s['year']) for s in scopes})==960,'EXACT960_SCOPES')
 need({s['bucket'] for s in scopes}==set(range(64))-{8,27,30,44},'ORIGINAL_EXCLUSIONS_UNCHANGED')
 lanes=partition(scopes);need([len(l) for l in lanes]==[480,480],'EXACT2_DISJOINT_LANES')
 paths=[GEN/'PLAN.json',GEN/'RELEASE.json',GEN/'generic.py',GEN/'recover.py',GEN/'run.py',GEN/'DEPENDENCIES.json',SOURCE,PIPE/'scheduler_v2/processes.py',GOAL/'fiscal_partial_recovery/supervise.py',HERE/'evidence.py',HERE/'prepare.py',HERE/'run.py',HERE/'tests.py',HERE/'README.md']
 for i,jobs in enumerate(lanes):
  own=HERE/f'lane_{i}';own.mkdir(exist_ok=True)
  value=dict(status='DISJOINT_EXISTING960_QUEUE_PREPARED_NOT_STARTED',lane=i,scopes=jobs,scope_count=len(jobs),keys=sum(s['keys'] for s in jobs),source_plan=pin(GEN/'PLAN.json'),efficacy_authorized=False,effects=False)
  path=own/'QUEUE.json';path.write_text(json.dumps(value,ensure_ascii=False,indent=2));paths.append(path)
 # Preserve the accepted first native explicitly; metadata/probe63/2025 is not an oracle receipt.
 first=GEN/'scopes/bucket_00/2010';paths.extend(first/n for n in ['ROOT_FIRST_NATIVE_ACCEPTANCE.json','EXPECTED_READY.json','PRODUCTION_RELEASE.json','CHECK_194752.json'])
 release=dict(status='2LANE960_GENERIC_QUEUE_PREPARED_NOT_STARTED',pins=[pin(p) for p in paths],lanes=2,scope_count=960,keys=sum(s['keys'] for s in scopes),first_reuse=dict(bucket=0,year='2010',native=194752,root_acceptance=pin(first/'ROOT_FIRST_NATIVE_ACCEPTANCE.json')),probe_only=dict(bucket=63,year='2025',expected_completed=False),resource=dict(rss_bytes_per_original_phase=1<<30,threads=2,original_phase_timeout_seconds=7200),suggested_initial_lanes=1,started=False,official_write=False,effects=False)
 (HERE/'RELEASE.json').write_text(json.dumps(release,ensure_ascii=False,indent=2));print('prepared960 scopes in2 disjoint480 lanes; no execution')
if __name__=='__main__':main()
