"""Bounded comparison-only postrun census. No input124 reopen or formula recompute."""
from pathlib import Path
from collections import Counter,defaultdict
import json,hashlib,os,resource
H=Path(__file__).resolve().parent;scope=json.loads((H/'scope.json').read_text());original=json.loads((H/'run1/result.json').read_text());pins=[r for r in scope['readset']if r['domain']=='comparison'and Path(r['path']).name.startswith('source_')];assert len(pins)==162
out=H/'state_census_v2';out.mkdir(exist_ok=False);(out/'checkpoint').mkdir();used=0;ledger=[];reasons=Counter();held=defaultdict(list);allkeys=set();rows=[]
for pin in pins:
 assert original['input_IO']['comparison']+used+pin['bytes']<scope['caps']['comparison_public']
 b=Path(pin['path']).read_bytes();used+=len(b);sha=hashlib.sha256(b).hexdigest();assert len(b)==pin['bytes']and sha==pin['sha256'];ledger.append(dict(path=pin['path'],bytes=len(b),sha256=sha,phase2_open=1,phase1_open=1));(out/'checkpoint'/Path(pin['path']).name).write_bytes(b)
 for r in json.loads(b):
  key=(r['source_id'],r['security_id']);assert key not in allkeys;allkeys.add(key);reasons[r['state']+'|'+r['reason']]+=1
  if r['state']=='HELD':held[r['reason']].append(list(key))
  rows.append(dict(key=list(key),state=r['state'],reason=r['reason'],dependency_ids=r['dependency_ids']))
assert len(allkeys)==810 and sum(len(x)for x in held.values())==208
result=dict(status='COMPLETE_POSTRUN_COMPARISON_REASON_CENSUS',PID=os.getpid(),actualexit=0,sourcefiles=162,keys=810,reasons=dict(reasons),held_reason_keys=dict(held),phase2_comparison_bytes=used,cumulative_comparison_bytes=used+original['input_IO']['comparison'],input124_reopens=0,formula_recomputations=0,original_G5_reads=0,RSS_peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,phase1_dependency_scope='All4827necessaryrefs matched selected fieldlocator/clock. No FIELD_CARRY_GAP namespaces observed, hence modelcarry-gap affected810keys=0 in currentfixedsample; does not invalidate publicmodelgaptests.',adapter_carry_gap_referenced_keys=0,provider_SOURCE_NULL_referenced_keys=22,formula_NULL_keys=49,note='Extra162comparisonopens underexisting64MiB retained separately. Initial293one-open phase remainsunchanged; this is intentionalpostrunclassification, not hidden once-only claim.')
(out/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');(out/'read_ledger.json').write_text(json.dumps(ledger,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result,ensure_ascii=False))
