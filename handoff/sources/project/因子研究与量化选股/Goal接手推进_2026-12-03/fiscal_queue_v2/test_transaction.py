"""Memory-only tests of the unchanged archive-aware transaction's counting behavior."""
from copy import deepcopy
import json
from pathlib import Path
import ledger_context as lc
context,official=lc.load();v1=lc.archive.v1
records=list(official['index']['pairs'].values())
added,after=v1.changes(v1.evidence.CTL,deepcopy(official),records)
assert added==[] and after=={}
periods=['201210','201211'];keys={p:context['base']['months'][p]['total_keys'] for p in periods}
fixture=dict(task_id='fiscal162.201210.201211',identity='SYNTHETIC_FIXTURE_ONLY',sqlite_result_identity='SYNTHETIC_FIXTURE_ONLY',months={p:{'keys':n} for p,n in keys.items()},structure_keys=sum(keys.values()),prespecified_numeric_cases=5832)
s=deepcopy(official);added,after=v1.changes(v1.evidence.CTL,s,[fixture]);assert added==[fixture['task_id']]
assert s['progress']['FISCAL162_formal_axis_current']['accepted_keys']==sum(official['official'].values())+sum(keys.values())
s['raw']=after;s['official']=official['official']|keys
added2,after2=v1.changes(v1.evidence.CTL,s,[fixture]);assert added2==[] and after2=={}
conflict=deepcopy(fixture);conflict['task_id']='fiscal162.201103.201104';conflict['months']={p:{'keys':context['base']['months'][p]['total_keys']} for p in ['201103','201104']}
try:v1.changes(v1.evidence.CTL,deepcopy(official),[conflict])
except ValueError:rejected=True
else:rejected=False
assert rejected
report=dict(existing_records_idempotent=True,new_fixture_counted_once=True,overlapping_month_rejected=True,official_write=False,fixtures_not_production_evidence=True)
(Path(__file__).parent/'transaction_test_result.json').write_text(json.dumps(report,indent=2));print(json.dumps(report))
