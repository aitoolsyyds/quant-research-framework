"""Project a separate 06/07 recheck through the existing shared transaction."""
from types import FunctionType,SimpleNamespace
from pathlib import Path
import json,copy
import verify as evidence

HERE=Path(__file__).resolve().parent
previous=evidence.previous
old=evidence.old
TASK=evidence.TASK

def collect():
    release=json.loads((HERE/'RELEASE.json').read_bytes())
    for ref in release['pins']:evidence.check_bytes(ref)
    context,official=old.lc.load()
    filtered=context|{'base':context['base']|{'nodes':{k:v for k,v in context['base']['nodes'].items() if k!=TASK}}}
    view=copy.deepcopy(official);view['index']['pairs'].pop(TASK,None)
    proxy=SimpleNamespace(**(old.__dict__|{'lc':SimpleNamespace(load=lambda:(filtered,view),archive=old.lc.archive)}))
    found=FunctionType(previous.collect.__code__,previous.collect.__globals__|{'old':proxy})()
    found['context']=context;found['official']=official
    record=evidence.verify(context['base'])
    prior=official['index']['pairs'].get(TASK)
    assert prior is None or prior==record,'PRIOR_RECHECK_RECORD_DRIFT'
    assert TASK not in {r['task_id'] for r in found['report']['verified']}
    found['report']['verified'].append(record);found['recovery']=record
    return found

def read_ledger(ctl,base):
    state=previous.read_ledger(ctl,base);record=state['index']['pairs'].get(TASK)
    if record:
        events=[json.loads(line) for line in state['raw'][old.L.EVENTS].splitlines()]
        event,=[e for e in events if e.get('event')==old.L.EVENT and e.get('task_id')==TASK]
        assert event['standalone_recovery']==record['recovery']
        assert record['recovery']['source_task_state']=='failed'
    return state

changes_for=FunctionType(old.changes_for.__code__,old.changes_for.__globals__|{'TASK':TASK})
export=FunctionType(old.export_for_controller.__code__,old.export_for_controller.__globals__|dict(collect=collect,read_ledger=read_ledger,changes_for=changes_for))

def plan():
    found=collect();added,after=changes_for(found['recovery'])(old.v1.evidence.CTL,copy.deepcopy(found['official']),found['report']['verified'])
    return dict(eligible=added,keys=found['recovery']['structure_keys'],samples=5832,exceptions=found['report']['exceptions'],original_failure_preserved=True,official_write=False)

if __name__=='__main__':print(json.dumps(plan(),ensure_ascii=False))
