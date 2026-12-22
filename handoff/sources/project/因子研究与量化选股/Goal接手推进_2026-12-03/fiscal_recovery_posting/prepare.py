"""Freeze the exact completed standalone recovery evidence; no ledger writes."""
from pathlib import Path
import json,hashlib
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;REC=GOAL/'fiscal_partial_recovery';TASK='fiscal162.201204.201205'
def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
def main():
 out=REC/'runs'/('recovery.'+TASK);paths=[REC/'RECOVERY_PLAN.json',REC/'CODE_PINS.json',out/'RECOVERY_INDEPENDENT_CHECK.json',out/'RECOVERY_PRODUCED.json']
 for phase in ('compute','check'):
  paths.extend(REC/'native'/TASK/(phase+ext) for ext in ('.launch.json','.exit.json'))
 paths.extend(Path(p) for p in json.loads((REC/'CODE_PINS.json').read_bytes()))
 paths.extend([GOAL/'fiscal_queue_v2/evidence_v2.py',GOAL/'fiscal_queue_v2/ledger_context.py',GOAL/'fiscal_queue_v2/collect_readonly.py',GOAL/'fiscal_queue_v2/export_versioned.py',HERE/'prepare.py',HERE/'posting.py',HERE/'test_memory.py'])
 refs={str(p):pin(p) for p in paths}
 obj=dict(status='201204_05_STANDALONE_RECOVERY_EVIDENCE_FROZEN_NOT_POSTED',task=TASK,pins=refs,other_pairs_supported=False,original_scheduler_state_preserved=True,effects=False)
 (HERE/'EVIDENCE.json').write_text(json.dumps(obj,ensure_ascii=False,indent=2));print('frozen evidence',len(refs),'pins; no official write')
if __name__=='__main__':main()
