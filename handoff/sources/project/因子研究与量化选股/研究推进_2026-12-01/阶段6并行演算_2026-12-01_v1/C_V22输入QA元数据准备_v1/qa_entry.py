"""Prepared metadata-only QA entry. Real cache consumption is not authorized here."""
import json
from pathlib import Path
H=Path(__file__).resolve().parent
if __name__=='__main__':
 scope=json.loads((H/'proposed_QA_scope.json').read_text())
 print(json.dumps(dict(status='WAIT_D_FROZEN_READY_AND_EXACT_CONTROLLER_INPUT_QA_DISPATCH',scope=str(H/'proposed_QA_scope.json'),paid_body_reads=0,RG_decodes=0),ensure_ascii=False),flush=True)
 raise SystemExit(2)
