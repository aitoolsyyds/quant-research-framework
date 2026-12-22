from pathlib import Path
from unittest.mock import patch
import json,hashlib,os
from active_api import bound_manifest,pin
H=Path(__file__).resolve().parent;Q=H/'artificial_link_QA';Q.mkdir(exist_ok=False);p=Q/'code_manifest.json';p.write_text('{"files":[],"origin":"ARTIFICIAL"}\n');ref=pin(p);assert bound_manifest(dict(code_manifest=ref),p)['origin']=='ARTIFICIAL'
p.write_text('{"files":[],"origin":"ARTIFICIAL_CHANGED"}\n')
try:bound_manifest(dict(code_manifest=ref),p)
except ValueError as e:assert str(e)=='CODE_READY_TO_CODE_MANIFEST_EXACT_PIN'
else:raise AssertionError('manifest mutation not rejected')
(H/'public_result.json').write_text(json.dumps(dict(status='PASS_ADDITIVE_MANIFEST_LINK_ONLY',PID=os.getpid(),checks=2,positive_bound_manifest=True,changed_manifest_rejected=True,REAL_payload_reads=0,formula_runs=0,baseline38_not_repeated=True),indent=2)+'\n');print('PASS_CODE_READY_MANIFEST_LINK',2)
