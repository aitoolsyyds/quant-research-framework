from pathlib import Path
import json,sys
sys.path.insert(0,str(Path(__file__).resolve().parent.parent))
from gate import sha,GateError
HERE=Path(__file__).resolve().parent

def exact_delta(receipt,contract):
    if receipt.get('status')!='CONTROLLER_PROSPECTIVE_AMEND_D26_MONTHLY_TOTAL_LOGICAL_FILE_IO_CAP_192MIB_SAME_EXACT_DATA_SCOPE':raise GateError('SUPPLEMENT_STATUS')
    if receipt.get('base_authority')!=contract['base_authority']:raise GateError('BASE_AUTHORITY_CHANGED')
    if receipt.get('new_total_logical_file_transfer_bytes_cap')!=201326592 or contract['new_total_cap']!=201326592:raise GateError('NOT_EXACT_192MIB')
    return True

def verify_adapter(ready_sha):
    c=json.loads((HERE/'budget_contract.json').read_text());ready=HERE/'CODE_READY.json'
    if sha(ready)!=ready_sha:raise GateError('ADAPTER_READY_DRIFT')
    manifest=json.loads(ready.read_text())['manifest']
    if sha(manifest['path'])!=manifest['sha256']:raise GateError('ADAPTER_MANIFEST_DRIFT')
    for pin in json.loads(Path(manifest['path']).read_text())['files']+[c['authority'],c['base_authority'],c['old_CODE_READY']]:
        if Path(pin['path']).stat().st_size!=pin['bytes']or sha(pin['path'])!=pin['sha256']:raise GateError('ADAPTER_BINDING_DRIFT')
    r=json.loads(Path(c['authority']['path']).read_text());exact_delta(r,c);return c
