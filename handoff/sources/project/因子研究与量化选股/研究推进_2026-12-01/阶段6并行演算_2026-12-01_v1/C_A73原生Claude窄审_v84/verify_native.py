"""Verify exact native Read receipts against the frozen four-file pins."""
from hashlib import sha256
import json
from pathlib import Path

H=Path(__file__).resolve().parent
S=json.loads((H/'command_scope.json').read_bytes())
native=json.loads((H/'native_process_receipt.json').read_bytes())
J=[json.loads(ln) for ln in (H/'native_stdout.jsonl').read_bytes().splitlines()]
scope_events=[json.loads(ln) for ln in (H/'tool_scope_events.jsonl').read_bytes().splitlines()]
init,=[v for v in J if v['type']=='system' and v.get('subtype')=='init']
result,=[v for v in J if v['type']=='result']
assert all(v['session_id']==S['session_id'] for v in J if 'session_id' in v)
assert init['tools']==['Read'] and init['mcp_servers']==[] and init['apiKeySource']=='none'
assert init['model']==S['model'] and init['cwd']==S['cwd']
assert init['permissionMode']=='plan' and init['additional_directories']==[]
assert native['exit']==0 and result['subtype']=='success' and not result['is_error'] and not result['permission_denials']
use={}
returns={}
for v in J:
    for q in v.get('message',{}).get('content',[]):
        if q.get('type')=='tool_use':
            assert v.get('message',{}).get('model')==S['model']
            assert q['name']=='Read' and q['id'] not in use
            use[q['id']]=q['input']['file_path']
        if q.get('type')=='tool_result':
            tid=q['tool_use_id']
            assert tid not in returns and not q.get('is_error',False)
            returns[tid]=v['tool_use_result']['file']
assert use.keys()==returns.keys() and len(use)==4 and set(use.values())==S['four_files'].keys()
assert {v['path'] for v in scope_events}==set(use.values()) and len(scope_events)==4
assert all(v['allowed'] and v['tool']=='Read' and v['session_id']==S['session_id'] for v in scope_events)
receipt=[]
for tid,path in use.items():
    file=returns[tid]
    body=file['content'].encode('utf-8')
    fixed=S['four_files'][path]
    assert file['filePath']==path and file['numLines']==file['totalLines'] and file['startLine']==1
    assert len(body)==fixed['bytes'] and sha256(body).hexdigest()==fixed['sha256']
    assert Path(path).read_bytes()==body
    receipt.append(dict(tool='Read',receipt_id=tid,path=path,start_line=1,lines=file['numLines'],**fixed))
with (H/'verified_native_reads.json').open('x') as f:
    json.dump(dict(job_id=S['job_id'],native_session=S['session_id'],native_cli_pid=native['pid'],
                   native_exit=native['exit'],requested_and_observed_model=init['model'],native_toolset=init['tools'],
                   mcp_servers=0,apiKeySource=init['apiKeySource'],permission_denials=[],reads=receipt,
                   exact_frozen_bytes=sum(x['bytes'] for x in receipt)),f,ensure_ascii=False,indent=2)
with (H/'claude_review.md').open('x') as f:
    f.write(result['result']+'\n')
print(f'C84 verified native Read exits {native["exit"]}; {len(receipt)} exact full-file receipts')
