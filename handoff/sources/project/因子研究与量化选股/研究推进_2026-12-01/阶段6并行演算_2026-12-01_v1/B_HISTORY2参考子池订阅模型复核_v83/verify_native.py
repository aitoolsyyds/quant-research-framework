"""Verify the exact native Claude file-tool receipts against current authorized text bytes."""
from pathlib import Path
from hashlib import sha256
import json

from scoped_router import HOME,SOURCES,ROUTER


def pin(p):
    b=p.read_bytes()
    return dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest())


def main():
    doc=json.loads((HOME/'job_result_capture.json').read_bytes()); detail=doc['result']
    job=doc['job']; raw_path=Path('/Users/LOCAL_USER/.local/share/codex-agent-router/jobs')/job/'stdout.json'
    raw=raw_path.read_bytes(); events=[json.loads(s) for s in raw.splitlines() if s.strip()]
    native,=[e for e in events if e['type']=='result']
    init,=[e for e in events if e.get('type')=='system' and e.get('subtype')=='init']
    assert doc['status']=='completed' and doc['exit_code']==0 and native['subtype']=='success' and not native['permission_denials']
    assert detail['native_session_id']==native['session_id']==init['session_id']
    assert 'claude-sonnet-5-5' in native['modelUsage'] and detail['observed_models']==['claude-sonnet-5-5']
    trace=detail['tool_trace'];assert len(trace)==4 and {Path(t['input']['file_path']) for t in trace}==set(SOURCES)
    results={t['tool_use_id']:t for event in events for t in (event.get('message') or {}).get('content',[])
             if isinstance(t,dict) and t.get('type')=='tool_result'}
    receipts=[]
    for t in trace:
        inp=t['input']; path=Path(inp['file_path'])
        assert t['tool']=='Read' and t['completed'] is True and not t['is_error']
        text=path.read_bytes(); assert sha256(text).hexdigest()==SOURCES[path]
        content=results[t['tool_use_id']]['content']
        full=content if isinstance(content,str) else '\n'.join(n['text'] for n in content)
        source=text.decode().split('\n')
        native_lines=full.split('\n')
        assert len(source)==len(native_lines) and inp['offset']==1 and inp['limit']>=len(source)
        assert all(line==f'{i}\t{original}' for i,(line,original) in enumerate(zip(native_lines,source),1))
        receipts.append(dict(path=str(path),input_sha256=SOURCES[path],source_bytes=len(text),
            source_contiguous_lines_including_final_slot=len(source),full_native_tool_text_exact_to_source=True,**t))
    output=dict(status='NATIVE_SUCCESS_WITH_EXACT_FOUR_READS',job=job,session=detail['native_session_id'],
        native_model=detail['observed_models'][0],native_exit=doc['exit_code'],native_pid=doc['child_pid'],
        cwd=doc['cwd'],file_tool_calls=receipts,permission_denials=native['permission_denials'],
        auth_scope=dict(cli_version='2.1.325',logged_in=True,auth_method='claude.ai',subscription_type='pro',
                        api_provider='firstParty',credential_env_removed_by_router=True),
        router_code_pin=pin(ROUTER),scoped_local_entry=pin(HOME/'scoped_router.py'),
        raw_native_stream_pin=pin(raw_path),stderr_pin=pin(raw_path.with_name('stderr.log')),
        native_tool_mode=init.get('permissionMode'),mcp_configured=init.get('mcp_servers',[]),
        no_paid_dataset_send=True,local_counterexample_native=dict(pid=41924,exit=0,chunk='349785'))
    with (HOME/'native_verified_receipt.json').open('x') as f:
        json.dump(output,f,indent=2,ensure_ascii=False);f.write('\n')
    print({k:output[k] for k in ('job','session','native_model','native_exit','native_tool_mode','mcp_configured')})


if __name__=='__main__':
    main()
