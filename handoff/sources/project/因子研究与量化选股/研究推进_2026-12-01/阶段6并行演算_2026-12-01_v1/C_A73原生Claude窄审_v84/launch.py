"""Launch an exact-four-file native Claude.ai subscription review."""
import hashlib
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import time
import uuid

H = Path(__file__).resolve().parent
PROJ = H.parents[3]
A = H.parent / 'A_首完整桶年共享输入与薄接入_v73'
CLAUDE = '/Users/LOCAL_USER/.local/bin/claude'
FILES = ('thinrunner.py','prepare_bucket.py','jan_regression.py','THIN_EXECUTION_CONTRACT.json')
PIN = 'df9c3a0cfd3dcabfe6315c3eced027c39f61312b498c47016157294d32869545'
MODEL = 'claude-sonnet-5-5'
ENV_REMOVE = (
    'ANTHROPIC_API_KEY','ANTHROPIC_AUTH_TOKEN','ANTHROPIC_OAUTH_TOKEN','ANTHROPIC_BASE_URL',
    'CLAUDE_CODE_OAUTH_TOKEN','CLAUDE_CODE_API_KEY_FILE_DESCRIPTOR','CLAUDE_CODE_OAUTH_TOKEN_FILE_DESCRIPTOR',
    'CLAUDECODE','CLAUDE_CODE_USE_BEDROCK','CLAUDE_CODE_USE_VERTEX','CLAUDE_CODE_USE_FOUNDRY',
    'AWS_BEARER_TOKEN_BEDROCK','GOOGLE_APPLICATION_CREDENTIALS','OPENAI_API_KEY','GEMINI_API_KEY',
)
ENV = {k:v for k,v in os.environ.items() if k not in ENV_REMOVE}


def save(name,data):
    with (H/name).open('x') as f:
        json.dump(data,f,ensure_ascii=False,indent=2)
        f.write('\n')


def pin(path):
    raw = path.read_bytes()
    return {'bytes':len(raw),'sha256':hashlib.sha256(raw).hexdigest()}


def main():
    assert PROJ == Path.cwd().resolve(), PROJ
    p = A/'THIN_CODE_MANIFEST.json'
    data = p.read_bytes()
    assert hashlib.sha256(data).hexdigest()==PIN
    m = json.loads(data)
    available={x['relative_path']:x for x in m['files']}
    if 'THIN_EXECUTION_CONTRACT.json' not in available:
        available['THIN_EXECUTION_CONTRACT.json']=m['code_ready']
    input_manifest=(A/'INPUT_DATA_MANIFEST.json').read_bytes()
    assert hashlib.sha256(input_manifest).hexdigest()==m['frozen_input']['sha256']
    input_members={x['relative_path']:x for x in json.loads(input_manifest)['files']}
    available['prepare_bucket.py']=input_members['prepare_bucket.py']
    verified={}
    for name in FILES:
        target=(A/name).resolve(strict=True)
        row=available[name]
        x=pin(target)
        assert target.parent==A and x=={k:row[k] for k in ('bytes','sha256')},name
        verified[str(target)]=x
    auth=json.loads(subprocess.check_output([CLAUDE,'auth','status','--json'],cwd=PROJ,env=ENV))
    fields=('loggedIn','authMethod','apiProvider','subscriptionType','email')
    assert (auth['loggedIn'],auth['authMethod'],auth['apiProvider'],auth['subscriptionType'])==(True,'claude.ai','firstParty','pro')
    assert auth['email']=='contact.invalid'
    save('account_check.json',{k:auth[k] for k in fields})
    native_version=subprocess.check_output([CLAUDE,'--version'],cwd=PROJ,env=ENV,text=True).strip()
    job,session=str(uuid.uuid4()),str(uuid.uuid4())
    scope=dict(cwd=str(PROJ),job_id=job,session_id=session,model=MODEL,native_version=native_version,
               timeout_seconds=180,thin_code_manifest_sha256=PIN,four_files=verified,
               claim='Native CLI with a tighter per-session file allowlist because installed router has only directory scope')
    save('command_scope.json',scope)
    command=shlex.join([sys.executable,'-B',str(H/'read_scope.py')])
    settings={'autoMemoryEnabled':False,
              'hooks':{'PreToolUse':[{'matcher':'','hooks':[{'type':'command','command':command,'timeout':10}]}]}}
    # Exercise the exact same scope command locally with a path never opened by Claude.
    test = dict(tool_name='Read',cwd=str(PROJ),session_id=session,tool_input={'file_path':str(PROJ/'C84_REJECTED_SCOPE_PROBE_NOT_A_FILE')})
    probe=subprocess.run([sys.executable,'-B',str(H/'read_scope.py')],input=json.dumps(test),text=True,capture_output=True,check=True)
    assert json.loads(probe.stdout)['hookSpecificOutput']['permissionDecision']=='deny'
    (H/'tool_scope_events.jsonl').rename(H/'local_denial_probe.jsonl')
    files='\n'.join(verified)
    prompt=f"""You are an independent read-only code reviewer. Use native Read exactly on the four authorized frozen paths below, in full. Parallel reads of these exact paths are OK. Your scope is these four files ONLY. Do not read other files, open the files they reference, run shell, request permission changes, use MCP, use web, or edit anything. If a file read is denied or incomplete, report it and stop. There is no other read scope.
{files}

Find concrete defects that would affect the actual expected 36,844-key bucket/year run, especially partial commit resume identity, H1 plus H2 union, causal per-native prefix caps, lossless f64 bits and source/dependency locators, resource limits and cache reuse. Evaluate the exact fixture-to-real boundary and persisted resume, not generic ideals. Limit findings to the three most material. For each give file and lines, the minimal triggering sequence, real effect, and a narrow verification or correction. Separate directly demonstrated defects from imported codec/engine behavior you cannot determine inside these four files. Return concise Markdown. No further tool calls after reading the four files."""
    argv=[CLAUDE,'-p','--output-format','stream-json','--verbose','--model',MODEL,'--effort','medium',
          '--restricted','--tools','Read','--permission-mode','plan','--strict-mcp-config','--mcp-config','{"mcpServers":{}}',
          '--setting-sources','','--disable-slash-commands','--no-chrome','--settings',json.dumps(settings),
          '--session-id',session]
    began=time.monotonic()
    print('C84 native start',json.dumps({'job_id':job,'session_id':session,'model':MODEL,'cwd':str(PROJ)}),flush=True)
    timeout=False
    with (H/'native_stdout.jsonl').open('x') as stdout,(H/'native_stderr.log').open('x') as stderr:
        with subprocess.Popen(argv,stdin=subprocess.PIPE,stdout=stdout,stderr=stderr,cwd=PROJ,env=ENV,text=True) as call:
            print(f'C84 native Claude PID {call.pid}',flush=True)
            try:
                call.communicate(prompt,timeout=180)
            except subprocess.TimeoutExpired:
                timeout=True
                call.terminate()
                try:
                    call.communicate(timeout=10)
                except subprocess.TimeoutExpired:
                    call.kill()
                    call.communicate()
            status=dict(job_id=job,native_session_id=session,pid=call.pid,exit=call.returncode,
                        timeout=timeout,seconds=time.monotonic()-began,model=MODEL,setting_scope='Read-only; exact four paths')
    status['source_rehash_same'] = all(pin(Path(path))==fixed for path,fixed in verified.items())
    save('native_process_receipt.json',status)
    print('C84 native end',json.dumps(status),flush=True)
    return 124 if timeout else status['exit']


if __name__=='__main__':
    sys.exit(main())
