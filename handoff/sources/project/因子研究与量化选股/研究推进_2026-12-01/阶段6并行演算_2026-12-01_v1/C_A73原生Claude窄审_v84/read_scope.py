"""Per-session Claude PreToolUse clipping. Keep native denials in force."""
import json
from pathlib import Path
import sys

root = Path(__file__).resolve().parent
scope = json.loads((root / 'command_scope.json').read_bytes())
event = json.load(sys.stdin)
raw_path = event.get('tool_input', {}).get('file_path')
target = None
if isinstance(raw_path, str):
    p = Path(raw_path)
    if not p.is_absolute():
        p = Path(event.get('cwd') or '.') / p
    target = str(p.resolve())
tool = event.get('tool_name')
session = event.get('session_id')
decision = tool=='Read' and session==scope['session_id'] and event.get('cwd')==scope['cwd'] and target in scope['four_files']
with (root / 'tool_scope_events.jsonl').open('a') as f:
    f.write(json.dumps(dict(tool=tool,path=target,session_id=session,allowed=decision),ensure_ascii=False)+'\n')
if not decision:
    print(json.dumps({'hookSpecificOutput': {
        'hookEventName':'PreToolUse','permissionDecision':'deny','permissionDecisionReason':'C84 exact read scope only'}}))
