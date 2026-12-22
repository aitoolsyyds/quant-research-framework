from pathlib import Path
import sys,json,time,os
import post
HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(post.PIPE/'scheduler_v2'));from processes import process_identity

def main():
 owners=json.loads((HERE/'OWNERS.json').read_bytes());failures=0
 while True:
  try:
   records=post.records()
   if records:
    result=post.v.publish(post.S.CTL,records)
    with (HERE/'EVENTS.jsonl').open('a') as f:f.write(json.dumps(result,ensure_ascii=False)+'\n')
   failures=0
  except Exception as error:
   failures+=1;(HERE/'ISSUE.json').write_text(json.dumps(dict(error=repr(error),failures=failures,computation_not_stopped=True),indent=2))
   if failures>=3:raise
  live=False
  for owner in owners:
   actual=process_identity(owner['pid']);assert actual is None or actual==tuple(owner['identity']),'NATIVE_OWNER_PID_REUSED';live=live or actual is not None
  if not live:
   (HERE/'TERMINAL.json').write_text(json.dumps(dict(status='AVAILABLE_COMPLETED_NATIVE_SCOPES_COLLECTED_NOT_FULL_SCOPE_ACCEPTANCE',effects=False),indent=2));return
  time.sleep(30)
if __name__=='__main__':main()
