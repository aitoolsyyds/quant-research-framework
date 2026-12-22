"""Finite read-only supervisor for the two already-started C100 workers."""
from datetime import datetime,timezone
from pathlib import Path
import json, os, subprocess, time
from verify_progress import scan

H=Path(__file__).resolve().parent

def is_running(pid,lane):
    response=subprocess.run(['ps','-p',str(pid),'-o','stat=,command='],text=True,capture_output=True)
    raw=response.stdout.strip()
    return response.returncode==0 and raw and not raw.split()[0].startswith('Z') and (
        str(H/'entry.py') in raw and f'--lane {lane}' in raw)

def persist(name,data):
    path=H/name
    temp=path.with_suffix(path.suffix+'.pending')
    temp.write_text(json.dumps(data,ensure_ascii=False,indent=2)+'\n')
    temp.replace(path)

def main():
    start=json.loads((H/'production_start_receipt.json').read_bytes())
    lanes={x['lane']:x['pid'] for x in start['lanes']}
    lost=set()
    last=None
    previous=time.monotonic()
    print('FOLLOW_START',os.getpid(),lanes,flush=True)
    with (H/'watch_events.jsonl').open('x') as log:
        while True:
            y=scan()
            terminal={v['lane'] for v in y['terminal_lane_receipts'] if v['pid']==lanes[v['lane']]}
            live={l:bool(is_running(pid,l)) for l,pid in lanes.items()}
            no_trace={l for l,x in live.items() if not x and l not in terminal}
            lost_twice=lost&no_trace
            lost=no_trace
            y['processes']=live
            y['observed_missing_process_or_receipt']=sorted(lost_twice)
            now=time.monotonic()
            view=(dict(y['state']),len(terminal),tuple(sorted(lost_twice)))
            if view!=last or now-previous>=600:
                k=dict(at_utc=datetime.now(timezone.utc).isoformat(),state=y['state'],
                       observed=y['observed'],active=live,terminal=sorted(terminal),missing=sorted(lost_twice))
                line=json.dumps(k,ensure_ascii=False,separators=(',',':'))
                print(line,flush=True)
                log.write(line+'\n');log.flush();os.fsync(log.fileno())
                last=view;previous=now
            persist('current_progress.json',y)
            if terminal|lost_twice==set(lanes):
                y['監控终态']='ALL_BUCKET_COMMITS_OBSERVED' if y['all63_committed'] else 'WORKERS_STOPPED_WITH_INCOMPLETE_BUCKETS'
                persist('production_terminal_observation.json',y)
                return 0 if y['all63_committed'] and y['observed'].get('literal_differences',0)==0 else 2
            time.sleep(30)
if __name__=='__main__':
    raise SystemExit(main())
