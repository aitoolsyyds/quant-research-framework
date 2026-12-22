from pathlib import Path
from datetime import datetime,timezone
import sys,json,os,time,traceback
P=Path('/Users/LOCAL_USER/Documents/项目/量化研究');N=P/'因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';H=N/'B_阶段6统一调用_v17';O=Path(__file__).resolve().parent;sys.path.insert(0,str(H))
import ht_recovery as h
ap=h.pin(h.AUTHORITY);a=json.loads(h.AUTHORITY.read_text());q=dict(calls=h.exact_calls(h.Registry()),scope=a['scope'],execution=dict(artifact_root=str(O/'actual_run'),authorization=ap,resume=False));h.write(O/'request.json',q);h.write(O/'launch_receipt.json',dict(status='STARTED_NO_AUTOMATIC_RETRY',PID=os.getpid(),at=datetime.now(timezone.utc).isoformat(),python_executable=sys.executable,python_command=str(P/'.venv-qlib/bin/python'),authority=ap,entry=h.pin(H/'ht_recovery.py'),CODE_READY=h.pin(H/'CODE_READY.json'),historical_reads_before_this_attempt=2,historical_payload_bytes_before_this_attempt=572744));start=time.monotonic()
try:
 rows,receipt=h.calculate_ht(**q);h.write(O/'result.json',dict(status='EXECUTED_WAIT_INDEPENDENT_ACCEPTANCE',PID=os.getpid(),exit_code=0,rows=len(rows),elapsed_seconds=time.monotonic()-start));print(json.dumps(dict(status=receipt['status'],PID=os.getpid(),rows=len(rows))))
except BaseException as e:h.write(O/'failure_receipt.json',dict(status='FAILED_PRESERVE_NO_REPLAY',PID=os.getpid(),error=repr(e),traceback=traceback.format_exc()));raise
