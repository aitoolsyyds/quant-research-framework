from pathlib import Path
import pyarrow.ipc as ipc
import json,collections,resource,os
H=Path(__file__).resolve().parent;summary=collections.defaultdict(collections.Counter);rows=0;parts=[]
for f in sorted((H/'checkpoints/quality').glob('*.arrow')):
 table=ipc.open_file(f).read_all()
 for batch in table.to_batches(max_chunksize=4096):
  for r in batch.to_pylist():
   rows+=1
   for field in ['ticker','dimension','calendardate','date','reportperiod','fiscalperiod','lastupdated','revenue','revenueusd','rnd']:
    assert type(r[field])is int and type(r['domain__'+field])is int
    summary[field]['enum:'+str(r[field])]+=1;summary[field]['domain:'+str(r['domain__'+field])]+=1
 parts.append(dict(file=f.name,rows=len(table)))
assert rows==50872 and len(parts)==177
rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;assert rss<=536870912
(H/'all_control_quality_counts.json').write_text(json.dumps(dict(status='PASS_RAW_QUALITY_CODES_RETAINED_NOT_BLANKET_VALIDITY',rows=rows,parts=parts,counts={k:dict(v)for k,v in summary.items()},D_payload_reads=0,RSS_bytes=rss,PID=os.getpid()),indent=2)+'\n')
print('PASS_QA_ALL50872_CONTROLS',rss,'Dreads0')
