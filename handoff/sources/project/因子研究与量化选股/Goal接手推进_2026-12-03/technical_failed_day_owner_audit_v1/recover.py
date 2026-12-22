"""Read-only per-row decoded-object/wire ownership stats; no factor/runtime/pool."""
from pathlib import Path
from collections import Counter
import gzip,hashlib,json,os,subprocess,sys
HERE=Path(__file__).resolve().parent
def deep_size(value):
 seen=set();stack=[value];total=0
 while stack:
  item=stack.pop();identity=id(item)
  if identity in seen:continue
  seen.add(identity);total+=sys.getsizeof(item)
  if isinstance(item,dict):stack.extend(item.keys());stack.extend(item.values())
  elif isinstance(item,(list,tuple)):stack.extend(item)
 return total

def main():
 assert sys.argv[1:]==['profile','failed.day.objects'];plan=json.loads((HERE/'PLAN.json').read_bytes());ref=plan['source'];p=Path(ref['path']);raw=p.read_bytes();assert len(raw)==ref['bytes']and hashlib.sha256(raw).hexdigest()==ref['sha256'];del raw
 sys.path.insert(0,str(HERE.parent/'technical_27_2024_memory_candidate_v1'));import observe
 initial_libproc=observe.current_rss();ps_rss=int(subprocess.check_output(['/bin/ps','-p',str(os.getpid()),'-o','rss='],text=True).strip())*1024;after_ps_libproc=observe.current_rss()
 stats={};rows=0;row_total=0;row_max=0
 with gzip.open(p,'rb')as stream:
  for line in stream:
   row=json.loads(line);size=deep_size(row);row_total+=size;row_max=max(row_max,size);rows+=1
   for name,value in row.items():
    wire=json.dumps(value,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode();memory=deep_size(value)
    item=stats.setdefault(name,dict(present_rows=0,wire_bytes=0,sum_separate_value_deep_bytes=0,max_one_value_deep_bytes=0,max_one_wire_bytes=0,top_value_python_type=type(value).__name__))
    item['present_rows']+=1;item['wire_bytes']+=len(wire);item['sum_separate_value_deep_bytes']+=memory;item['max_one_value_deep_bytes']=max(item['max_one_value_deep_bytes'],memory);item['max_one_wire_bytes']=max(item['max_one_wire_bytes'],len(wire))
   del row,line
 assert rows==316
 b=p.read_bytes();assert len(b)==ref['bytes']and hashlib.sha256(b).hexdigest()==ref['sha256'];del b
 result=dict(status='READ_ONLY316_PARSED_JSON_FIELD_OWNERSHIP_PROFILE',pid=os.getpid(),source=ref,rows=rows,sum_separately_parsed_row_unique_deep_bytes=row_total,max_single_row_deep_bytes=row_max,field_stats=sorted([dict(field=k,**v)for k,v in stats.items()],key=lambda x:x['wire_bytes'],reverse=True),rss_same_own_pid_probe=dict(libproc_before=initial_libproc,ps_rss_bytes=ps_rss,libproc_after=after_ps_libproc,note='nearby measurements not same instant; not original producer process-group membership'),limitations=['JSON parse loses original sharing/type aliases and numerical pool/native allocator ownership','Sum of per-row unique sizes is not whole producer graph size or RSS','No live runtime or pool measured; no factor calculation'],factor_calls=0)
 with(HERE/'OWNERSHIP_RESULT.json').open('x')as f:json.dump(result,f,ensure_ascii=False,indent=2);f.write('\n')
 print(json.dumps(dict(rows=316,top_fields=result['field_stats'][:5],rss=result['rss_same_own_pid_probe']),ensure_ascii=False))
if __name__=='__main__':main()
