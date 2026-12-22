"""Dedicated compare-only consumer. No formula recomputation and no production math imports."""
from pathlib import Path
from datetime import datetime
from collections import Counter
import json,hashlib,math,sys,resource

def no_duplicates(pairs):
 result={}
 for k,v in pairs:
  if k in result:raise ValueError('DUPLICATE_JSON_KEY:'+str(k))
  result[k]=v
 return result

def bad_constant(v):raise ValueError('NONFINITE_JSON_TOKEN:'+v)
def decoder():return json.JSONDecoder(object_pairs_hook=no_duplicates,parse_constant=bad_constant)
def decode(raw):return decoder().decode(raw.decode('utf-8'))
def memory(config,active=0):
 rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
 if rss>config['RSS']or active>config['active']:raise RuntimeError('COMPARISON_MEMORY_CAP')
 return rss

class ExpectedBetaIndex:
 """Immutable input text+offsets, rather than213789 permanently decoded windows."""
 def __init__(self,raw,config):
  self.text=raw.decode('utf-8');self.offsets={};self.windows=0;d=decoder();pos=0
  while pos<len(self.text)and self.text[pos].isspace():pos+=1
  if self.text[pos:pos+1]!='[':raise ValueError('EXPECTED_BETA_ARRAY')
  pos+=1;want_item=True
  while True:
   while pos<len(self.text)and self.text[pos].isspace():pos+=1
   if self.text[pos:pos+1]==']':pos+=1;break
   begin=pos;row,end=d.raw_decode(self.text,pos);native=row.get('permaticker')
   if type(native)is not int or native in self.offsets:raise ValueError('EXPECTED_NATIVE_UNIQUE_INTEGER')
   self.offsets[native]=(begin,end);self.windows+=len(row['window_details']);pos=end
   memory(config,len(raw)+sys.getsizeof(self.text)+len(self.offsets)*256+config.get('extra_expected_active',0))
   while pos<len(self.text)and self.text[pos].isspace():pos+=1
   if self.text[pos:pos+1]==',':
    pos+=1
    nextpos=pos
    while nextpos<len(self.text)and self.text[nextpos].isspace():nextpos+=1
    if self.text[nextpos:nextpos+1]==']':raise ValueError('JSON_TRAILING_COMMA')
   elif self.text[pos:pos+1]!=']':raise ValueError('EXPECTED_ARRAY_SEPARATOR')
  if self.text[pos:].strip():raise ValueError('JSON_TRAILING_CONTENT')
  if len(self.offsets)!=config['targets']or self.windows!=config['window_details']:raise ValueError('EXPECTED_FULL_KEY_WINDOW_COUNTS')
 def row(self,native):
  start,end=self.offsets[native];row,stop=decoder().raw_decode(self.text,start)
  if stop!=end:raise ValueError('EXPECTED_OFFSET_IDENTITY')
  return row

def validate_beta_row(row,config,months):
 details=row['window_details'];labels=[r['month']for r in details]
 if labels!=sorted(set(labels))or not set(labels)<=months or len(labels)!=row['window_observed_rows']or len(labels)>120:raise ValueError('WINDOW_MONTHS_COUNTS_OR_ORDER')
 if row['pairs']is not None and(type(row['pairs'])is not int or not 0<=row['pairs']<=len(labels)):raise ValueError('VALID_PAIR_COUNT')
 if row['status']=='FINITE_EXACT_ONE_REGRESSOR_WITH_INTERCEPT':
  if row['value']is None or row['pairs']is None or row['pairs']<72:raise ValueError('FINITE_MIN72_VALUE')
 elif row['value']is not None:raise ValueError('NONFINITE_STATUS_HAS_VALUE')
 for k in ['actual_available_at','actual_published_at']:
  if row[k]is not None:raise ValueError('BETA_ACTUAL_TIME_NOT_NULL')
 if row['latest_required_assumed_at']:
  a=datetime.fromisoformat(row['latest_required_assumed_at']);d=datetime.fromisoformat(config['decision'])
  if a.tzinfo is None or a>d:raise ValueError('BETA_FUTURE_OR_NAIVE_CLOCK')

class DiffWriter:
 def __init__(self,path,meter):
  self.path=Path(path);self.meter=meter;self.file=self.path.open('xb');self.digest=hashlib.sha256();self.bytes=0;self.count=0
 def append(self,record):
  buf=bytearray();encoder=json.JSONEncoder(ensure_ascii=False,default=str,allow_nan=False,separators=(',',':'))
  def flush():
   if not buf:return
   if self.bytes+len(buf)>self.meter.output_storage_cap:raise RuntimeError('DIFFERENCE_OUTPUT_STORAGE_CAP')
   self.meter.charge('checkpoint',len(buf),self.path,'difference_write');self.file.write(buf);self.digest.update(buf);self.bytes+=len(buf);buf.clear()
  for token in encoder.iterencode(record):
   for i in range(0,len(token),16384):
    part=token[i:i+16384].encode()
    if len(buf)+len(part)>65536:flush()
    buf.extend(part)
  if len(buf)==65536:flush()
  buf.extend(b'\n');flush();self.count+=1
 def close(self):
  self.file.close();return dict(path=str(self.path),bytes=self.bytes,sha256=self.digest.hexdigest(),records=self.count)

def run_comparison(white,root,meter,config,pure,typed,read_pin,put):
 import pyarrow as pa,pyarrow.parquet as pq
 pa.set_cpu_count(2);pa.set_io_thread_count(2)
 root=Path(root);records=white['files'];groups={}
 for q in records:groups.setdefault(q['domain'],[]).append(q)
 expected_tail={Path(q['path']).stem.removeprefix('tail_'):q for q in groups['C_FROZEN_TAIL']}
 actual_months=[m for q in groups['D_TAIL_BLOCK']for m in q['months']]
 if len(expected_tail)!=config['tail_months']or len(actual_months)!=len(set(actual_months))or set(actual_months)!=set(expected_tail):raise ValueError('FULL_MONTH_KEYSET')
 # All own frozen answers hash/decode before the first producer payload open.
 expected_tails={m:decode(read_pin(q))for m,q in expected_tail.items()}
 stack=[expected_tails];visited=set();expected_tail_bytes=0
 while stack:
  obj=stack.pop()
  if id(obj)in visited:continue
  visited.add(id(obj));expected_tail_bytes+=sys.getsizeof(obj)
  if isinstance(obj,dict):stack.extend(obj.keys());stack.extend(obj.values())
  elif isinstance(obj,(list,tuple)):stack.extend(obj)
 del visited,stack,obj
 raw=read_pin(groups['C_FROZEN_BETA'][0]);index=ExpectedBetaIndex(raw,dict(config,extra_expected_active=expected_tail_bytes));max_active=len(raw)+sys.getsizeof(index.text)+expected_tail_bytes;del raw
 memory(config,sys.getsizeof(index.text)+expected_tail_bytes+len(index.offsets)*256)
 diffs=DiffWriter(root/'differences.jsonl',meter);tail_counts=Counter();daily_counts=Counter();candidate_rows=0;tail_compared=0
 def differences(label,found):
  for field,expected,actual in found:diffs.append(dict(kind=label,field=field,expected=expected,actual=actual))
 try:
  for block in groups['D_TAIL_BLOCK']:
   obj=decode(read_pin(block))
   if not isinstance(obj,dict)or set(obj)!=set(block['months']):raise ValueError('D_TAIL_BLOCK_MONTH_SCHEMA')
   block_rows=0
   for month in block['months']:
    expected=expected_tails[month];actual=obj[month]
    if expected['month']!=month or actual['month']!=month or actual['definition_version']!=config['project_version']:raise ValueError('TAIL_MONTH_VERSION')
    if sum(actual['reason_counts'].values())!=actual['population_rows']:raise ValueError('TAIL_REASON_CENSUS')
    if actual['actual_available_at']is not None or actual['actual_published_at']is not None:raise ValueError('TAIL_ACTUAL_TIME_NOT_NULL')
    if datetime.fromisoformat(actual['reference_assumed_at'])>datetime.fromisoformat(config['decision']):raise ValueError('TAIL_FUTURE_CLOCK')
    differences('tail:'+month,pure.compare_tail(expected,actual));tail_counts[actual['status']]+=1;daily_counts.update(actual['reason_counts']);candidate_rows+=actual['population_rows'];block_rows+=actual['population_rows'];tail_compared+=1
   if block_rows!=block['rows']:raise ValueError('BLOCK_ROWS_MATCH_APPROVED_METADATA')
   memory(config);print('COMPARE_TAIL_BLOCK',block['key'],tail_compared,flush=True);del obj
  if candidate_rows!=config['candidate_rows']:raise ValueError('FULL_REFERENCE_CENSUS')
  del expected_tails
  memory(config,sys.getsizeof(index.text)+len(index.offsets)*256)
  details={q['key']:q for q in groups['D_BETA_DETAILS']};tables={q['key']:q for q in groups['D_BETA_TYPED']}
  if set(details)!=set(tables)or len(details)!=config['Beta_parts']:raise ValueError('PART_KEYSET')
  seen=set();windows=0;beta_counts=Counter()
  for key,q in details.items():
   data=decode(read_pin(q));tab=pq.ParquetFile(pa.BufferReader(read_pin(tables[key]))).read(use_threads=False)
   if len(data)!=q['rows']or tab.num_rows!=q['rows']:raise ValueError('PART_ROW_COUNTS')
   for row in data:
    if type(row['permaticker'])is not int or row['permaticker']in seen or row['permaticker']not in index.offsets:raise ValueError('UNEXPECTED_OR_DUPLICATE_TARGET')
    if row['value']is not None and(type(row['value'])not in(int,float)or not math.isfinite(row['value'])):raise ValueError('BETA_NUMERIC_TYPE')
    seen.add(row['permaticker']);expected=index.row(row['permaticker']);validate_beta_row(expected,config,set(expected_tail));validate_beta_row(row,config,set(expected_tail));windows+=len(row['window_details']);beta_counts[row['status']]+=1
    differences('Beta:'+str(row['permaticker']),pure.compare_beta(expected,row))
   typed.verify_typed_details(tab,data,config['source_id'],config['project_version'],config['target_month'],config['decision'])
   memory(config,sys.getsizeof(index.text)+len(index.offsets)*256+tab.nbytes+q['bytes']*8);print('COMPARE_BETA_PART',key,len(seen),flush=True);del data,tab
  if seen!=set(index.offsets)or windows!=config['window_details']:raise ValueError('FULL_TARGET_WINDOW_COUNTS')
  if set(meter.payloadopens)!={q['path']for q in records}or any(v!=1 for v in meter.payloadopens.values()):raise ValueError('EXACT_ONE_OPEN_ALL_PAYLOADS')
  pin=diffs.close();return dict(status='PASS_FULL_FIXED_COMPARISON'if not pin['records']else'ISSUES_FULL_COMPARISON',tail_months=tail_compared,Beta_keys=len(seen),window_details=windows,candidate_rows=candidate_rows,tail_statuses=dict(tail_counts),daily_reason_counts=dict(daily_counts),Beta_statuses=dict(beta_counts),differences=pin,RSS_highwater=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,expected_index_peak_active_estimate=max_active,original_source_reads=0,old641input_reopens=0,new_formula_computations=0)
 except BaseException:
  if not diffs.file.closed:diffs.close()
  raise
