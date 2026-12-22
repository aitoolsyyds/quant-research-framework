from pathlib import Path
import json,hashlib,time,os,resource,gc
from collections import Counter
from datetime import datetime
P=Path(__file__).resolve().parent;V4=P.parent;R=V4/'runs/beta_independent_full16969_v4_run1';ROOT=V4.parents[4];V2=V4.parent/'preparation_v2';start=time.monotonic();plan=json.loads((P/'postrun_read_scope.json').read_bytes());files=[];readbytes=0;tail_states=Counter();beta_states=Counter();tail_pop=0;targetkeys=set();compactkeys=set();windowrows=0;payloadopens=None;tails=[];small={}
def put(name,x):(P/name).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
for spec in sorted(plan['files'],key=lambda x:x['path']):
 f=Path(spec['path']);h=hashlib.sha256();size=0;capture=b'';chunks=[];parse=f.name in ['Beta_all_targets.json','projection_summary.json','monthly_compact.json','checkpoint.json','actual_result.json','IO_END.json','INDEPENDENT_ANSWERS_READY.json']or f.parent.name=='answers'
 with f.open('rb')as src:
  while block:=src.read(1048576):
   readbytes+=len(block);size+=len(block);h.update(block)
   if f.name=='IO.json':capture=(capture+block)[-2097152:]
   elif parse:chunks.append(block)
 assert size==spec['bytes'];pin=dict(path=str(f),bytes=size,sha256=h.hexdigest());files.append(pin)
 if f.name=='IO.json':
  s=capture.decode('utf-8',errors='replace');mark='"payloadopens":';pos=s.rfind(mark);assert pos>=0;payloadopens=json.JSONDecoder().raw_decode(s[pos+len(mark):].lstrip())[0];del capture,s
 elif parse:
  raw=b''.join(chunks);obj=json.loads(raw);del raw,chunks
  if f.name=='Beta_all_targets.json':
   assert len(obj)==2590;targetkeys={x['permaticker']for x in obj};assert len(targetkeys)==2590
   for x in obj:
    beta_states[x['status']]+=1;windowrows+=len(x['window_details']);assert len(x['window_details'])==x['window_observed_rows']<=120
    assert x['actual_available_at']is None and x['actual_published_at']is None
    assert x['decision_at']=='2021-01-04T21:00:00+00:00'
    if x['latest_required_assumed_at']:assert datetime.fromisoformat(x['latest_required_assumed_at'])<=datetime.fromisoformat(x['decision_at'])
    if x['status'].startswith('FINITE_'):assert x['value']is not None and x['pairs']>=72
    else:assert x['value']is None
  elif f.parent.name=='answers':
   tail_states[obj['status']]+=1;tail_pop+=obj['population_rows'];assert obj['population_rows']==sum(obj['reason_counts'].values());assert obj['held_rows']==0
   assert obj['actual_available_at']is None and obj['actual_published_at']is None
   if obj['status'].startswith('FINITE_'):assert obj['binary64_certified']is True and obj['value']is not None
   tails.append(dict(month=obj['month'],status=obj['status'],rows=obj['population_rows'],valid=obj['valid_rows'],classes=obj['population_classes']))
  elif f.name=='monthly_compact.json':
   compactkeys=set(obj['targets']);assert set(map(int,obj['by']))==compactkeys;assert sum(len(x)for x in obj['by'].values())==213789
  elif f.name=='projection_summary.json':
   assert obj['rows']==35797987 and obj['classes']==16969 and len(obj['census'])==576 and len(obj['months'])==277
   assert sum(x['rows']for x in obj['months'].values())==35797987
  elif f.name=='checkpoint.json':assert obj['pending']is None and 'beta_complete'in obj['done']
  else:small[f.name]=obj
  del obj;gc.collect()
 assert resource.getrusage(resource.RUSAGE_SELF).ru_maxrss<1073741824
assert readbytes==plan['own_JSON_read_bytes'];assert targetkeys==compactkeys;assert len(tails)==277 and tail_pop==35797987 and windowrows==213789
white_path=V2/'input_whitelist_641.json';wraw=white_path.read_bytes();white=json.loads(wraw);assert set(payloadopens)=={x['path']for x in white['files']};assert len(payloadopens)==641 and all(n==1 for n in payloadopens.values())
assert small['actual_result.json']['producer_result_opens']==0 and small['INDEPENDENT_ANSWERS_READY.json']['producer_result_reads']==0
io=small['IO_END.json'];combined=dict(io['used_upper_bound']);combined['checkpoint']+=readbytes+plan['write_headroom_upper_bytes'];combined['control']+=len(wraw)
assert all(combined[k]<=io['caps'][k]for k in combined)and sum(combined.values())<=io['caps']['combined']
put('answer_manifest.json',dict(status='FROZEN_INDEPENDENT_ANSWERS_BEFORE_PRODUCER_COMPARE',files=files,files_count=len(files),original_SOURCE_or_Dinput_rereads=0,producer_result_body_reads=0,source_scope=dict(reference_rows=35797987,classes=16969,source_files=576,monthly_history=213789,targets=2590,tail_months=277),source_authority=dict(path=str(ROOT/'因子研究与量化选股/中控/新中控接手_2026-12-01/Beta全参考域C独立答案V4真实计算中控授权_v1.json'),sha256='3cc019051101e2c12eb0e24260c470d4a5bd03d036c0c328a7b3c06567447e8f'),CODE_READY_sha256='15d6f7b6eb26e6eb62242164a9021dbce457c0e17883e18f9ebde8d4be61bf0c'))
put('result.json',dict(status='COMPLETE_INDEPENDENT_ANSWERS_FROZEN_WAIT_COMPARISON_AUTHORITY',PID=os.getpid(),seconds=time.monotonic()-start,postread_RSS_highwater=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,tail_statuses=dict(tail_states),Beta_statuses=dict(beta_states),targets=len(targetkeys),window_details=windowrows,tail_census_rows=tail_pop,unique_D_payload_opens=641,each_payload_once=True,postrun_own_C_JSON_reads=readbytes,postrun_additional_control_metadata_bytes=len(wraw),postrun_write_readback_other_conservative_upper=plan['write_headroom_upper_bytes'],cumulative_IO_upper=combined,cumulative_combined_upper=sum(combined.values()),caps=io['caps'],real_source_rescans=0,producer_compare_opens=0))
put('tail_coverage_summary.json',tails)
# Own vectors remain immutable diagnostics, not accepted numeric answer artifacts; no reread/hash.
put('intermediate_vectors_stat_only.json',[dict(path=str(f),bytes=f.stat().st_size,mtime_ns=f.stat().st_mtime_ns,hash_status='NOT_REHASHED_NOT_NEEDED_FOR_ANSWER_COMPARISON')for f in sorted((R/'vectors').glob('*.bin'))])
print('FROZEN_ANSWERS',readbytes,'ownJSONbytes',dict(beta_states),dict(tail_states),'RSS',resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,flush=True)
