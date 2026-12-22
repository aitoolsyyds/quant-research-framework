"""Thin original producer/collector bridge. No scheduler or real invocation on import."""
import hashlib,json,os,sys,gzip
from pathlib import Path
from collections import Counter
HERE=Path(__file__).absolute().parent;GOAL=HERE.parent
ADAPTER=GOAL/'cross26_block_continuation_candidate_v2'
sys.path.insert(0,str(ADAPTER))
from adapter import checked,pin,segment_compute
from pair_validation import need,doc,module,inventory,PIPE

def context(plan):
 for ref in plan['source_pins']:checked(ref)
 r=doc(plan['request']);g=doc(plan['gold']);c=doc(plan['shared_manifest'])
 need(r['scope']==plan['scope'] and g['request']==plan['request'] and g['scope']==r['scope'] and c['request']==plan['request'],'FULL_ANNUAL_BINDING')
 need(r['endpoint_block']==8 and r['mode']=='prepared_real' and plan['rss_bytes']==1<<30 and plan['threads']==2 and plan['output_bytes']==256<<20,'UNCHANGED_REAL_SCOPE_BUDGET')
 need(plan['producer']==pin(PIPE/'other39_cross26/run.py') and plan['checker']==pin(PIPE/'other39_cross26/check.py'),'EXACT_ORIGINAL_ENTRY_POINTS')
 return r,g,c

def segment(plan,target):
 r,g,c=context(plan);blocks,total=inventory(r,plan['offsets']);need(1<=len(blocks)<=2,'AT_MOST_TWO_ENDPOINT_BLOCKS_PER_NATIVE')
 sys.path.insert(0,str(PIPE/'other39_cross26'));producer=module(checked(plan['producer']),'_cross_original_segment_producer')
 caps=producer.CAPS|dict(output_bytes=plan['output_bytes']);need(caps['rss_bytes']==1<<30 and caps['threads']==2,'ORIGINAL_RESOURCE_CONTRACT')
 code,extra,_=segment_compute(plan['producer'],plan['offsets']);ns=vars(producer)|extra|dict(CAPS=caps);exec(code,ns)
 shared=checked(plan['shared_manifest']).parent
 # Original function does full Market carrier hash verification and complete input QA again.
 return ns['compute'](r,plan['request'],shared,target)

def collect(plan,target):
 r,g,c=context(plan);_,total=inventory(r,[0]);expected=list(range(0,total,8));seen=[];proofs=[];files=[]
 for item in plan['validated_groups']:
  proof=doc(item['proof']);e=doc(item['check_exit']);launch=doc(item['check_launch'])
  need(e['source']=='OWN_SUBPROCESS_WAIT' and e['native_exit']==0 and e['reason'] is None and e['pid']==proof['validation_pid']==launch['pid'] and e['identity']==launch['identity'] and launch['rss_cap']==1<<30,'ACTUAL_PARTIAL_CHECK_NATIVE0')
  need(proof['status']=='ORIGINAL_ASSERTIONS_PASSED_FOR_FIXED_BLOCKS' and proof['request']==plan['request'] and proof['gold']==plan['gold'] and proof['scope']==r['scope'] and proof['full_output_endpoints']==total,'MATCHED_PARTIAL_PROOF')
  native_exit=doc(proof['exit']);native_launch=doc(proof['launch'])
  need(native_exit['pid']==native_launch['pid'] and native_exit['identity']==native_launch['identity'] and native_exit['source']=='OWN_SUBPROCESS_WAIT','ORIGINAL_COMPUTE_OWNER_IDENTITY')
  if proof['kind']=='FAILED_ORIGINAL_PREFIX':need(native_exit['native_exit']!=0,'KEEP_ORIGINAL_FAILURE')
  elif proof['kind']=='NEW_NATIVE_SEGMENT':need(native_exit['native_exit']==0 and native_exit['reason'] is None,'NEW_SEGMENT_NATIVE0')
  else:raise ValueError('NATIVE_PROVENANCE_CATEGORY')
  seen.extend(proof['offsets']);proofs.append(item);files.extend(proof['pairs'])
 need(sorted(seen)==expected and len(seen)==len(set(seen)),'EXACT_DISJOINT_FULL_OFFSET_UNION')
 need(len(files)==2*len(expected),'EXACT_PAIR_COUNT')
 target.mkdir(exist_ok=False);out=target/'pairs';out.mkdir();members=[];origins=[]
 for ref in sorted(files,key=lambda ref:(int(Path(ref['path']).name[4:].split('.')[0]) if Path(ref['path']).name.startswith('part') else int(Path(ref['path']).name[5:].split('.')[0]),not Path(ref['path']).name.startswith('part'))):
  src=checked(ref);dst=out/src.name;need(not dst.exists(),'UNIQUE_OFFSET_MEMBER');os.link(src,dst);new=pin(dst);need(new['sha256']==ref['sha256'] and new['bytes']==ref['bytes'],'EXACT_UNCHANGED_PAIR_HARDLINK');members.append(new);origins.append(dict(original=ref,merged=new))
 counts=Counter();digest=hashlib.sha256();keys=0
 sys.path.insert(0,str(PIPE/'other39_cross26'));import check as original
 for ref in members[::2]:
  with gzip.open(checked(ref),'rb') as f:
   for line in f:
    row=json.loads(line);counts[row['state']]+=1;keys+=1;digest.update(original.wire(original.result_key(row))+b'\n')
 ready=dict(request=plan['request'],shared_manifest=plan['shared_manifest'],origin=c['origin'],output_scope=r['scope'],states=dict(counts),keys=keys,key_sha256=digest.hexdigest(),files=members,sources=26,effects=False,status='COMPOSITE_METADATA_NOT_SINGLE_NATIVE_COMPUTE',metadata_merge_pid=os.getpid(),actual_native_provenance=proofs)
 # Full original comparison: no grid/sample projection, no false single compute PID or exit.
 sys.path.insert(0,str(GOAL/'cross26_check_stream_v3'));from check_entry import source_function;from stream_trace import stream_trace
 virtual=dict(path=str(out/'RESULT_READY.json'),bytes=-1,sha256='VIRTUAL_COMPOSITE_METADATA_ONLY');oldpin=original.pin;olddoc=original.doc
 ns=vars(original)|dict(pin=lambda p:virtual if p==out/'RESULT_READY.json' else oldpin(p),doc=lambda ref:ready if ref==virtual else olddoc(ref),STREAM_TRACE=lambda ref,cap:stream_trace(ref,cap,original.read))
 exec(compile(source_function(checked(plan['checker']).read_text()),'<original_cross26_full_composite_compare>','exec'),ns)
 receipt=ns['compare'](plan['request'],plan['gold'],out,target/'FULL_CHECK.json')
 summary=dict(status='FULL_COMPOSITE_ORIGINAL_STRUCTURE_AND_FIXED_SAMPLES_PENDING_ROOT_ADOPTION',full_check=receipt,composite=ready,source_member_mapping=origins,metadata_merge_pid=os.getpid(),original_failure_not_relabelled=True,formal_posted=False,effects=False)
 (target/'COMPOSITE_COLLECTION.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2));return summary

if __name__=='__main__':
 need(len(sys.argv)==4 and sys.argv[1] in {'segment','collect'},'BOUNDED_PHASE_PLANREF_TARGET');plan=doc(json.loads(Path(sys.argv[2]).read_text()));target=Path(sys.argv[3]).absolute();print(json.dumps(globals()[sys.argv[1]](plan,target),ensure_ascii=False))
