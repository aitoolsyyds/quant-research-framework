"""Exact-pinned cross26 prefix reuse with one byte-identical partial member recovery."""
from pathlib import Path
from collections import Counter
from hashlib import sha256
import ast,gzip,json,sys
HERE=Path(__file__).resolve().parent
OLD=HERE.parent/'cross26_first_production_v1'
PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03'
SOURCE=PIPE/'other39_cross26/run.py'
OUT=HERE/'output'
NEW_OUTPUT_CAP=256*2**20

def need(ok,why):
 if not ok:raise ValueError(why)
def pin(path):
 path=Path(path);h=sha256();n=0
 with path.open('rb') as stream:
  for b in iter(lambda:stream.read(2*2**20),b''):h.update(b);n+=len(b)
 return dict(path=str(path),bytes=n,sha256=h.hexdigest())
def checked(ref):
 p=Path(ref['path']);need(pin(p)==ref,'PIN_DRIFT:'+str(p));return p

def layout(names,chunk=8):
 """Only a complete contiguous pair prefix, optionally followed by one part."""
 found={}
 for name in names:
  import re
  match=re.fullmatch(r'(part|ranks)(\d{3})\.(jsonl|json)\.gz',name)
  need(match is not None and ((match[1]=='part')==(match[3]=='jsonl')),'UNDECLARED_MEMBER:'+name)
  i=int(match[2]);need(i%chunk==0,'NON_CHUNK_OFFSET');found.setdefault(i,set()).add(match[1])
 complete=[];partial=[]
 for expected,i in enumerate(sorted(found)):
  need(i==expected*chunk,'NONCONTIGUOUS_PREFIX')
  if found[i]=={'part','ranks'}:need(not partial,'COMPLETE_AFTER_PARTIAL');complete.append(i)
  else:need(found[i]=={'part'} and i==max(found),'ONLY_TRAILING_PART_ALLOWED');partial.append(i)
 return complete,partial

def manifest(checkpoint=True):
 release=json.loads((HERE/'RELEASE.json').read_bytes())
 for ref in release['pins']:checked(ref)
 m=json.loads((HERE/'RESUME_MANIFEST.json').read_bytes())
 need(m['old_output']==str(OLD/'output') and m['resume_output']==str(OUT),'EXACT_OUTPUT_ROOTS')
 need(m['original_output_cap']==128*2**20 and m['new_output_cap']==NEW_OUTPUT_CAP and m['rss_cap']==2**30,'EXACT_NEW_BOUNDED_BUDGET')
 for ref in m['original_release']['pins']:checked(ref)
 for ref in m['frozen_controls']:checked(ref)
 for ref in m['old_files']:checked(ref)
 observed=sorted(p.name for p in OUT.iterdir() if p.is_file())
 expected=sorted(Path(r['path']).name for r in m['old_files'])
 if checkpoint:need(observed==expected,'RESUME_DIRECTORY_MUST_MATCH_DECLARED_FROZEN_PREFIX')
 for ref in m['old_files']:
  target=pin(OUT/Path(ref['path']).name);need({k:v for k,v in target.items() if k!='path'}=={k:v for k,v in ref.items() if k!='path'},'COPIED_PREFIX_DRIFT')
 complete,partial=layout(expected)
 need(complete==m['complete_offsets'] and partial==m['partial_offsets'],'EXACT_DECLARED_CHECKPOINT')
 return m

def verified_pair(m,out,i,block):
 refs={Path(r['path']).name:r for r in m['old_files']};part=out/f'part{i:03d}.jsonl.gz';rank=out/f'ranks{i:03d}.json.gz'
 for p in (part,rank):
  expected=refs[p.name];got=pin(p);need(got['bytes']==expected['bytes'] and got['sha256']==expected['sha256'],'REUSED_PAIR_DRIFT')
 rows=[json.loads(line) for line in gzip.decompress(part.read_bytes()).splitlines()]
 traces=json.loads(gzip.decompress(rank.read_bytes()));need(isinstance(traces,dict),'TRACE_DICTIONARY')
 keys=[(r['period'],r['native'],r['source_id'],'raw') for r in rows]
 sids={f'FORMULAIC101:{x}' for x in '001 002 003 004 008 010 013 014 015 016 018 019 020 022 029 030 033 034 037 038 040 044 045 052 055 060'.split()}
 expected={(s['period_id'],int(n.split(':')[1]),sid,'raw') for s in block for n in s['output_ids'] for sid in sids}
 need(keys==sorted(keys) and len(keys)==len(set(keys)) and set(keys)==expected,'EXACT_REUSED_BLOCK_GRID')
 need(all(r['state'] in ('FINITE','SOURCE_NULL','HELD') for r in rows),'REUSED_STATE_DOMAIN')
 return rows,[pin(part),pin(rank)]

def existing_or_write(m,p,raw):
 declared={Path(r['path']).name:r for r in m['old_files']}
 if p.exists():
  need(p.name in {f'part{i:03d}.jsonl.gz' for i in m['partial_offsets']},'NO_UNDECLARED_EXISTING_MEMBER')
  expected=declared[p.name];got=pin(p)
  need(got['bytes']==expected['bytes'] and got['sha256']==expected['sha256'] and p.read_bytes()==raw,'PARTIAL_BYTE_MISMATCH')
 else:
  with p.open('xb') as stream:stream.write(raw)

def adapted_source(raw):
 node,=[n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='compute']
 original=ast.get_source_segment(raw,node);source=original
 replacements={
  'need(cp["request"]==ref and not out.exists(),"shared_capsule_same_scope_and_fresh_output")':'need(cp["request"]==ref and out==RESUME_OUT,"shared_capsule_same_scope_and_declared_resume")',
  '    out.mkdir()':'    need(out==RESUME_OUT and out.is_dir(),"declared_resume_output_exists")',
  '        block=output[i:i+chunk]':'        block=output[i:i+chunk]\n        if i in COMPLETE_OFFSETS:\n            reused,pair=RESUME_PAIR(out,i,block)\n            for row in reused:\n                digest.update(wire(result_key(row))+b"\\n")\n                counts[row["state"]]+=1\n            for member in pair:\n                total_bytes+=member["bytes"]\n                members.append(member)\n            continue',
  '            with p.open("xb") as f:f.write(raw)':'            RESUME_WRITE(p,raw)',
 }
 for old,new in replacements.items():need(source.count(old)==1,'EXACT_FROZEN_PATCH_SITE');source=source.replace(old,new)
 restored=source
 for old,new in reversed(list(replacements.items())):need(restored.count(new)==1,'UNIQUE_PATCH_REVERSAL');restored=restored.replace(new,old)
 need(restored==original,'ORIGINAL_ARITHMETIC_BODY_PRESERVED')
 compile(source,str(SOURCE)+':pinned_checkpoint_resume','exec')
 return source

def compute():
 m=manifest();sys.path.insert(0,str(PIPE/'other39_cross26'));import run as producer
 need(pin(SOURCE)==m['producer_code'],'EXACT_ORIGINAL_PRODUCER')
 source=adapted_source(SOURCE.read_text());namespace=vars(producer)|dict(CAPS=producer.CAPS|{'output_bytes':NEW_OUTPUT_CAP},RESUME_OUT=OUT,COMPLETE_OFFSETS=set(m['complete_offsets']),RESUME_PAIR=lambda out,i,block:verified_pair(m,out,i,block),RESUME_WRITE=lambda p,raw:existing_or_write(m,p,raw))
 exec(compile(source,str(SOURCE)+':pinned_checkpoint_resume','exec'),namespace)
 ref=pin(OLD/'REQUEST.json');r=json.loads(checked(ref).read_bytes());return namespace['compute'](r,ref,OLD/'shared_market',OUT)

def check(compute_exit_ref):
 manifest(checkpoint=False)
 exit=json.loads(checked(compute_exit_ref).read_bytes())
 ready=json.loads((OUT/'RESULT_READY.json').read_bytes())
 need(exit['native_exit']==0 and exit['reason'] is None and exit['source']=='OWN_SUBPROCESS_WAIT' and exit['pid']==ready['native_pid'],'ACTUAL_SUCCESSFUL_NATIVE_COMPUTE_REQUIRED')
 sys.path.insert(0,str(PIPE/'other39_cross26'));import check as original
 # Caller must independently require a real successful native compute exit before invoking this phase.
 return original.compare(pin(OLD/'REQUEST.json'),pin(OLD/'GOLD_READY.json'),OUT,HERE/'CHECK_RECEIPT.json')

def preflight():
 sys.path.insert(0,str(PIPE/'scheduler_v2'))
 from processes import process_identity
 need(process_identity(66849) is None and process_identity(66850) is None,'ORIGINAL_PRODUCER_AND_SUPERVISOR_MUST_BE_ABSENT')
 m=manifest();source=adapted_source(checked(m['producer_code']).read_text());return dict(status='DECLARED_PREFIX_AND_FROZEN_COMPUTE_PATCH_PREFLIGHT_PASSED_NOT_EXECUTED',complete_pairs=len(m['complete_offsets']),partial=m['partial_offsets'],old_files=len(m['old_files']),old_bytes=sum(r['bytes'] for r in m['old_files']),new_output_cap=NEW_OUTPUT_CAP,source_sha256=sha256(source.encode()).hexdigest(),formula_execution=False,effects=False)
if __name__=='__main__':
 need(sys.argv[1:]==['preflight'],'CLI_PREFLIGHT_ONLY_NO_REAL_EXECUTION')
 print(json.dumps(preflight()))
