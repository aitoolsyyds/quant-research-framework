"""Bounded full source-clock audit; no factor calculation or data preparation."""
from pathlib import Path
from contextlib import ExitStack
from collections import Counter
import json,hashlib,sys,importlib.util,csv,gzip,io,os
from clock_qa import next_calendar,classify,counters
HERE=Path(__file__).resolve().parent;BASE=HERE.parent

def pin(path):
 path=Path(path).resolve();h=hashlib.sha256()
 with path.open('rb')as f:
  for block in iter(lambda:f.read(1048576),b''):h.update(block)
 return dict(path=str(path),bytes=path.stat().st_size,sha256=h.hexdigest())
def checked(ref):assert pin(ref['path'])==ref,ref['path'];return Path(ref['path'])
def doc(p):return json.loads(Path(p).read_text())
def save(p,value):
 with p.open('x')as f:json.dump(value,f,ensure_ascii=False,indent=2);f.write('\n')
 return pin(p)
def load(ref,name):
 p=checked(ref);spec=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(spec);sys.modules[name]=m;spec.loader.exec_module(m);return m

def audit(refs):
 import pyarrow as pa
 pa.set_cpu_count(2);pa.set_io_thread_count(2)
 carrier=doc(checked(refs['carrier']));index=doc(checked(carrier['native_index']));complete=doc(checked(carrier['input_complete']));old=doc(checked(refs['old_audit']))
 assert old['normalized_index']==carrier['native_index']and old['rows']==complete['observations']==complete['counts']['native_observed_rows']==790079
 assert index['accepted_range']==['1997-12-31','2025-12-31']and index['run_id']==complete['run_id']
 contract=doc(checked(carrier['input_contract']))
 assert contract['assumed_model_id']=='legacy-first-strictly-next-XNAS-session-close-v1-assumption'
 assert contract['actual_available_at']is contract['actual_published_at']is None and contract['carrier_namespace']==carrier['carrier_namespace']
 cache=doc(checked(refs['cache_metadata']));cache=next(r for r in cache['records']if r['bucket']==8)
 assert cache['parts']==carrier['parts']and cache['input_complete']==carrier['input_complete']
 assert old['source_index']==index['source_index']==cache['native_index']and old['source_complete']==carrier['input_complete']
 checked(index['source_index'])
 # Exact full original public XNAS timeline, including2006and2026; no truncation to targetyear.
 calpath=checked(cache['calendar'])
 with gzip.open(calpath,'rt')as f:cal=next_calendar(csv.DictReader(f))
 assert cache['calendar']in list(complete['public_references'].values())
 annual=load(refs['frames'],'_clock08_existing_frames');frame=load(refs['independent_frame_digest'],'_clock08_c89_independent_frame_digest')
 absent=set(index['natives_without_observations']);ids=set(map(int,index['observations']));assert len(ids|absent)==354 and ids.isdisjoint(absent)and all(n%64==8 for n in ids|absent)
 assert 'base_clock_inconsistency_rows'not in index,'OLD_INPUT_MUST_REMAIN_UNALTERED'
 req=dict(parts=carrier['parts'],prepared_encoded_cap=sum(r['bytes']for r in carrier['parts']))
 counts=Counter();native=[]
 with ExitStack()as stack:
  reader=annual.Frames(req,index,stack,frame,64*(1<<20))
  for n in sorted(ids):
   assert n%64==8
   rows=reader.native(n,'9999-12-31');assert len(rows)==index['observations'][str(n)]['observations']
   one=Counter()
   for row in rows:one.update(classify(row,cal))
   counts.update(one);native.append(dict(native=n,counts=counters(one)))
  expected={(p,g)for p,(f,_)in reader.readers.items()for g in range(f.num_row_groups)}
  assert reader.used==expected,'ALL_FRAMES_MUST_BE_HASH_VERIFIED_AND_DECODED_ONCE'
  readrefs=reader.reads;frames=len(reader.used)
 actual=counters(counts);assert actual['rows']==old['rows']==790079
 # Do not fill metadata before the complete audit. Counter0 here is measured
 # over every validated row, not inferred from a missing source counter.
 result=dict(status='FULL790079_CLOCK_QA_COUNTS_MEASURED_NOT_YET_ADOPTED',pid=os.getpid(),source_index=carrier['native_index'],original_source_index=index['source_index'],source_complete=carrier['input_complete'],source_calendar=cache['calendar'],parts=readrefs,source_part_reads=len(readrefs),full_frame_checks=frames,counts=actual,native=native,semantic_definition='D74 make_index: nonmatching_calendar + outside_frozen_calendar; unknown is separate',field_quality_recomputed=False,field_quality_modified=False,source_namespace_checked_separately=True,actual_clocks_are_not_model_clocks=True,source_modified=False,factor_calls=0,formal_credit=0,final_factor_certified=False)
 save(HERE/'AUDIT.json',result)
 print(json.dumps({k:v for k,v in result.items()if k not in['native','parts']},ensure_ascii=False))

def sidecar(refs,task):
 result=doc(HERE/'AUDIT.json');exitpath=HERE/'native'/task/'audit.exit.json';launchpath=exitpath.with_name('audit.launch.json');e=doc(exitpath);l=doc(launchpath)
 assert e['source']=='OWN_SUBPROCESS_WAIT'and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid']==result['pid']and e['identity']==l['identity']
 assert l['argv'][-2:]==['audit',task]and Path(l['argv'][-3])==HERE/'recover.py'and l['rss_cap']==1<<30 and e['peak_sampled_rss']<=1<<30
 checked(result['source_index']);checked(result['source_complete']);checked(result['source_calendar'])
 for ref in result['parts']:checked(ref)
 c=result['counts'];assert c['rows']==790079 and len(result['native'])+len(doc(checked(result['source_index']))['natives_without_observations'])==354
 # Source diagnostics are retained even if dirty, but no normalized copy can
 # assert old blockingflags are clean unless every independent clock check passes.
 dirty=[k for k in ['base_clock_inconsistency_rows','assumed_clock_unknown','namespace_not_one','actual_published_not_null','actual_available_not_null']if c[k]!=0]
 report=dict(status='CLOCK_METADATA_AUDITED_CLEAN_COPY_READY_NOT_CONTROLLER_ADOPTED'if not dirty else'CLOCK_QA_DIRTY_NO_NORMALIZED_COPY',audit=pin(HERE/'AUDIT.json'),native_exit=pin(exitpath),native_launch=pin(launchpath),counts=c,source_index=result['source_index'],dirty=dirty,source_modified=False,formal_credit=0)
 if not dirty:
  old=doc(checked(result['source_index']));new=dict(old);new['base_clock_inconsistency_rows']=c['base_clock_inconsistency_rows']
  assert all(new[k]==v for k,v in old.items())and set(new)-set(old)=={'base_clock_inconsistency_rows'}
  report['normalized_copy']=save(HERE/'native_index_clock_verified.json',new)
 save(HERE/'SIDECAR.json',report)
 if dirty:raise ValueError('MEASURED_CLOCK_ISSUES_NO_CLEAN_ADOPTION:'+','.join(dirty))

def main():
 phase,task=sys.argv[1:];assert phase in['audit','sidecar']and task=='technical.bucket08.clock.qa'
 refs=doc(HERE/'SOURCE_PINS.json')
 for ref in refs.values():checked(ref)
 release=doc(HERE/'RELEASE.json')
 for ref in release['pins'].values():checked(ref)
 if phase=='audit':audit(refs)
 else:sidecar(refs,task)
if __name__=='__main__':main()
