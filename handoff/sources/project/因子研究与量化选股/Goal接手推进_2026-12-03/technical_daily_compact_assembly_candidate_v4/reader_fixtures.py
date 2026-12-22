"""Original-vs-bounded cap/failure/visitor equivalence; new artificial files only."""
from pathlib import Path
from collections import Counter
from types import SimpleNamespace
import copy,json
from assembly import CompactDays
from bounded_reader import Reader,LIMIT,private_function

def run(root,c,compact,Book):
 root=Path(root);root.mkdir();checks=[]
 def rejected(fn):
  try:fn()
  except (ValueError,AssertionError)as e:return str(e)
  raise AssertionError('EXPECTED_FAILURE')
 window=c.Window(c.window({'SHARADAR:1':['a','b']}));rows=[]
 for i in range(32):
  rows.append(dict(period_id='2024-01-02',security_id='SHARADAR:1',source_id=f'TEST:{i:03}',component_id='raw',status='FINITE',raw=-0.0 if i==0 else float(i),dependency_locators=['a','b','b','a'],seed_identity=dict(index=i),certificate={'first_range_branches':[[n,n+1]for n in range(1000)],'second_range_certificates':[[n,n+1]for n in range(1000)]},reason_codes=[str(i)]))
 asm=CompactDays(c,Book(c),window,root/'spool');asm.add(rows);tables,digest,keys=asm.finish();states=dict(Counter(r['status']for r in rows));refs={k:c.write_parquet(root/(k+'.parquet'),t)for k,t in tables.items()};commit=dict(keys=len(rows),states=states,canonical=digest,tables=refs)
 old_seen=[];new_seen=[];expected={tuple(r[k]for k in c.KEY):c.fiscal.line(r)for r in rows}
 old=compact.read_committed(c,commit,root,Book(c),window,absorb=True,visit=lambda r:old_seen.append(c.fiscal.line(r)))
 reader=Reader(compact);new=reader(c,commit,root,Book(c),window,absorb=True,visit=lambda r:new_seen.append(c.fiscal.line(r)))
 assert old==new and old_seen==new_seen==[expected[k]for k in sorted(expected)];checks.append('original_and_bounded_visitor_keys_states_wire_equal')
 persisted={name:c.pq.read_table(ref['path'],use_threads=False)for name,ref in refs.items()}
 book=Book(c);book.import_assets(persisted['shared'].to_pylist());expanded=book.expand(dict(persisted));logical=window.arrow_bytes+sum(t.nbytes for t in expanded.values());assert reader.events[-1]['full_expanded_arrow_bytes']==logical;checks.append('whole_expanded_logical_nbytes_exact_original')
 declared=window.arrow_bytes
 for ref in refs.values():
  pq=c.pq.ParquetFile(ref['path'],pre_buffer=False);declared+=sum(pq.metadata.row_group(i).total_byte_size for i in range(pq.num_row_groups));pq.close()
 assert logical>declared,'FIXTURE_REQUIRES_CERTIFICATE_EXPANSION'
 # Artificial window counter consumes the same remaining whole-block byte budget
 # in both original and bounded reader; no huge allocations or cap modifications.
 synthetic=SimpleNamespace(arrow_bytes=LIMIT-(logical+declared)//2+window.arrow_bytes,expand=window.expand)
 calls=[]
 a=rejected(lambda:compact.read_committed(c,commit,root,Book(c),synthetic,absorb=True,visit=lambda r:calls.append(r)))
 b=rejected(lambda:Reader(compact)(c,commit,root,Book(c),synthetic,absorb=True,visit=lambda r:calls.append(r)))
 assert a==b=='COMPACT_EXPANDED_ARROW_CAP' and calls==[];checks.append('whole_block_128MiB_expanded_cap_same_rejection_before_visitor')
 bad=copy.deepcopy(commit);next(iter(bad['tables'].values()))['bytes']=LIMIT+1
 assert rejected(lambda:compact.read_committed(c,bad,root,Book(c),window,absorb=True))==rejected(lambda:Reader(compact)(c,bad,root,Book(c),window,absorb=True))=='COMPACT_ENCODED_PARTITION_CAP';checks.append('encoded_total_cap_same_rejection')
 drift=commit|dict(canonical='0'*64)
 assert rejected(lambda:compact.read_committed(c,drift,root,Book(c),window,absorb=True))==rejected(lambda:Reader(compact)(c,drift,root,Book(c),window,absorb=True))=='COMPACT_FULL_WIRE_OR_COUNT_DRIFT';checks.append('canonical_drift_same_rejection')
 # Unpublished spool is never cleaned, even with correct key/state values.
 rejected(lambda:asm.cleanup_published(root,commit,keys,states));assert asm.spool.exists();checks.append('unpublished_spool_preserved')
 (root/'COMMIT.json').write_text(json.dumps(commit))
 rejected(lambda:asm.cleanup_published(root,commit,set(),states));assert asm.spool.exists();checks.append('incomplete_readback_spool_preserved')
 cleaned=asm.cleanup_published(root,commit,new[0],new[1]);assert not asm.spool.exists() and all(Path(r['path']).exists()for r in refs.values()) and(root/'COMMIT.json').exists();checks.append('successful_published_readback_cleans_only_own_spool')
 # Exact same callable may be privately bound into publication/resume/check globals.
 def original():return read_committed
 original.__globals__['read_committed']=compact.read_committed
 cloned=private_function(original,reader);assert cloned()is reader and original()is compact.read_committed;checks.append('private_all_entry_reader_binding_no_original_mutation')
 return dict(status='PASS_ARTIFICIAL_CAP_VISITOR_RECOVERY_AND_CLEANUP_EQUIVALENCE',checks=checks,logical_bytes=logical,declared_bytes=declared,cleanup=cleaned,synthetic_window_counter_only=True,numerical_factor_calls=0)
