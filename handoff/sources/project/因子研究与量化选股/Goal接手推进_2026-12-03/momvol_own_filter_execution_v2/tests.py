"""Pure execution interface checks, no real table/gate/expected production."""
import ast
import work
import run as driver
scope,sample=work.verify();coords=sample['coordinates'];assert len(coords)==len({(r['native'],r['month'])for r in coords})==12
assert all(str(r['native'])in scope['targets']and r['month']in scope['targets'][str(r['native'])]for r in coords)
m=driver.supervisor();assert callable(m.phase)and callable(m.process_identity)and callable(m.group_rss)
assert driver.TASK=='momvol.own.bound.bucket00.prespecified12'
# Original phase import actually supplies process_identity here, unlike run_once.
source=ast.parse((work.H/'work.py').read_text());main=next(n for n in source.body if isinstance(n,ast.FunctionDef)and n.name=='main')
expected=next(n for n in ast.walk(main)if isinstance(n,ast.If)and ast.unparse(n.test)=="phase == 'expected'")
calls=[ast.unparse(n.func)for n in ast.walk(expected)if isinstance(n,ast.Call)]
assert 'interface.oracle_case'in calls and 'interface.producer_case'not in calls
assert not(work.H/'PREPARED.json').exists()and not(work.H/'native').exists()
print('PASS actual supervisor interfaces, exact12 prespecified scope and independent expected branch routing; no real gate')

import domains
import pyarrow.parquet as pq
old_read=pq.read_table
try:
 pq.read_table=lambda *a,**k:(_ for _ in()).throw(AssertionError('METADATA_FRONT_MUST_NOT_READ_TABLE'))
 d=domains.contract(scope)
 assert d['physical_prefix_rows']==27606 and d['projected_prefix_rows']==11664 and d['physical_extension_rows']==d['projected_extension_rows']==2730
 assert len(d['native_ids'])==94
 counts={n:d['native_summary'][n]['prefix_rows']for n in d['native_ids']}
 domains.validate_projected_counts('prefix',27606,counts,d)
 try:domains.validate_projected_counts('prefix',11664,counts,d)
 except ValueError:pass
 else:raise AssertionError('OLD_DOMAIN_MISTAKE_NOT_REJECTED')
 bad=dict(counts);bad[d['native_ids'][0]]+=1
 try:domains.validate_projected_counts('prefix',27606,bad,d)
 except ValueError:pass
 else:raise AssertionError('PROJECTED_COUNT_DRIFT_ACCEPTED')
finally:pq.read_table=old_read
print('PASS actual source footer+94-native scope declarations before table reads; physical/projected mismatch guards')
