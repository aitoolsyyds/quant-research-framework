"""Active v22.1 local projected input view; never opens original typed sourceparts."""
import hashlib,json,sys
from pathlib import Path
sys.dont_write_bytecode=True
import pyarrow as pa,pyarrow.parquet as pq
P=Path(__file__).resolve().parent
from signed_input_gate import require
from asof_input import available_history as _accepted_available_history
VERSION='D.shared-native-cohort-input.22.1-identity-context-overlay'
def iter_input_parts():
 c=json.loads((P/'input_contract.json').read_text());require(c) # BEFORE any localcache hash/decode
 fixes=pq.read_table(P/'recovery_v1/identity_context_overlay.parquet').to_pylist();overlay={r['parquet_physical_ordinal']:r for r in fixes}
 for f in sorted((P/'facts').glob('*.parquet')):
  facts=pq.read_table(f);quality=pq.read_table(P/'quality'/f.name);ids=facts['parquet_physical_ordinal'].to_pylist();assert ids==quality['parquet_physical_ordinal'].to_pylist()
  originals=facts['identity_resolution'].to_pylist();active=[]
  for ordinal,old in zip(ids,originals):
   x=overlay[ordinal];assert old==x['identity_resolution_original'];active.append(x['identity_resolution_active'])
  # Only derivedidentity context column changes. IntegernativeID and all otherphysicalfields preserved.
  i=facts.schema.get_field_index('identity_resolution');facts=facts.set_column(i,'identity_resolution',pa.array(active,pa.string()))
  yield {'facts':facts,'quality':quality,'version':VERSION,'source_part_index':int(f.stem)}

def available_history(*args,**kwargs):
 """Preserve relevant unclocked facts ratherthan silentlyselect older clocked facts."""
 out=_accepted_available_history(*args,**kwargs)
 unresolved={r['reportperiod']for r in out['all_vintages']if r['assumed_available_at']is None}
 for r in out['selected']:
  if r['reportperiod']in unresolved:r.update(value=None,status='unresolved_source_timing_no_old_fallback')
 # Retain explicit affectedkeys even if theacceptedselector had noavailable group.
 keys={(r['reportperiod'],r['field'])for r in out['selected']}
 for r in out['all_vintages']:
  if r['reportperiod']in unresolved and (r['reportperiod'],r['field'])not in keys:
   x=dict(r,value=None,status='unresolved_source_timing_no_old_fallback');out['selected'].append(x);keys.add((r['reportperiod'],r['field']))
 out['unresolved_timing_reportperiods']=sorted(unresolved,key=str)
 return out
