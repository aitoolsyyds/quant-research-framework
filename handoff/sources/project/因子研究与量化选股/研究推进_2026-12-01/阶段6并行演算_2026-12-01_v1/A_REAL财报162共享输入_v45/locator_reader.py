"""Read-only resume interface over the produced locator; not a financial fact reader."""
from pathlib import Path
import json
HERE=Path(__file__).resolve().parent
def projection_plan(target_ticker=None):
 p=json.loads((HERE/'fact_quality_projection_budget.json').read_text())
 if target_ticker is not None:
  import pyarrow.parquet as pq
  keys=pq.read_table(HERE/'selected_key_locators.parquet',columns=['part_id','row_group','k0','parquet_physical_ordinal']).to_pylist();parts={x['part_id']for x in keys if x['k0']==target_ticker};p['readset']=[x for x in p['readset']if x['part_id']in parts]
 return p

def facts_ready():return False

def read_facts(*args,**kwargs):
 raise RuntimeError('NOT_GENERATED: source G5 facts/quality projection awaits bounded footer metadata; locator is not numeric facts')
