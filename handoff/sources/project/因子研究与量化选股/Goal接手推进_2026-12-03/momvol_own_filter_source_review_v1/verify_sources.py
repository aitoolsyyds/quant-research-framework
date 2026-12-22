"""Source/metadata integrity only; no market payload or operator imports."""
from pathlib import Path
import json,hashlib
H=Path(__file__).resolve().parent
pins=json.loads((H/'SOURCE_PINS.json').read_text())
for name,ref in pins.items():
 raw=Path(ref['path']).read_bytes()
 assert len(raw)==ref['bytes']and hashlib.sha256(raw).hexdigest()==ref['sha256'],name
source=Path(pins['primary_python']['path']).read_text()
assert source.index('how="inner"')<source.index('df_pd["_observed"] = True')<source.index('df_pd["_observed_rolling"] = True')<source.index('alias("obs_num")')
assert 'pl.col("obs_num") < 23'in source
master=Path(pins['signal_master_builder']['path']).read_text()
assert "df['shrcd'].isin([10, 11, 12])"in master and "df['exchcd'].isin([1, 2, 3])"in master
reader=Path(pins['bucket00_input_reader']['path']).read_text()
assert "'2009-07-01'<=d<='2025-12-31'"in reader
full=json.loads(Path(pins['full_input_acceptance']['path']).read_text())
assert full['buckets']==64
result=dict(status='SOURCE_PINS_AND_JOIN_COUNTER_ORDER_VERIFIED_NOT_REAL_GATE',sources=len(pins),buckets=64,real_market_payload_opens=0,formal_credit=0)
with (H/'SOURCE_CHECK.json').open('x')as f:json.dump(result,f,ensure_ascii=False,indent=2)
print(json.dumps(result))
