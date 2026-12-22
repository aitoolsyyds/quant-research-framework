"""Artificial input bundle relocation using original numeric checkpoint and NS2 wrapper."""
from pathlib import Path
from datetime import date,datetime,timezone
import json,sys
import reuse as r
sys.path.insert(0,str(r.CAND));c=r.load(r.CAND/'context.py','context');N=r.NATIVE
root=Path(sys.argv[1]).resolve();root.mkdir();source=root/'source';(source/'source_frame').mkdir(parents=True)
raw=dict(native_security_id=N,date=date(2024,5,13),source_namespace_id=2,source_row_id=90,original_row_group=0,original_row_offset=90,field_issue_mask=0,assumed_available_at=datetime(2024,5,14,20,tzinfo=timezone.utc),published_at=None,available_at=None,ticker='BKHA',carrier_row_group=0,carrier_row_offset=0,carrier_physical_ordinal=0,source_lastupdated_date=date(2024,5,14),ordinary_observation_ready=True)
for f in c.FIELDS:raw.update({f:None if f=='close'else 10.0,f+'_purpose_quality_ready':True,f+'_domain_ready':None if f=='close'else True})
fact=dict(namespace=2,native=N,date='2024-05-13',role='COMMON_INSTRUMENT_FIXED_SNAPSHOT_CONFIRMED',ordinary_ready=True,locator='A61_REAL_NS2:'+':'.join(f'{k}={raw[k]}'for k in c.AXES),ordinary_evidence_uris=['ARTIFICIAL_ROLE'],source_carrier_uri='ARTIFICIAL_SOURCE',quality={f:dict(value_state='SOURCE_NULL'if raw[f]is None else'FINITE',purpose_ready=True,domain_ready=raw[f+'_domain_ready'])for f in c.FIELDS})
ctx=c.Context('ARTIFICIAL_NATIVE_SHAPE',[fact],dict(path='/ARTIFICIAL/input.json',bytes=1,sha256='a'*64));binding=dict(native=N,end='2024-05-13',input='a'*64)
cp=r.checkpoint(ctx);cp.save(source/'source_frame',{N:[raw]},binding);r.save(source/'source_frame/BOUNDARY.json',dict(artificial=True));(source/'coordinate_window.parquet').write_bytes(b'ARTIFICIAL_LOCATOR_METADATA_NOT_A_QUOTE')
refs={p.name:r.pin(p)for p in(source/'source_frame').iterdir()};refs['coordinate_window.parquet']=r.pin(source/'coordinate_window.parquet');before=list(refs.values());dest=root/'renamed_destination';r.copy_bundle(source,dest,refs);values,_=cp.load(dest/'source_frame',binding);assert values[N]==[raw]and values[N][0]['close']is None
assert before==[r.pin(x['path'])for x in before]
checks=['original_checkpoint_save','relative_commit_copy_rename_original_load','37field_identity_and_NULL_preserved','source_unchanged']
try:r.copy_bundle(source,dest,refs)
except ValueError:checks.append('existing_destination_rejected')
else:raise AssertionError()
identity=dest/'source_frame/NS2_SOURCE_IDENTITY.json';identity.write_bytes(identity.read_bytes()+b' ')
try:cp.load(dest/'source_frame',binding)
except ValueError:checks.append('relocated_sidecar_tamper_rejected')
else:raise AssertionError()
bad=dict(refs);bad['block_000/COMMIT.json']=refs['window.parquet']
try:r.copy_bundle(source,root/'must_not_exist',bad)
except ValueError:checks.append('factor_member_rejected')
else:raise AssertionError()
assert not(root/'must_not_exist').exists();print(json.dumps(dict(status='ARTIFICIAL_RELOCATION_ORIGINAL_CHECKPOINT_PASSED',checks=checks,count=len(checks),real_source_copied=False,production_calls=0)))
