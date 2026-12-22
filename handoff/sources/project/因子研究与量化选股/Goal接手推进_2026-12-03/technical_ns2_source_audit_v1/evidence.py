"""Instrument role precedes value quality. No price/formula operations."""
from pathlib import Path
from datetime import date,datetime

def day(v):
 if type(v)is date:return v
 if isinstance(v,datetime):
  if v.tzinfo is not None or any([v.hour,v.minute,v.second,v.microsecond,getattr(v,'nanosecond',0)]):raise ValueError('DATE_COLUMN_TIMESTAMP_MUST_BE_NAIVE_MIDNIGHT')
  return v.date()
 if type(v)is str:return date.fromisoformat(v)
 raise ValueError('EXPLICIT_DATE32_OR_ISO_DATE')
def reference(ref,row):return dict(uri=Path(ref['path']).as_uri()+f'#row_index={row}',artifact=ref,row_index=row)

def bind(mapping,identities,actions,refs):
 n=mapping['permaticker'];alias=mapping['source_ticker'];current=mapping['current_snapshot_ticker'];unit=mapping['excluded_unit_ticker'];sep=mapping['ordinary_observation_start']
 target=[(i,r)for i,r in enumerate(identities)if r['table']=='stocks'and r['ticker']==current]
 source=[(i,r)for i,r in enumerate(identities)if r['ticker']==alias]
 units=[(i,r)for i,r in enumerate(identities)if r['table']=='stocks'and r['ticker']==unit]
 assert len(target)==len(units)==1 and source
 ti,tr=target[0];ui,ur=units[0]
 assert str(tr['permaticker'])==str(n)and tr['figi']==mapping['figi']and tr['cusips']==mapping['cusips']
 assert all(str(r['permaticker'])==str(n)and all(r[k]==tr[k]and r[k]not in[None,'']for k in['figi','cusips','category'])for i,r in source)
 assert int(ur['permaticker'])==mapping['excluded_unit_native_id']!=n and ur['figi']!=tr['figi']
 sep_rows=[(i,r)for i,r in enumerate(actions)if r['ticker']==current and r['action']=='spacunitseparation'and r['contraticker']==unit and str(r['date'])==sep]
 change=[(i,r)for i,r in enumerate(actions)if r['ticker']==current and r['action']=='tickerchangeto'and r['contraticker']==alias and str(r['date'])==sep]
 assert len(sep_rows)==len(change)==1
 proof=dict(native=n,ordinary_start=sep,mapping=mapping,identity_rows=[reference(refs['identity'],i)for i,r in target+source+units],separation_rows=[reference(refs['actions'],i)for i,r in sep_rows+change],mapping_contract=refs['mapping'],conditional_fixed_snapshot=True,historical_publication_certified=False)
 return proof

def role(raw,proof):
 m=proof['mapping'];n=m['permaticker'];pid=raw.get('permaticker');candidate=raw.get('candidate_permaticker',pid);d=day(raw['date']);sep=day(m['ordinary_observation_start'])
 if pid==m['excluded_unit_native_id']:return 'OTHER_NATIVE_INSTRUMENT_EXCLUDED'
 if candidate!=n:return 'UNRESOLVED_NATIVE_IDENTITY'
 if d<sep:
  if raw.get('ordinary_observation_ready')is True:return 'CONTRADICTORY_ORDINARY_FLAG_BEFORE_SEPARATION'
  return 'PRESEPARATION_UNASSIGNED_NOT_COMMON_WARMUP'
 required=(pid==n and raw.get('ticker')==raw.get('source_ticker')==m['source_ticker'] and raw.get('security_id')==m['security_id']and raw.get('identity_mapping_version')=='missing-prices-overlay-v1'and raw.get('mapping_basis')=='DIRECT_SAME_NATIVE_FIGI_CUSIP_AND_EXPLICIT_SEPARATION'and raw.get('ordinary_observation_ready')is True and raw.get('mapping_confirmed_in_fixed_snapshot')is True and day(raw['ordinary_start'])==sep)
 return 'COMMON_INSTRUMENT_FIXED_SNAPSHOT_CONFIRMED'if required else'UNRESOLVED_ORDINARY_ROLE'

def locator(row):
 keys=['source_namespace_id','native_security_id','source_row_id','original_row_group','original_row_offset','carrier_row_group','carrier_row_offset','carrier_physical_ordinal']
 assert all(type(row.get(k))is int and row[k]>=0 for k in keys)and row['source_namespace_id']==2
 return 'A61_REAL_NS2:'+':'.join(f'{k}={row[k]}'for k in keys)

def seed_candidate(records):
 """Keep the first confirmed common bar even if its values/quality are unusable."""
 common=sorted((r for r in records if r['role']=='COMMON_INSTRUMENT_FIXED_SNAPSHOT_CONFIRMED'),key=lambda r:day(r['date']))
 first=common[0]if common else None
 unresolved=[r for r in records if r['role'].startswith(('UNRESOLVED','CONTRADICTORY'))and(first is None or day(r['date'])<=day(first['date']))]
 if unresolved:return dict(status='REQUIRES_INSTRUMENT_ROLE_RESOLUTION',seed=None,unknown_rows=len(unresolved),profile_adopted=False)
 return dict(status='VENDOR_FIRST_CONFIRMED_COMMON_ROW_CANDIDATE_PENDING_ROOT_PROFILE'if first else'NO_CONFIRMED_COMMON_ROW',seed=first,seed_boundary_is_ipo=False,earlier_history_scope='PRE_SNAPSHOT_HISTORY_NOT_VERIFIED',quality_used_to_choose_seed=False,profile_adopted=False)
