from pathlib import Path
from copy import deepcopy
from datetime import date,datetime,timezone
import json
from evidence import role,seed_candidate,locator,day
H=Path(__file__).resolve().parent
mapping=dict(permaticker=641563,source_ticker='BKHA',security_id='SHARADAR:641563',ordinary_observation_start='2024-05-13',excluded_unit_native_id=641785)
proof=dict(mapping=mapping)
base=dict(permaticker=641563,source_ticker='BKHA',ticker='BKHA',security_id='SHARADAR:641563',date=date(2024,5,13),ordinary_start=date(2024,5,13),identity_mapping_version='missing-prices-overlay-v1',mapping_basis='DIRECT_SAME_NATIVE_FIGI_CUSIP_AND_EXPLICIT_SEPARATION',ordinary_observation_ready=True,mapping_confirmed_in_fixed_snapshot=True)
cases=[]
def check(name,patch,want):
 got=role(dict(base,**patch),proof);assert got==want,(name,got);cases.append(name)
check('first_common_on_explicit_separation',{},'COMMON_INSTRUMENT_FIXED_SNAPSHOT_CONFIRMED')
check('same_ticker_unit_native_not_common',dict(permaticker=641785),'OTHER_NATIVE_INSTRUMENT_EXCLUDED')
check('presep_unassigned_not_asserted_units',dict(date=date(2024,5,10),permaticker=None,candidate_permaticker=641563,ordinary_observation_ready=False),'PRESEPARATION_UNASSIGNED_NOT_COMMON_WARMUP')
check('presep_flagtrue_is_contradiction',dict(date=date(2024,5,10)),'CONTRADICTORY_ORDINARY_FLAG_BEFORE_SEPARATION')
check('unknown_ordinary_aftersep',dict(ordinary_observation_ready=None),'UNRESOLVED_ORDINARY_ROLE')
check('wrong_alias_not_relatedticker_guess',dict(ticker='BKHAU'),'UNRESOLVED_ORDINARY_ROLE')
first=dict(native=641563,namespace=2,date='2024-05-13',role='COMMON_INSTRUMENT_FIXED_SNAPSHOT_CONFIRMED',source_row_id=10,quality=dict(close=dict(value_state='SOURCE_NULL',purpose_ready=False,domain_ready=None)))
later=dict(first,date='2024-05-14',source_row_id=11,quality=dict(close=dict(value_state='FINITE',purpose_ready=True,domain_ready=True)))
r=seed_candidate([later,first]);assert r['seed']==first and not r['quality_used_to_choose_seed'];cases.append('bad_null_common_first_never_skipped')
r=seed_candidate([later,first,dict(first,date='2024-05-10',role='OTHER_NATIVE_INSTRUMENT_EXCLUDED')]);assert r['seed']==first;cases.append('earlier_otherclass_not_warmup')
r=seed_candidate([later,first,dict(first,date='2024-05-10',role='PRESEPARATION_UNASSIGNED_NOT_COMMON_WARMUP')]);assert r['seed']==first;cases.append('presep_unassigned_excluded_by_existing_role_policy')
r=seed_candidate([first,dict(first,date='2024-05-13',role='UNRESOLVED_ORDINARY_ROLE')]);assert r['seed']is None;cases.append('unknown_samecommon_first_not_silently_skipped')
r=seed_candidate([dict(first,date='2025-01-02'),first]);assert r['seed']==first;cases.append('2025_preserves2024_first_common')
row=dict(source_namespace_id=2,native_security_id=641563,source_row_id=10,original_row_group=0,original_row_offset=10,carrier_row_group=0,carrier_row_offset=0,carrier_physical_ordinal=0)
l=locator(row);assert l.startswith('A61_REAL_NS2:')and 'source_namespace_id=2'in l;cases.append('namespace_in_locator_identity')
try:locator(dict(row,source_namespace_id=1))
except AssertionError:cases.append('ns1_not_masqueraded_as_ns2')
else:raise AssertionError('ns1accepted')
assert day(datetime(2024,5,13))==date(2024,5,13);cases.append('naive_midnight_date_wire')
try:day(datetime(2024,5,13,tzinfo=timezone.utc))
except ValueError:cases.append('aware_timestamp_not_silently_date_cast')
else:raise AssertionError('datecastaware')
with(H/'TEST_RESULT.json').open('x')as f:json.dump(dict(status='15_ARTIFICIAL_ROLE_AND_SEED_CHRONOLOGY_CASES_PASSED',checks=len(cases),quote_reads=0,seed_profile_adopted=False,formula_calls=0,formal_credit=0),f,indent=2)
print(len(cases),'role/seed artificial checks passed')
