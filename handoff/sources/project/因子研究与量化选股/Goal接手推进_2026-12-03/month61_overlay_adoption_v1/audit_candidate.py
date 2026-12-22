"""Audit existing prepared overlay only; no raw source reopen or factor calculation."""
from pathlib import Path
import json,hashlib,sys,gzip,csv,bisect,datetime,collections
import pyarrow.parquet as pq
HERE=Path(__file__).resolve().parent;BASE=HERE.parents[1];NUM=BASE/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';A68=NUM/'A_MONTH61校准输入物化_v68';ROOT=A68/'materialized_v1'
sys.path.insert(0,str(A68));import projection_domain as domain

def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
def check(ref):
 p=Path(ref['path']);actual=pin(p);assert actual['bytes']==ref['bytes'] and actual['sha256']==ref['sha256'];return p

def main():
 preflight=json.loads((BASE/'本地自动流水线_2026-12-03/month61_remaining_queue_plan_v1/preflight_result.json').read_bytes());ref=preflight['overlay']['payload_pin'];payload=check(ref)
 schedule=json.loads((NUM/'A_MONTH61余62桶正式排程_v97/month61_remaining_schedule.json').read_bytes());commit_ref=schedule['overlay_unreleased']['commit'];commit=json.loads(check(commit_ref).read_bytes());assert commit['payload']['sha256']==ref['sha256'] and commit['selected_rows']==778
 manifest=json.loads((ROOT/'prepared_manifest.json').read_bytes());controls={Path(r['path']).name:r for r in manifest['control_pins']};conversion=json.loads(check(controls['conversion_contract.json']).read_bytes());mapping=conversion['carrier_namespace']['2']['mappings']
 calendar_ref,=(r for r in manifest['public_references'] if r['purpose']=='calendar');calendar=check(calendar_ref)
 with gzip.open(calendar,'rt') as f:sessions=list(csv.DictReader(f))
 dates=[datetime.date.fromisoformat(r['session_date']) for r in sessions];assert dates==sorted(set(dates))
 table=pq.read_table(payload);assert table.schema.equals(domain.SCHEMA,check_metadata=True) and table.num_rows==778
 assert domain.exact_hash(table)==commit['logical_row_and_value_sha256'],'LOGICAL_CONTENT_DRIFT'
 seen=set();summary=collections.defaultdict(list)
 for row in table.to_pylist():
  native=row['native_security_id'];m=mapping[str(native)];day=row['date'];key=(native,day);assert key not in seen;seen.add(key)
  assert row['source_namespace_id']==2 and row['ticker']==m['source_ticker'] and day>=datetime.date.fromisoformat(m['ordinary_observation_start'])
  assert row['ordinary_observation_ready'] is True and row['published_at'] is row['available_at'] is None
  next_session=bisect.bisect_right(dates,day);expected=datetime.datetime.fromisoformat(sessions[next_session]['close']);assert row['assumed_available_at']==expected,'CONDITIONAL_CLOCK_DRIFT'
  assert row['carrier_row_group']==0 and row['carrier_row_offset']==row['carrier_physical_ordinal'] and row['original_row_offset']>=0
  summary[native].append(day)
 assert set(summary)=={641563,641950}
 report=dict(status='EXISTING_OVERLAY_ALL778_ROWS_IDENTITY_SCHEMA_HASH_AND_CONDITIONAL_CLOCK_VERIFIED_NOT_MIXED_INPUT_RELEASE',payload=ref,commit=commit_ref,conversion=controls['conversion_contract.json'],calendar=calendar_ref,validator=pin(A68/'projection_domain.py'),rows=778,natives={str(n):dict(rows=len(ds),start=min(ds).isoformat(),end=max(ds).isoformat()) for n,ds in summary.items()},affected=preflight['overlay']['affected'],annual_keys=126331,overlay_sensitive_keys=2318,raw_source_opens=0,factor_values_computed=0,strict_historical_pit=False,remaining=['compose two namespaces with original base cache and exact physical locators','independent expectations for all four complete annual axes','native compute/check and shared transaction adoption'],effects=False)
 (HERE/'CANDIDATE_INPUT_READBACK.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in report.items() if k in ['status','rows','natives','annual_keys','overlay_sensitive_keys','raw_source_opens']},ensure_ascii=False))
if __name__=='__main__':main()
