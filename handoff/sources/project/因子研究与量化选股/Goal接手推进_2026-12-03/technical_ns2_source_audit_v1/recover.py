"""Bounded778rich37/source-role audit. Never run a technical factor or new profile."""
from pathlib import Path
from collections import Counter
from contextlib import ExitStack
from bisect import bisect_right
from datetime import date,datetime
import csv,gzip,json,hashlib,importlib.util,sys,os,math,struct
from evidence import bind,role,locator,seed_candidate,day
HERE=Path(__file__).resolve().parent;BASE=HERE.parent
MASKS=dict(open=897,high=898,low=900,close=776,closeadj=800,closeunadj=832,volume=784)
def pin(path):
 path=Path(path).resolve();h=hashlib.sha256()
 with path.open('rb')as f:
  for b in iter(lambda:f.read(1048576),b''):h.update(b)
 return dict(path=str(path),bytes=path.stat().st_size,sha256=h.hexdigest())
def checked(ref):assert pin(ref['path'])==ref,ref['path'];return Path(ref['path'])
def doc(p):return json.loads(Path(p).read_text())
def save(p,x):
 with p.open('x')as f:json.dump(x,f,ensure_ascii=False,indent=2,allow_nan=False);f.write('\n')
 return pin(p)
def load(ref,name):
 p=checked(ref);s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m

def clocks(rows):
 out={};prev=None
 for r in rows:
  d=day(r['session_date']);at=datetime.fromisoformat(r['close']);assert at.tzinfo is not None and(prev is None or d>prev)
  if prev is not None:out[prev]=at
  prev=d
 assert date(2025,12,31)in out;return out

def equal_float(a,b):
 return a is None and b is None or type(a)in[int,float]and type(b)in[int,float]and struct.pack('>d',float(a))==struct.pack('>d',float(b))
def value_class(v):
 return 'SOURCE_NULL'if v is None else'NONFINITE'if not math.isfinite(v)else'FINITE'

def audit(refs):
 import pyarrow as pa
 import pyarrow.parquet as pq
 pa.set_cpu_count(2);pa.set_io_thread_count(2)
 mapping=doc(checked(refs['mapping']));conversion=doc(checked(refs['conversion']));ready=doc(checked(refs['rich_ready']));catalog=doc(checked(refs['merged_catalog']));descriptor=doc(checked(refs['descriptor']))
 identities=pq.read_table(checked(refs['identity']),use_threads=False).to_pylist();actions=pq.read_table(checked(refs['actions']),use_threads=False).to_pylist()
 proofs={m['permaticker']:bind(m,identities,actions,refs)for m in mapping['mappings']}
 assert set(proofs)=={641563,641950}and mapping['preseparation_policy']=='unassignedquarantine,notordinarywarmup;do notinferIPO fromfirstprice'
 raw=pq.read_table(checked(ready['source']),use_threads=False).to_pylist();assert len(raw)==1234
 # Quarantinedpresep: project only identity/date/originalordinal columns, no OHLCV.
 pre=pq.read_table(checked(refs['preseparation']),columns=['date','source_ticker','ticker','candidate_permaticker','permaticker','ordinary_start','source_row_id','missing_reason'],use_threads=False).to_pylist();assert len(pre)==55
 assert all(r['permaticker']is None and r['missing_reason']=='BEFORE_EXPLICIT_COMMON_UNIT_SEPARATION_CLASS_PRICE_NOT_CERTIFIED'and role(r,proofs[r['candidate_permaticker']])=='PRESEPARATION_UNASSIGNED_NOT_COMMON_WARMUP'for r in pre)
 assert not({r['source_row_id']for r in pre}&{r['source_row_id']for r in raw})
 prefix=descriptor['source_row_group_prefix'];assert prefix[0]==0 and prefix==sorted(set(prefix))
 framesmod=load(refs['frames'],'_ns2_original_frames');digestmod=load(refs['digest'],'_ns2_independent_c89_digest')
 perrow=[];firsts=[];allseen=set();precounts=Counter(r['candidate_permaticker']for r in pre);physical_rows=0;actual_reads=[]
 for n in sorted(proofs):
  proof=proofs[n];bucket=n%64;c=next(r for r in catalog['records']if r['bucket']==bucket);index=doc(checked(c['native_index']));baseindex=doc(checked(index['base_index']))
  assert n in baseindex['natives_without_observations']and str(n)not in baseindex['observations']and n not in index['natives_without_observations']
  part=next(p for p in ready['parts']if p['native']==n);assert part['source_namespace_id']==2 and part['rows']=={641563:411,641950:367}[n]
  assert index['source_carriers']['2:0']==dict(start=0,rows=1234)
  calendar=checked(c['calendar'])
  with gzip.open(calendar,'rt')as f:nextclose=clocks(csv.DictReader(f))
  req=dict(parts=[part['facts']],prepared_encoded_cap=part['facts']['bytes'])
  with ExitStack()as stack:
   reader=framesmod.Frames(req,index,stack,digestmod,64*(1<<20));rows=reader.native(n,'2025-12-31')
   assert len(rows)==part['rows']and reader.used=={(part['facts']['path'],0)};actual_reads.extend(reader.reads)
  assert len(rows)==len({r['date']for r in rows})and min(r['date']for r in rows).isoformat()==part['day_start']==proof['ordinary_start']
  fullordinary=[r for r in raw if r['permaticker']==n];assert len(fullordinary)=={641563:639,641950:595}[n]
  assert all(role(r,proof)=='COMMON_INSTRUMENT_FIXED_SNAPSHOT_CONFIRMED'and r['snapshot_id']==mapping['source_snapshot']for r in fullordinary)
  selected={i:r for i,r in enumerate(raw)if r['permaticker']==n and day(r['date'])<=date(2025,12,31)}
  assert len(selected)==len(rows)and set(selected)==set(range(part['carrier_ordinals'][0],part['carrier_ordinals'][1]+1))
  records=[]
  for rich in rows:
   offset=rich['carrier_physical_ordinal'];source=selected[offset]
   assert rich['native_security_id']==source['permaticker']==n and rich['source_namespace_id']==2
   assert rich['date']==day(source['date'])and rich['ticker']==source['ticker']and rich['source_row_id']==source['source_row_id']
   assert rich['carrier_row_group']==0 and rich['carrier_row_offset']==offset and offset<1234
   ordinal=rich['source_row_id'];g=bisect_right(prefix,ordinal)-1;assert 0<=g<len(prefix)-1 and 0<=ordinal-prefix[g]<prefix[g+1]-prefix[g]
   assert rich['original_row_group']==g and rich['original_row_offset']==ordinal-prefix[g]
   assert rich['published_at']is rich['available_at']is None
   assert rich['assumed_available_at']==source['available_at']==nextclose[rich['date']]
   assert rich['ordinary_observation_ready']is source['ordinary_observation_ready']is True
   assert rich['field_issue_mask']==source['field_issue_mask']and rich['source_lastupdated_date']==(None if source['lastupdated']is None else day(source['lastupdated']))
   diagnostics={}
   for field,mask in MASKS.items():
    v=rich[field];assert equal_float(v,source[field]),('FLOAT_BITS_OR_NULL',n,offset,field)
    domain=None if v is None else math.isfinite(v)and(v>=0 if field=='volume'else v>0)
    assert rich[field+'_purpose_quality_ready']is((rich['field_issue_mask']&mask)==0)and rich[field+'_domain_ready']is domain
    diagnostics[field]=dict(value_state=value_class(v),purpose_ready=rich[field+'_purpose_quality_ready'],domain_ready=rich[field+'_domain_ready'])
   loc=locator(rich);assert loc not in allseen;allseen.add(loc)
   role_name=role(source,proof);assert role_name=='COMMON_INSTRUMENT_FIXED_SNAPSHOT_CONFIRMED'
   record=dict(namespace=2,native=n,date=rich['date'].isoformat(),source_row_id=ordinal,locator=loc,role=role_name,ordinary_ready=True,source_carrier_uri=Path(ready['source']['path']).as_uri()+f'#row_index={offset}',ordinary_evidence_uris=[x['uri']for x in proof['identity_rows']+proof['separation_rows']],mapping_uri=Path(refs['mapping']['path']).as_uri()+f'#permaticker={n}',quality=diagnostics,evidence_resolution='NEW_SIDECAR_JOIN_TO_EXISTING_PINNED_MAPPING_AND_EVIDENCE_ROWS_NOT_AN_ORIGINAL_RICH37_URI_COLUMN')
   records.append(record);perrow.append(record);physical_rows+=1
  prior=[r for r in pre if r['candidate_permaticker']==n]
  firsts.append(dict(native=n,source_start=proof['ordinary_start'],rich37_ordinary_carrier_earliest=part['day_start'],source_ordinary_overlay_earliest=min(day(r['date'])for r in fullordinary).isoformat(),preseparation_unassigned_carrier_span=[min(day(r['date'])for r in prior).isoformat(),max(day(r['date'])for r in prior).isoformat()],raw_alias_carrier_earliest_not_common_seed=min(day(r['date'])for r in prior).isoformat(),preseparation_rows_not_claimed_units=True,first_common_candidate=seed_candidate(records),preseparation_unassigned_rows=precounts[n],full_ordinary_rows=len(fullordinary),audited_rich_rows=len(rows),base_known_absence_verified=True,profile_adopted=False))
 assert physical_rows==778 and len(allseen)==778 and sum(precounts.values())==55
 rowsref=save(HERE/'ROW_ROLE_AUDIT.json',dict(rows=perrow,proofs=list(proofs.values()),formula_calls=0,formal_credit=0))
 save(HERE/'AUDIT.json',dict(status='778_REAL_RICH_ROWS_AND_ORDINARY_EVIDENCE_AUDITED_PENDING_ROOT_PROFILE_ADOPTION',pid=os.getpid(),rows=778,source_overlay_rows_read=1234,preseparation_identity_rows_read=55,identity_evidence_rows=len(identities),action_evidence_rows=len(actions),row_audit=rowsref,first_common_candidates=firsts,source_reads=dict(rich_parts=actual_reads,ordinary_source=ready['source'],preseparation_identity_projection=refs['preseparation']),formulas_or_tol_modified=False,formula_calls=0,prior_daily6_recomputed=False,new_seed_profile_adopted=False,strict_historical_pit=False,final_factor_certified=False,formal_credit=0))
 print(json.dumps(dict(rows=778,natives=2,new_seed_profile_adopted=False,formula_calls=0,formal_credit=0)))
def main():
 assert sys.argv[1:]==['audit','technical.ns2.source.qa'];refs=doc(HERE/'SOURCE_PINS.json')
 for ref in doc(HERE/'RELEASE.json')['pins'].values():checked(ref)
 for key,ref in refs.items():
  if key not in['preseparation']:checked(ref)
 audit(refs)
if __name__=='__main__':main()
