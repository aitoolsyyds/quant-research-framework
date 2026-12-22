"""Exactly two audited instruments. New input profile remains unadopted."""
from dataclasses import dataclass
from datetime import date,datetime
from pathlib import Path
from hashlib import sha256
import json,re,math,csv,gzip
PROFILE='NS2_FIXED_SNAPSHOT_FIRST_CONFIRMED_COMMON_PHYSICAL_ROW_V1_CANDIDATE'
ALLOWED={641563:'2024-05-13',641950:'2024-07-17'}
FIELDS=('open','high','low','close','closeadj','closeunadj','volume')
AXES=('source_namespace_id','native_security_id','carrier_row_group','carrier_row_offset','carrier_physical_ordinal','original_row_group','original_row_offset','source_row_id')
HERE=Path(__file__).resolve().parent

def need(ok,reason):
 if not ok:raise ValueError(reason)
def wire(x):return json.dumps(x,sort_keys=True,separators=(',',':'),ensure_ascii=False,allow_nan=False).encode()
def digest(x):return sha256(wire(x)).hexdigest()
def pin(path):
 path=Path(path).resolve();raw=path.read_bytes();return dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest())
def checked(ref):need(pin(ref['path'])==ref,'PIN_DRIFT');return Path(ref['path'])
def doc(path):return json.loads(Path(path).read_text())
def source_refs():
 refs=doc(HERE/'SOURCE_PINS.json')
 for r in refs.values():checked(r)
 return refs

def audited_axes(row):
 values={}
 for part in row['locator'].split(':')[1:]:
  k,v=part.split('=');values[k]=int(v)
 need(set(AXES)<=set(values),'AUDITED_PHYSICAL_AXES');return values

def ns2_locator(row,origin='REAL'):
 need(row.get('source_namespace_id')==2 and type(row.get('native_security_id'))is int and row['native_security_id']in ALLOWED,'ONLY_AUDITED_NAMESPACE2_INSTRUMENTS')
 need(all(type(row.get(k))is int and row[k]>=0 for k in AXES),'EXACT_EIGHT_INTEGER_AXES')
 prefix='A61_REAL:NS2:P:'if origin=='REAL'else'SYNTHETIC_A61:NS2:P:'
 return prefix+':'.join(str(row[k])for k in AXES)

@dataclass(frozen=True)
class NS2Boundary:
 origin:str
 native_id:int
 namespace:int
 coverage_start:str  # physical common start, NEVER an assertion of1997sourcecoverage
 coverage_end:str
 status:str
 reference:str
 input_complete_sha256:str
 native_index_sha256:str
 qualification_target_sha256:str
 verified_frame_set_sha256:str
 earliest_observed_date:str|None
 calendar_start:str
 source_role_audit_sha256:str
 source_input_acceptance_sha256:str
 first_common_physical_identity:str|None
 profile:str=PROFILE
 earlier_history_scope:str='PRE_SNAPSHOT_HISTORY_NOT_VERIFIED'
 seed_boundary_is_ipo:bool=False

class Context:
 def __init__(self,origin,corpus,acceptance_ref,indexes=None,first=None):
  need(origin in['REAL','ARTIFICIAL_NATIVE_SHAPE'],'EXPLICIT_ORIGIN');self.origin=origin;self.rows={(r['native'],r['date']):r for r in corpus};need(len(self.rows)==len(corpus),'NO_DUPLICATE_ROLE_ROWS')
  need(all(n in ALLOWED and r['namespace']==2 and r['role']=='COMMON_INSTRUMENT_FIXED_SNAPSHOT_CONFIRMED'and r['ordinary_ready']is True for(n,d),r in self.rows.items()),'AUDITED_COMMON_ROLE_ONLY')
  self.acceptance_ref=acceptance_ref;self.indexes=indexes or{};self.first=first or ALLOWED.copy();self.source_role_sha=acceptance_ref['sha256'];self.adoption=None;self.tickers={641563:'BKHA',641950:'MACI'};self.model_clocks={}
 @classmethod
 def real(cls):
  refs=source_refs();accept=doc(checked(refs['source_acceptance']));need(accept['status']=='ROOT778_NAMESPACE2_RICH_ROWS_AND_ORDINARY_EVIDENCE_QA_ADOPTED_INPUT_ONLY'and accept['counts']=={'641563':411,'641950':367}and {int(n):v['first_common_observed']for n,v in accept['first_common_candidates'].items()}==ALLOWED,'SOURCE_INPUT_ONLY_ACCEPTANCE')
  role_ref=accept['row_roles'];body=doc(checked(role_ref));c=cls('REAL',body['rows'],refs['source_acceptance']);c.source_role_sha=role_ref['sha256']
  ready=doc(checked(refs['rich_ready']));catalog=doc(checked(refs['merged_catalog']))
  c.parts={r['native']:r['facts']for r in ready['parts']};c.calendars={n:next(x['calendar']for x in catalog['records']if x['bucket']==n%64)for n in ALLOWED}
  calendar=checked(c.calendars[641563]);need(c.calendars[641563]==c.calendars[641950],'ONE_PINNED_XNAS_AXIS')
  with gzip.open(calendar,'rt')as f:timeline=list(csv.DictReader(f))
  c.model_clocks={date.fromisoformat(a['session_date']):datetime.fromisoformat(z['close'])for a,z in zip(timeline,timeline[1:])}
  c.indexes={n:next(x['native_index']for x in catalog['records']if x['bucket']==n%64)for n in ALLOWED}
  return c
 def adopt(self,ref):
  need(self.origin=='REAL','REAL_ADOPTION_ONLY');path=checked(ref);need(path==HERE/'ROOT_PROFILE_ADOPTION.json','EXACT_ROOT_PROFILE_ADOPTION_PATH')
  body=doc(path);need(body['status']=='ROOT_ADOPTED_NAMESPACE2_FIRST_CONFIRMED_COMMON_PROFILE'and body['profile']==PROFILE and body['source_input_acceptance']==self.acceptance_ref and body['allowed_natives']==sorted(ALLOWED)and body['source_role_audit_sha256']==self.source_role_sha,'ROOT_PROFILE_ADOPTION_EXACT_INPUTS')
  need(body['candidate_release']==pin(HERE/'RELEASE.json'),'ROOT_PROFILE_EXACT_CODE_RELEASE');self.adoption=ref
 def require_execution(self):
  need(self.origin=='ARTIFICIAL_NATIVE_SHAPE'or self.adoption is not None,'NAMESPACE2_PROFILE_NOT_ADOPTED_NO_EXECUTION')
  if self.origin=='REAL':checked(self.adoption)
 def validate_request(self,req):
  self.require_execution();native=req.get('ns2_native');need(type(native)is int and native in ALLOWED and req.get('source_role_input')==self.acceptance_ref and req.get('ns2_input_profile')==PROFILE and req.get('profile_adoption')==self.adoption,'NS2_EXACT_SOURCE_INPUT')
  if self.origin=='REAL':
   need(req['input_complete']==self.acceptance_ref and req['native_index']==self.indexes[native]and req['calendar']==self.calendars[native],'NS2_COMPLETE_IS_SOURCE_QA_NOT_D74')
   need(req['parts']==[self.parts[native]],'EXACT_ONE_NATIVE_NS2_PART_NO_NS1_OR_OTHER_NATIVE')
   manifest_ref=req['ns2_input_manifest'];manifest=doc(checked(manifest_ref))
   need(req['input_manifest_sha256']==manifest_ref['sha256']and manifest==dict(profile=PROFILE,native=native,source_role_input=self.acceptance_ref,source_role_audit_sha256=self.source_role_sha,profile_adoption=self.adoption,parts=req['parts'],native_index=req['native_index'],calendar=req['calendar'],target_sha256=req['target_sha256']),'ROLE_PROOF_MUST_REACH_PREPARED_PROVENANCE_HASH')
  return native
 def qa(self,rows,native,end):
  need(type(native)is int and native in ALLOWED,'TWO_NATIVE_DOMAIN');wanted={k for k in self.rows if k[0]==native and k[1]<=end};seen=set()
  for r in rows:
   need(type(r['date'])is date,'ROW_DATE32');key=native,r['date'].isoformat();need(key in wanted and key not in seen,'COMPLETE_ROLE_PREFIX_ROW_DOMAIN');seen.add(key);fact=self.rows[key];axes=audited_axes(fact)
   need(all(r.get(k)==axes[k]and type(r.get(k))is int for k in AXES),'NS2_ROW_EXACT_AUDITED_AXES')
   need(r['source_namespace_id']==2 and r['ordinary_observation_ready']is True and r['published_at']is r['available_at']is None,'KEEP_ORDINARY_PROOF_AND_ACTUAL_NULL')
   need(fact['ordinary_evidence_uris']and fact['source_carrier_uri']and r['ticker']==self.tickers[native],'ACTUAL_ORDINARY_EVIDENCE_URIS')
   if self.origin=='REAL':need(r['assumed_available_at']==self.model_clocks[r['date']],'UNCHANGED_STRICT_NEXTSESSION_CLOCK')
   # Role and earliest row do not depend on value quality; compare each quality
   # to its admitted row, never pick a later usable row.
   for f in FIELDS:
    q=fact['quality'][f];v=r[f];state='SOURCE_NULL'if v is None else'NONFINITE'if not math.isfinite(v)else'FINITE'
    need(q['value_state']==state and q['purpose_ready']is r[f+'_purpose_quality_ready']and q['domain_ready']is r[f+'_domain_ready'],'FIELD_QUALITY_AND_NULL_ROLE_SEPARATION')
  need(seen==wanted,'MISSING_COMMON_FIRST_OR_OTHER_PREFIX_ROWS');return seen
 def frame_boundary(self,req,frames,nplan,native,days,calendar,origin):
  self.require_execution();need(native==self.validate_request(req)and origin==self.origin,'NS2_EXACT_REQUEST_NATIVE')
  end=days[-1];indexed=nplan['observations'].get(str(native));need(indexed is not None and native not in nplan['natives_without_observations'],'OBSERVED_NS2_NOT_BASE_ABSENCE')
  windows=[w for w in indexed['windows']if w['day_start']<=end];pointers={(w['path'],w['cache_row_group'])for w in windows};need(len(pointers)==len(windows),'NO_DUPLICATE_FRAME_POINTERS');before=frames.used.copy();rows=frames.native(native,end)
  need(frames.used-before==pointers,'EXACT_HASH_VERIFIED_NS2_FRAME_SET');self.qa(rows,native,end)
  first=min((r['date'].isoformat()for r in rows),default=None);need(first==(self.first[native]if self.first[native]<=end else None),'FIRST_COMMON_NEVER_SKIP_BAD_NULL')
  b=NS2Boundary(origin,native,2,self.first[native],end,PROFILE,f'{PROFILE}:{self.acceptance_ref["sha256"]}:{native}',req['input_complete']['sha256'],req['native_index']['sha256'],req['target_sha256'],digest(windows),first,calendar[0]['date'],self.source_role_sha,self.acceptance_ref['sha256'],self.rows[native,first]['locator']if first else None)
  return rows,b,windows
 def anchor(self,api,boundary,calendar,observed,provenance):
  self.require_execution();b=boundary;need(type(b)is NS2Boundary and b.namespace==2 and b.native_id in ALLOWED and b.origin==api.origin==provenance['origin']==self.origin,'NS2_ORIGIN_BOUNDARY_NAMESPACE')
  need(b.status==b.profile==PROFILE and b.coverage_start==self.first[b.native_id]and b.source_role_audit_sha256==self.source_role_sha and b.source_input_acceptance_sha256==self.acceptance_ref['sha256'],'EXACT_COMMON_START_AND_ROLE_PROOF')
  need(b.reference==f'{PROFILE}:{self.acceptance_ref["sha256"]}:{b.native_id}'and b.input_complete_sha256==self.acceptance_ref['sha256'],'EXACT_NS2_PROOF_REFERENCE')
  need(all(re.fullmatch('[0-9a-f]{64}',v)for v in[b.native_index_sha256,b.qualification_target_sha256,b.verified_frame_set_sha256]),'EXACT_BOUNDARY_SHA_TYPES')
  ds=[r['date']for r in calendar];need(ds and ds==sorted(set(ds))and ds[0]==b.calendar_start and ds[-1]==b.coverage_end and all(d.isoformat()in set(ds)for d in observed),'KEEP_ORIGINAL_CALENDAR_GRID')
  if self.origin=='REAL':need(ds[0]=='1997-12-31','KEEP_QLIB_ORIGINAL_1997_GRID_NOT_A_SOURCE_COVERAGE_CLAIM')
  clock=datetime.fromisoformat;need(all(clock(r['close_at']).utcoffset()is not None and clock(r['ready_at']).utcoffset()is not None and clock(r['close_at'])<clock(r['ready_at'])for r in calendar)and all(clock(a['ready_at'])==clock(z['close_at'])for a,z in zip(calendar,calendar[1:])),'CONTIGUOUS_MODEL_CLOCK_GRID')
  wanted={date.fromisoformat(d)for n,d in self.rows if n==b.native_id and d<=b.coverage_end};need(set(observed)==wanted,'OBSERVED_COMMON_PREFIX_NOT_SUBSET')
  first=min((d.isoformat()for d in observed),default=None);need(first==b.earliest_observed_date==(self.first[b.native_id]if self.first[b.native_id]<=b.coverage_end else None),'EARLIEST_COMMON_PHYSICAL_ROW')
  need(b.first_common_physical_identity==(self.rows[b.native_id,first]['locator']if first else None),'FIRST_INSTRUMENT_ROW_IDENTITY')
  return first
