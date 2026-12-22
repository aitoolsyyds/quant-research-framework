"""Independent namespace2 input reader. Never imports production/private adapters."""
from pathlib import Path
from collections import defaultdict
from datetime import datetime
from bisect import bisect_right
import json,math
import pyarrow as pa
import pyarrow.parquet as pq
PROFILE='NS2_FIXED_SNAPSHOT_FIRST_CONFIRMED_COMMON_PHYSICAL_ROW_V1_CANDIDATE'
FIRST={641563:'2024-05-13',641950:'2024-07-17'}
AXES=('source_namespace_id','native_security_id','carrier_row_group','carrier_row_offset','carrier_physical_ordinal','original_row_group','original_row_offset','source_row_id')

def audit_axis(fact):
 out={}
 for token in fact['locator'].split(':')[1:]:
  name,value=token.split('=');out[name]=int(value)
 return tuple(out[k]for k in AXES)

class Binding:
 def __init__(self,roles,parts,prefix,first,*,origin):
  if origin not in['REAL','ARTIFICIAL_NS2_READER_FIXTURE']:raise ValueError('EXPLICIT_READER_ORIGIN')
  self.origin=origin;self.roles={(r['native'],r['date']):r for r in roles};self.parts=parts;self.prefix=prefix;self.first=first
  assert len(self.roles)==len(roles)and set(first)<=set(FIRST)
  assert prefix==sorted(set(prefix))and prefix[0]==0
 @classmethod
 def real(cls,p,meta):
  adopt=p.document(meta['ns2_profile_adoption']);root=p.document(meta['ns2_source_acceptance'])
  p.need(adopt['status']=='ROOT_ADOPTED_NAMESPACE2_FIRST_CONFIRMED_COMMON_PROFILE'and adopt['profile']==PROFILE and adopt['source_input_acceptance']==meta['ns2_source_acceptance'],'PROFILE_ADOPTED_INPUTS_ONLY_NOT_EXPECTED_PASS')
  p.need(root['status']=='ROOT778_NAMESPACE2_RICH_ROWS_AND_ORDINARY_EVIDENCE_QA_ADOPTED_INPUT_ONLY'and root['counts']=={'641563':411,'641950':367},'ROOT_INPUT_ROLE_QA')
  roles=p.document(root['row_roles']);p.need(len(roles['rows'])==778 and sum(r['native']==641563 for r in roles['rows'])==411 and sum(r['native']==641950 for r in roles['rows'])==367,'ALL778_ADMITTED_ROLE_ROWS');ready=p.document(meta['ns2_rich_ready']);audit=p.document(root['audit']);descriptor=p.document(meta['ns2_source_descriptor'])
  p.need(adopt['source_role_audit_sha256']==root['row_roles']['sha256']and {r['facts']['path']:r['facts']for r in ready['parts']}=={r['path']:r for r in audit['source_reads']['rich_parts']},'PARTS_AND_ROW_ROLES_MATCH_REAL_INPUT_ACCEPTANCE')
  first={int(n):v['first_common_observed']for n,v in root['first_common_candidates'].items()};p.need(first==FIRST,'EXACT_DECLARED_INSTRUMENT_FIRST')
  return cls(roles['rows'],{r['native']:r for r in ready['parts']},descriptor['source_row_group_prefix'],first,origin='REAL')

def read_selected(p,binding,meta,plan,index,clocks,frame):
 """Keep original8MiB frame/container caps and all math downstream unchanged."""
 ceilings={}
 for c in plan['coordinates']:
  n=c['native'];p.need(type(n)is int and n in FIRST,'TWO_NS2_INSTRUMENTS_ONLY');ceilings[n]=max(c['day'],ceilings.get(n,'1997-12-31'))
 p.need(ceilings,'ZERO_NS2_SAMPLE_SCOPE_IS_NOT_NUMERIC_ACCEPTANCE')
 chosen=defaultdict(list)
 for n,end in sorted(ceilings.items()):
  p.need(n not in index['natives_without_observations'],'NS2_NOT_BASE_KNOWN_ABSENCE')
  for w in index['observations'][str(n)]['windows']:
   if w['day_start']<=end:chosen[w['path']].append((n,w))
 expected_paths={binding.parts[n]['facts']['path']for n in ceilings};p.need({r['path']for r in meta['parts']}==expected_paths,'NO_BASE_OR_OTHER_NATIVE_QUOTE_PARTS')
 fetched=defaultdict(dict);audited=[];bytes_read=0
 for ref in meta['parts']:
  spec=next(v for v in binding.parts.values()if v['facts']==ref)
  raw,_=p.read(Path(ref['path']),ref,role='prepared_quote_part',cap=8*p.MIB);bytes_read+=len(raw)
  p.need(bytes_read<=p.BODY_CAP-meta['qual_npz']['bytes'],'ORIGINAL_ENCODED_BODY_CAP')
  pf=pq.ParquetFile(pa.BufferReader(raw),pre_buffer=False)
  try:
   p.need(len(pf.schema_arrow)==37 and pf.num_row_groups==1 and pf.metadata.num_rows==spec['rows'],'NS2_RICH37_ONE_NATIVE_FRAME')
   for n,w in chosen[ref['path']]:
    p.need(w['cache_row_group']==0 and w['rows']==spec['rows']and w['hash']==spec['hash']and w['part_sha256']==ref['sha256'],'EXACT_AUDITED_OVERLAY_FRAME')
    p.need(0<pf.metadata.row_group(0).total_byte_size<=8*p.MIB,'UNCHANGED8MIB_FRAME_CAP');t=pf.read_row_group(0,use_threads=False)
    p.need(t.nbytes<=8*p.MIB and frame.frame_digest(t)==spec['hash'],'GENERIC_C89_INDEPENDENT_FULL_FRAME_HASH')
    days=[d.isoformat()for d in t['date'].to_pylist()];p.need(days==sorted(set(days))and(days[0],days[-1])==(spec['day_start'],spec['day_end'])and spec['day_start']==binding.first[n],'FIRST_COMMON_PHYSICAL_ORDER')
    carrier=index['source_carriers'][f"2:{w['source_group']}"];confirmed=0
    for row,d in zip(t.to_pylist(),days,strict=True):
     if d>ceilings[n]:continue
     fact=binding.roles[n,d];axis=tuple(row[k]for k in AXES)
     p.need(all(type(v)is int and v>=0 for v in axis)and axis==audit_axis(fact)and axis[0]==2 and axis[1]==n,'EXACT_NAMESPACE_NATIVE_BOTH_PHYSICAL_AXES')
     p.need(fact['namespace']==2 and fact['role']=='COMMON_INSTRUMENT_FIXED_SNAPSHOT_CONFIRMED'and fact['ordinary_ready']is row['ordinary_observation_ready']is True and fact['ordinary_evidence_uris']and fact['source_carrier_uri'],'KEEP_ORDINARY_ROLE_EVIDENCE')
     ordinal=row['source_row_id'];rg=bisect_right(binding.prefix,ordinal)-1
     p.need(0<=rg<len(binding.prefix)-1 and row['original_row_group']==rg and row['original_row_offset']==ordinal-binding.prefix[rg]and 0<=row['original_row_offset']<binding.prefix[rg+1]-binding.prefix[rg],'ORIGINAL_DESCRIPTOR_ORDINAL')
     p.need(row['carrier_row_group']==w['source_group']and row['carrier_physical_ordinal']==carrier['start']+row['carrier_row_offset']and 0<=row['carrier_row_offset']<carrier['rows'],'NAMESPACE2_CARRIER_NOT_LOCAL_CACHE_RG')
     p.need(row['published_at']is row['available_at']is None and d in clocks and row['assumed_available_at']==clocks[d],'ACTUAL_NULL_AND_STRICT_NEXTSESSION_CLOCK')
     value=row['close'];p.need(row['close_purpose_quality_ready']is((row['field_issue_mask']&776)==0)and row['close_domain_ready']is(None if value is None else math.isfinite(value)and value>0),'UNCHANGED_CLOSE_MASK_DOMAIN_NULL_RULE')
     p.need(d not in fetched[n],'NO_DUPLICATE_NATIVE_DATE');fetched[n][d]=row;confirmed+=1
    audited.append(dict(part=ref,native=n,cache_row_group=0,frame_rows=len(t),decoded_bytes=t.nbytes,selected_past_rows=confirmed,full_typed_frame_sha256=spec['hash'],ordinary_evidence_retained=True,namespace=2))
    p.need(p.peak_rss()<1024*p.MIB,'UNCHANGED1GIB_RSS_CAP')
  finally:pf.close()
 for n,end in ceilings.items():
  wanted={d for(native,d)in binding.roles if native==n and d<=end};p.need(set(fetched[n])==wanted,'FULL_CONFIRMED_COMMON_PREFIX_NOT_VALID_ROWS_ONLY')
  declared=plan['indexed_first_physical_by_target'][str(n)];p.need(declared==binding.first[n]and(min(fetched[n])if fetched[n]else None)==(declared if declared<=end else None),'FIRST_COMMON_NOT_RESET_OR_SKIP_BAD_NULL')
 return fetched,audited

def independent_leaf(p,n,d,observed,clocks,cutoff,core):
 row=observed.get(d);target=clocks[d]
 if row is None:return[d,f'B54_REAL:NS2:ABSENT:{n}:{d}:close',target.isoformat(),'SOURCE_NULL']
 p.need(row['source_namespace_id']==2 and row['native_security_id']==n,'NS2_LEAF_ONLY');state,_=core.valid_close(d,observed,cutoff,target)
 addr='B54_REAL:NS2:P:'+':'.join(str(row[k])for k in AXES)+':close';stamp=row['assumed_available_at']
 return[d,addr,stamp.isoformat()if stamp is not None else None,state]
