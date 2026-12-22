"""Original C94 numeric checkpoint plus six lossless source-identity columns."""
from pathlib import Path
from datetime import date,datetime
from types import SimpleNamespace
import json
from context import need,pin,checked,digest,PROFILE
EXTRA=('ticker','carrier_row_group','carrier_row_offset','carrier_physical_ordinal','source_lastupdated_date','ordinary_observation_ready')
def encode(v):
 if type(v)is date:return dict(_type='date32',value=v.isoformat())
 need(v is None or type(v)in[str,int,bool],'EXPLICIT_IDENTITY_METADATA_TYPE');return v
def decode(v):
 if type(v)is dict:
  need(set(v)=={'_type','value'}and v['_type']=='date32','DATE32_METADATA_ONLY');return date.fromisoformat(v['value'])
 return v

def local_pin(root,name):
 ref=pin(root/name);return dict(name=name,bytes=ref['bytes'],sha256=ref['sha256'])
def local_checked(root,ref):
 need(set(ref)=={'name','bytes','sha256'}and ref['name']in['window_manifest.json','NS2_SOURCE_IDENTITY.json'],'ONLY_EXACT_LOCAL_CHECKPOINT_MEMBERS')
 path=root/ref['name'];actual=pin(path);need(actual['bytes']==ref['bytes']and actual['sha256']==ref['sha256'],'LOCAL_CHECKPOINT_MEMBER_SHA');return path

def checkpoint(original,context):
 def save(root,payload,binding):
  context.require_execution();items=[]
  for n,rows in payload.items():
   need(n in context.first,'KNOWN_NS2_NATIVE_CHECKPOINT');context.qa(rows,n,binding['end'])
   for r in rows:
    need(set(r)==set(original.COLUMNS)|set(EXTRA),'EXACT_RICH37_NO_DROPPED_COLUMNS')
    items.append(dict(native=n,date=r['date'].isoformat(),source_row_id=r['source_row_id'],extra={k:encode(r[k])for k in EXTRA}))
  manifest=original.save(root,payload,binding)
  side=root/'NS2_SOURCE_IDENTITY.json'
  with side.open('x')as f:json.dump(dict(profile=PROFILE,source_role_audit_sha256=context.source_role_sha,binding=binding,items=items),f,ensure_ascii=False,indent=2)
  commit=dict(profile=PROFILE,binding=binding,numeric_manifest=local_pin(root,'window_manifest.json'),identity=local_pin(root,'NS2_SOURCE_IDENTITY.json'),source_role_audit_sha256=context.source_role_sha)
  with(root/'NS2_CHECKPOINT_COMMIT.json').open('x')as f:json.dump(commit,f,ensure_ascii=False,indent=2)
  # Exercise exactly the restoration path before publishing the original annual
  # source-frame directory; numerical data is still the original C94 wire.
  restored,_=load(root,binding);need(original.describe(restored)==manifest['natives'],'UNCHANGED_ORIGINAL_NUMERIC_WIRE');return manifest
 def load(root,binding):
  context.require_execution();commit=json.loads((root/'NS2_CHECKPOINT_COMMIT.json').read_text());need(commit['profile']==PROFILE and commit['binding']==binding and commit['source_role_audit_sha256']==context.source_role_sha,'NS2_CHECKPOINT_IDENTITY')
  local_checked(root,commit['numeric_manifest']);meta=json.loads(local_checked(root,commit['identity']).read_text());need(meta['binding']==binding and meta['profile']==PROFILE and meta['source_role_audit_sha256']==context.source_role_sha,'IDENTITY_SIDECAR_SCOPE')
  values,manifest=original.load(root,binding);extras={(r['native'],r['date'],r['source_row_id']):r['extra']for r in meta['items']};need(len(extras)==len(meta['items']),'NO_DUPLICATE_IDENTITY_ROW')
  seen=set()
  for n,rows in values.items():
   for r in rows:
    key=n,r['date'].isoformat(),r['source_row_id'];need(key in extras and key not in seen,'SOURCE_METADATA_EXACT_JOIN');seen.add(key);need(set(extras[key])==set(EXTRA),'ALL_SIX_COLUMNS_PRESERVED');r.update({k:decode(v)for k,v in extras[key].items()})
   context.qa(rows,n,binding['end'])
  need(seen==set(extras),'NO_ORPHAN_IDENTITY_ROWS');return values,manifest
 return SimpleNamespace(save=save,load=load)
