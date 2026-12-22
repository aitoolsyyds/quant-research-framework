"""Pinned existing single-native frames and adopted qualification; no kernel entry."""
from pathlib import Path
from types import ModuleType
from contextlib import ExitStack
from datetime import date,datetime
import sys,json,hashlib,gzip,csv,io
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent;G=H.parent;B=G.parent
NUM=B/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';PIPE=B/'本地自动流水线_2026-12-03'
NATIVE=119247;TASK='chnr.technical.input.projection.v1';VERSION='CHNR119247_D74_EXISTING_FRAMES_NEWQUAL_V4_INPUT_V1'
def pin(path):
 path=Path(path).resolve();assert path.name!='dependency_windows.json';h=hashlib.sha256()
 with path.open('rb')as f:
  for chunk in iter(lambda:f.read(1048576),b''):h.update(chunk)
 return dict(path=str(path),bytes=path.stat().st_size,sha256=h.hexdigest())
def file_stat(path):
 s=Path(path).stat();return(s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns)
def checked(ref):
 path=Path(ref['path']);assert path.is_absolute()and path.resolve()==path
 before=file_stat(path);actual=pin(path);assert file_stat(path)==before and all(actual[k]==ref[k]for k in ['path','bytes','sha256']),('SOURCE_DRIFT',ref['path'])
 if 'stat_identity'in ref:assert list(before)==ref['stat_identity'],'RAW_SOURCE_STAT_DRIFT'
 return path
def doc(path):return json.loads(Path(path).read_text())
def save(path,data):
 with Path(path).open('x')as f:json.dump(data,f,ensure_ascii=False,indent=2,allow_nan=False);f.write('\n')
def digest(value):return hashlib.sha256(json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()).hexdigest()
def load(ref,name):
 path=checked(ref);m=ModuleType(name);m.__file__=str(path);sys.modules[name]=m;exec(compile(path.read_bytes(),str(path),'exec'),vars(m));return m

def setup():
 controls=doc(H/'SOURCE_PINS.json')
 for r in controls['pins']:checked(r)
 root=doc(checked(controls['qualification_adoption']));assert root['status']=='ROOT_ADOPTED_ISOLATED_CHNR_COMPLETE_QUALIFICATION_AND_TARGET_UNION_FOR_INCREMENTAL_INPUT_ADAPTATION'and root['factor_production_adopted']is False
 qready=doc(checked(root['ready']));release=doc(checked(root['release']))
 for r in release['files']:checked(r)
 binding=doc(checked(qready['binding']));assert binding['payload']['qualification_version']==root['qualification_version']==qready['qualification_version']
 carrier=doc(checked(controls['carrier']));oldidx=doc(checked(carrier['native_index']));complete=doc(checked(carrier['input_complete']));contract=doc(checked(carrier['input_contract']));desc=doc(checked(controls['descriptor']));assert desc['source']==contract['source']and contract['overlay_namespace_2_used']is False
 frames=load(controls['frames_code'],'_chnr_original_annual_frames');qa=load(controls['qa_code'],'_chnr_original_C89_frame_qa');projection=load(controls['projection_code'],'_chnr_original_A68_projection');a73=load(controls['a73_code'],'_chnr_original_A73_schema');batch=load(controls['batch_code'],'_chnr_original_target_selector')
 def no_kernel(*args,**kwargs):raise RuntimeError('FACTOR_KERNEL_CALL_FORBIDDEN_IN_INPUT_QA')
 frames.runtime=frames.compute=batch.runtime=no_kernel
 assert pin(controls['frames_code']['path'])['sha256']=='717bc60491a244becea179d873348dd565c9f2a5fc3623ec419a07b296c2d1f1'
 assert desc['source']['source_snapshot_id']=='sharadar-full-history-2026-12-01-fixed-snapshot'and contract['carrier_namespace']==carrier['carrier_namespace']
 schema=pa.schema([*projection.SCHEMA,('open',pa.float64()),('open_purpose_quality_ready',pa.bool_()),('open_domain_ready',pa.bool_())]);calendarref=complete['public_references']['XNAS_alias_schedule_1971_2026.csv.gz'];raw=checked(calendarref).read_bytes()
 with gzip.open(io.BytesIO(raw),'rt')as f:calendar=list(csv.DictReader(f))
 sessions=np.array([np.datetime64(r['session_date'],'D').astype('int64')for r in calendar]);closes=pa.array([datetime.fromisoformat(r['close'])for r in calendar],type=pa.timestamp('ns',tz='UTC')).cast(pa.int64()).to_numpy()
 assert np.all(np.diff(sessions)>0)and calendarref['sha256']==binding['payload']['original_rules']['calendar']['sha256']
 original=oldidx['observations'][str(NATIVE)];assert original['observations']==7044 and original['ever_nasdaq_candidate']is False and len(original['windows'])==11
 candidates={r['native']for r in doc(checked(carrier['census']))['rows']};assert NATIVE in candidates
 return dict(controls=controls,root=root,qready=qready,qualification_binding=binding,carrier=carrier,oldidx=oldidx,complete=complete,contract=contract,descriptor=desc,frames=frames,qa=qa,projection=projection,a73=a73,batch=batch,schema=schema,calendarref=calendarref,sessions=sessions,closes=closes,candidates=candidates)

def schedules(ctx):
 daily=doc(checked(ctx['qready']['daily']));union=doc(checked(ctx['qready']['targets']));result={};allapps=[]
 for year,rec in sorted(daily['years'].items()):
  idx=doc(checked(rec['index']));assert idx['qualification_version']==ctx['root']['qualification_version']and idx['source_binding']==ctx['qready']['binding']
  with np.load(checked(rec['raster']),allow_pickle=False)as a:days=ctx['batch'].mask_from_carrier(NATIVE,{k:a[k]for k in ['native','state','date']},idx,idx['appointments'])
  scope=doc(checked(next(r['target_scope']for r in union['daily_bucketyear_targets']if r['bucket']==15 and r['year']==year)));job,=[r for r in scope['jobs']if r['native']==NATIVE];assert len(days)==job['observations']and job['component_keys']==len(days)*316
  result[year]=dict(year=year,days=days,appointments=idx['appointments'],qualification_array=rec['raster'],qualification_index=rec['index'],adopted_target_scope=pin(next(r['target_scope']['path']for r in union['daily_bucketyear_targets']if r['bucket']==15 and r['year']==year)))
  allapps.extend(idx['appointments'])
 assert sum(len(x['days'])for x in result.values())==4024;return result,allapps

def frame_reader(ctx,index,stack):
 req=dict(parts=ctx['carrier']['parts'],prepared_encoded_cap=sum(r['bytes']for r in ctx['carrier']['parts']));return ctx['frames'].Frames(req,index,stack,ctx['qa'],128<<20)

def input_binding(ctx):
 p=dict(input_version=VERSION,native=NATIVE,namespace=1,qualification_adoption=ctx['controls']['qualification_adoption'],qualification_ready=ctx['root']['ready'],qualification_binding=ctx['qready']['binding'],qualification_source_fingerprint=ctx['qualification_binding']['source_fingerprint'],old_carrier=ctx['controls']['carrier'],old_native_index=ctx['carrier']['native_index'],old_input_complete=ctx['carrier']['input_complete'],unchanged_parts=ctx['carrier']['parts'],raw_A73_source=ctx['controls']['raw_source'],source_descriptor=ctx['controls']['descriptor'],input_contract=ctx['carrier']['input_contract'],source_snapshot=ctx['descriptor']['source'],frames_code=ctx['controls']['frames_code'],independent_qa_code=ctx['controls']['qa_code'],target_selector_code=ctx['controls']['batch_code'],calendar=ctx['calendarref'],projection_code_release=pin(H/'CODE_RELEASE.json'),actual_published_at=None,actual_available_at=None,fixed_snapshot_conditional_model=True)
 return dict(payload=p,source_fingerprint=digest(p))

def window_rows(rows,apps):
 dates=[r['date'].isoformat()for r in rows];assert dates==sorted(set(dates));lookup={d:i for i,d in enumerate(dates)}
 for a in apps:
  day=a['observation_session'];assert day in lookup;i=lookup[day];clock=rows[i]['assumed_available_at'];assert clock is not None and clock==datetime.fromisoformat(a['quote_ready_at'])and clock<=datetime.fromisoformat(a['score_at'])
  assert i+1==int(np.searchsorted(dates,day,side='right'))
  yield dict(native=NATIVE,observation=day,decision=a['decision_session'],score_at=a['score_at'],qualification_node=a['qualification_node'],prefix_end_exclusive=i+1,last_source_row_id=rows[i]['source_row_id'],latest_required_at=clock.isoformat(),source_namespace_id=1,input_version=VERSION)
