"""Bind an existing qualification projection and cache metadata; freeze samples before quotes."""
from pathlib import Path
from collections import Counter
from datetime import datetime
import json,hashlib,ast,csv,gzip,io
import numpy as np
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;BASE=GOAL.parent;PIPE=BASE/'本地自动流水线_2026-12-03'
YEAR='2011';BUCKET=44
ORIGINAL=PIPE/'validation/price265_2010_44/plan.py'
def need(ok,why):
 if not ok:raise ValueError(why)
def wire(x):return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()
def digest(x):return hashlib.sha256(wire(x)).hexdigest()
def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
def checked(ref):
 p=Path(ref['path']);need(p.is_relative_to(BASE) and p.resolve()==p and 'dependency_windows' not in p.name,'CONTROL_PATH');raw=p.read_bytes();need(hashlib.sha256(raw).hexdigest()==ref['sha256'] and len(raw)==ref.get('bytes',len(raw)),'CONTROL_PIN');return raw
def store(name,obj):
 p=HERE/name
 with p.open('xb') as f:f.write(wire(obj)+b'\n')
 return pin(p)
def main():
 adopted_path=BASE/'中控/新中控接手_2026-12-01/PRICE265首次真实验收方法与输入采用_v1.json';old=json.loads(adopted_path.read_text());meta=json.loads(checked(old['scope_pin']))
 full=json.loads((GOAL/'technical_full_history_scope_v1/SCOPE_READY.json').read_text());year=next(x for x in full['years'] if x['year']==YEAR);yp=json.loads(checked(year['scope']));idx=json.loads(checked(yp['qualification_index']));qraw=checked(yp['qualification_array'])
 native_index=json.loads(checked(meta['native_index']));census=json.loads(checked(meta['census']));days=[a['observation_session'] for a in idx['appointments']]
 with np.load(io.BytesIO(qraw),allow_pickle=False) as a:
  ids=a['native'];states=a['state'];need(a['date'].tolist()==[x['decision_session'] for x in idx['appointments']] and states.shape==(252,21052),'EXACT_ADOPTED_2011_MASK')
  pos=np.flatnonzero(ids%64==BUCKET);need({int(ids[j]) for j in pos}=={x['native'] for x in census['rows']},'FULL_BUCKET_CENSUS')
  targets={str(int(ids[j])):[days[i] for i in np.flatnonzero(states[:,j]==1)] for j in pos if (states[:,j]==1).any()}
  census_counts={label:int(np.sum(states[:,pos]==code)) for label,code in idx['state_codes'].items()}
 need(len(days)==252 and days==sorted(set(days)) and all(d.startswith(YEAR) for d in days),'2011_CALENDAR_AXIS')
 jobs={x['native']:x for x in yp['jobs'] if x['native']%64==BUCKET};need(set(jobs)=={int(n) for n in targets},'FULL_SCOPE_NATIVE_MATCH')
 for n,ds in targets.items():need(len(ds)==jobs[int(n)]['observations'] and hashlib.sha256(json.dumps(ds,separators=(',',':')).encode()).hexdigest()==jobs[int(n)]['observation_dates_sha256'],'EXACT_PREVIOUS_PROJECTION')
 calendar_raw=checked(meta['calendar']);calendar=list(csv.DictReader(io.TextIOWrapper(gzip.GzipFile(fileobj=io.BytesIO(calendar_raw)),encoding='utf-8-sig')));clocks={r['session_date']:datetime.fromisoformat(s['close'].replace('Z','+00:00')) for r,s in zip(calendar,calendar[1:]) if '1997-12-31'<=r['session_date']<=YEAR+'-12-31'}
 for app in idx['appointments']:
  t=clocks[app['observation_session']];need(t==datetime.fromisoformat(app['quote_ready_at'])==datetime.fromisoformat(app['qualification_asof_at']) and datetime.fromisoformat(app['score_at']).timestamp()==t.timestamp()+1,'EXACT_ASOF_SCORE_CLOCK')
 # Reuse original metadata-only selection, changing only its two year boundary literals.
 raw=ORIGINAL.read_text();tree=ast.parse(raw);functions={n.name:ast.get_source_segment(raw,n) for n in tree.body if isinstance(n,ast.FunctionDef) and n.name in ['metadata_boundaries','sample_selection']};need(len(functions)==2,'ORIGINAL_SELECTION_FUNCTIONS')
 src=functions['sample_selection'];need(src.count("'2010-01-01'")==src.count("'2009-07-01'")==1,'EXACT_BOUNDARY_SITES');src=src.replace("'2010-01-01'","'2011-01-01'").replace("'2009-07-01'","'2010-07-01'")
 ns=dict(need=need,START='1997-12-31',SAMPLE=('TALIB::EMA','TALIB::RSI','TALIB::SMA'),STC='TALIB::STC',Counter=Counter);exec(compile(functions['metadata_boundaries']+'\n'+src,str(ORIGINAL)+':2011_metadata_projection','exec'),ns)
 int_targets={int(n):d for n,d in targets.items()};earliest=ns['metadata_boundaries'](native_index,int_targets);coords,missing=ns['sample_selection'](days,int_targets,earliest,native_index['observations'],clocks)
 overlay=[]
 for item in old['closed_overlay_adoption']['ordinary_catalog_records']:
  required=item['bucket']==BUCKET and any(item['native']==int(n) and item['ordinary_first']<=ds[-1] for n,ds in targets.items());need(not required,'APPLICABLE_OVERLAY_MUST_BE_BOUND');overlay.append(dict(native=item['native'],bucket=item['bucket'],ordinary_first=item['ordinary_first'],requires_overlay=False))
 for ref in meta['parts']:
  part=Path(ref['path']);need(part.is_file() and part.stat().st_size==ref['bytes'],'PART_METADATA_SIZE_ONLY')
 catalog_ref=next(x for x in meta['input_controls'] if x['path'].endswith('C_技术265六日两桶校准入口准备_v125/readset.json'));catalog=json.loads(checked(catalog_ref));pairs=sorted((s['source_id'],c) for s in catalog['sources'] for c in s['components']);need(len(catalog['sources'])==265 and len(pairs)==316,'265_316_COMPONENT_AXIS')
 count=316*sum(map(len,targets.values()));need(count==sum(j['component_keys'] for j in jobs.values()),'ALL_SCOPE_KEYS')
 target_ref=store('TARGETS.json',dict(year=YEAR,bucket=BUCKET,targets=targets,target_sha256=digest(targets),component_keys=count,appointments=idx['appointments'],qualification_array=yp['qualification_array'],qualification_index=yp['qualification_index'],effects=False))
 spec=dict(status='PRESPECIFIED_BEFORE_MARKET_PARTS_2011_BUCKET44',year=YEAR,bucket=BUCKET,targets=target_ref,target_sha256=digest(targets),component_keys=count,catalog_components=pairs,samples=coords,sample_coordinates=len(coords),sample_cases=4*len(coords),true_no_history_pairs=len(missing),selection_source=pin(ORIGINAL),selection_changes=['year boundary2010-01-01 ->2011-01-01','short prior-year archive boundary2009-07-01 ->2010-07-01'],numeric_expected_frozen=False,price_body_reads=0,producer_output_reads=0,efficacy_authorized=False,effects=False)
 spec_ref=store('PRESPECIFIED_READY.json',spec)
 scope=dict(status='EXACT_SCOPE_AND_CACHE_METADATA_BOUND_NOT_COMPUTE_RELEASE',year=YEAR,bucket=BUCKET,definitions=265,components=316,component_keys=count,qualified_natives=len(targets),census_counts=census_counts,warmup_bound=['1997-12-31',YEAR+'-12-31'],targets=target_ref,prespecified=spec_ref,qual_index=yp['qualification_index'],qual_npz=yp['qualification_array'],calendar=meta['calendar'],native_index=meta['native_index'],census=meta['census'],parts=meta['parts'],input_controls=[r for r in meta['input_controls'] if '/2010/' not in r['path']],old_scope_source=old['scope_pin'],overlay_reassessment=overlay,prepared_bytes=sum(x['bytes'] for x in meta['parts']),part_content_rechecked=False,price_body_reads=0,factor_calls=0,execution_registered=False,full_scope_unchanged=True,efficacy_authorized=False,effects=False)
 store('SCOPE_READY.json',scope);print(json.dumps({k:v for k,v in scope.items() if k in ['status','component_keys','qualified_natives','census_counts','prepared_bytes','price_body_reads','factor_calls','execution_registered']},ensure_ascii=False));print('prespecified',len(coords),4*len(coords),'no_history',len(missing))
if __name__=='__main__':main()
