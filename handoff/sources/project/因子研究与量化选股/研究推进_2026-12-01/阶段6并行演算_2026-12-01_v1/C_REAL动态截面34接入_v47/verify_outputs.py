from pathlib import Path
from fractions import Fraction as F
from bisect import bisect_left
from collections import Counter
import json,hashlib,math,os,resource,time,io
import numpy as np
import pyarrow as pa,pyarrow.parquet as pq
from runtime import PLAN,RealContext
from native033_overlay import NativeRuntime
H=Path(__file__).resolve().parent;ownreads=[];checks=[];start=time.time()
def read(p):
 b=p.read_bytes();ownreads.append(dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest()));return b
def obj(p):return json.loads(read(p))
def check(n,b):
 if not b:raise AssertionError(n)
 checks.append(n)
def quantile(xs,q):
 ordered=sorted(x for x in xs if x is not None);edges=[]
 levels=[i*(1./q) for i in range(q+1)];levels[-1]=1.
 for i,p in enumerate(levels):
  if p*q!=i:levels[i]=math.nextafter(p,1.)
 for p in levels:
  pos=(len(ordered)-1)*p;lo=int(pos);hi=min(lo+1,len(ordered)-1);g=pos-lo;a,b=ordered[lo],ordered[hi];e=b-(b-a)*(1-g) if g>=.5 else a+(b-a)*g
  if not edges or edges[-1]!=e:edges.append(e)
 return [None if v is None or len(edges)<2 else (1 if v==edges[0] else bisect_left(edges,v)) for v in xs]
results={};sources={};datasets={}
for phase in ['daily','monthly']:
 out=H/(phase+'_run1');axes=obj(out/'prepared_axes.json');manifest=obj(out/'generation_manifest.json');ledger=obj(out/'input_IO.json');result=obj(out/'run_result.json');results[phase]=result
 check(phase+'_input_each_once_exact_budget',len(ledger['reads'])==len(PLAN[phase+'_readset']) and ledger['bytes']==PLAN[phase+'_bytes'] and all(r['opens']==1 for r in ledger['reads']))
 check(phase+'_all_expected_source_keys',result['source_count']==len(PLAN[phase+'_sources']) and result['rows']==2590*result['source_count'])
 arrays=dict(np.load(io.BytesIO(read(out/'prepared_inputs.npz')),allow_pickle=False));datasets[phase]=(axes,arrays)
 for r in manifest['files']:
  if not r['path'].endswith('.parquet'):continue
  b=read(Path(r['path']));check('output_pin:'+r['source_id'],len(b)==r['bytes'] and hashlib.sha256(b).hexdigest()==r['sha256']);rows=pq.read_table(pa.BufferReader(b)).to_pylist();sources[r['source_id']]=rows
  check('exact_keys_REAL_NULL_clock:'+r['source_id'],{x['security_id'] for x in rows}==set(next(iter(axes['schedule'].values()))['output_ids']) and len(rows)==2590 and all(x['origin']=='REAL' and x['test_only'] is False and x['raw'] is None if x['status']!='VALID' else x['origin']=='REAL' and math.isfinite(x['raw']) for x in rows) and all(x['latest_input_available_at'] is None or x['latest_input_available_at']<=PLAN['signal'] for x in rows))
  z=obj(out/(r['source_id'].replace(':','_')+'_trace.json'));nodes=z['trace_nodes']
  def clock(root):
   ats=[]
   for f,records in root['leaf_ranges'].items():
    for native,ranges in records:
     check('leaf_native_in_axis',native in set(axes['native_axis']))
     ats.extend(axes['calendar'][b]['input_ready_at'] for a,b in ranges)
   for parent in root['parent_node_ids']:
    check('parent_present',parent in nodes);ats.append(nodes[parent]['latest_required_clock'])
   return max((a for a in ats if a is not None),default=None)
  # Validate recoverable node references and output root clock; exact leaf locators resolve via saved axes/ordinal matrices.
  for nid,node in nodes.items():
   expected=clock(node['direct_dependencies']);recorded=node['latest_required_clock']
   check('node_clock_envelope',expected is None or recorded is not None and expected<=recorded)
  for x in rows:
   root=json.loads(x['dependency_trace_root']);expected=clock(root)
   check('output_clock_envelope',expected is None or x['latest_input_available_at'] is not None and expected<=x['latest_input_available_at'])
# Independent full033 rational ratio ordering and original-native-key boundary actual call, checkpoint only.
axes,a=datasets['daily'];ids=axes['native_axis'];ix={p:i for i,p in enumerate(ids)};pool=axes['pools'][-1]['members'];t=252
ratios={p:F.from_float(float(a['open'][ix[p],t]))/F.from_float(float(a['close'][ix[p],t])) for p in pool};ordered=sorted(ratios.values());N=len(ordered);oracle={p:F(bisect_left(ordered,v)+__import__('bisect').bisect_right(ordered,v)+1,2*N) for p,v in ratios.items()}
check('033_all2590_exact_ratio_rank',all(F(r['exact_fraction'])==oracle[r['security_id']] for r in sources['FORMULAIC101:033']))
ctx=RealContext(ids,axes['calendar'],axes['pools'],next(iter(axes['schedule'].values())),'daily',snapshots=[PLAN['source_snapshot_id']],input_refs=[{'path':str(H/'daily_run1/prepared_axes.json'),'source_original_reopens':0}])
def leaf(p,t,f):
 i=ix[p];ordinal=int(a['ordinals'][i,t]);v=float(a[f][i,t]);state='VALID' if ordinal>=0 and math.isfinite(v) and v>0 and a['common_unit_ready'][i,t]==1 and not int(a['field_issue_mask'][i,t])&{'open':897,'close':776}[f] else 'KNOWN_DOMAIN_INVALID';return v if state=='VALID' else None,state,axes['calendar'][t]['input_ready_at'],(ordinal,f)
ctx.leaf_provider=leaf;rt=NativeRuntime();z=rt.calculate('FORMULAIC101:033',ctx);prior={r['security_id']:r for r in sources['FORMULAIC101:033']}
check('033_original_native_direct_core_equal',all((r['raw'],r['status'],r['latest_input_available_at'],r['exact_fraction'])==tuple(prior[r['security_id']][k] for k in ['raw','status','latest_input_available_at','exact_fraction']) for r in z['rows']))
for r in z['rows']:r['execution_version']='C47_REAL_NATIVE033_KEY_BOUNDARY_V1_1'
(H/'033_native_key_effective.json').write_text(json.dumps(z,ensure_ascii=False,separators=(',',':'))+'\n')
# All monthly outputs independently reconstructed from the saved REAL preparation, source qcut scalar profile (not pandas/production).
axes,a=datasets['monthly'];ids=axes['native_axis'];prices=a['price_index'];volume=a['monthly_volume'];n=len(ids)
def momentum(i,start,end):
 xs=[float(prices[i,k]) for k in range(37-start,37-end+1)];return None if any(not math.isfinite(v) for v in xs) else float(F.from_float(xs[-1])/F.from_float(xs[0])-1)
short=[momentum(i,6,1) for i in range(n)];long=[momentum(i,37,13) for i in range(n)];mean=[]
for i in range(n):
 vs=[F.from_float(float(v)) for v in volume[i,-6:] if math.isfinite(float(v))];mean.append(float(sum(vs)/len(vs)) if len(vs)>=5 else None)
qshort5=quantile(short,5);qlong5=quantile(long,5);qshort10=quantile(short,10);qvol3=quantile(mean,3)
rev={p:1. if (s,l)==(5,1) else 0. if (s,l)==(1,5) else None for p,s,l in zip(ids,qshort5,qlong5)};vol={p:float(qshort10[i]) if a['observed_count_lower'][i]>=24 and qvol3[i]==3 and qshort10[i] is not None else None for i,p in enumerate(ids)}
for sid,expected in [('OSAP:2026.10:MomRev',rev),('OSAP:2026.10:MomVol',vol)]:check('independent_full2590_scalar_qcut:'+sid,all(r['raw']==expected[r['security_id']] for r in sources[sid]))
# Compact check names counted rather than retaining millions of repeated strings.
result=dict(status='PASS_OWN_OUTPUT_READBACK_AND_LIMITED_INDEPENDENT_LITERALS',PID=os.getpid(),checks=len(checks),check_counts=dict(Counter(checks)),source_count=len(sources),rows=sum(len(x) for x in sources.values()),independent_numeric_scope='Full033 exact Fraction ratio rank2590 and monthlyMomRev/MomVol scalar qcut5180; other31 daily math reused, no claim new independent full formulas',source_original_reopens=0,old_factor_result_reads=0,own_output_read_bytes=sum(x['bytes'] for x in ownreads),own_reads=ownreads,RSS_peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,elapsed=time.time()-start,execution_overlay='033_native_key_effective.json only supersedes original033 row/trace boundary; no math/raw/status/clock change',metadata_issue='Progress body_opens=0 retained from START, stale after load. Authoritative input_IO records71/68 once opens; not zero body reads.',count_evidence='Full A16 lower counts resolve old partial proof; no first observation-as-IPO assumption.')
(H/'output_readback.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print('OUTPUT_READBACK_PASS',result['checks'],result['rows'],result['RSS_peak'],flush=True)
