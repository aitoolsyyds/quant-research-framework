from pathlib import Path
from fractions import Fraction as F
import json,hashlib,sys,importlib.util,collections,math,resource
H=Path(__file__).resolve().parent;P=H.parent;ROOT=Path.cwd();NUM=ROOT/'因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1';A=NUM/'A_HT证书与有理域修复_v19';OLD=NUM/'A_HT_MAMA完整状态_v17';auth=json.loads((P/'HT完整状态V19旧区间证书重验中控授权_v1.json').read_text())
sys.path.insert(0,str(A));sys.path.append(str(OLD/'public_review'));from phase_domain_v19 import certify;from domain_reference import zero
stage=ROOT/'因子研究与量化选股/研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1/reader.py';sys.path.insert(0,str(stage.parent));sp=importlib.util.spec_from_file_location('ROOT_HT_CERT_STAGE5',stage);mod=importlib.util.module_from_spec(sp);sp.loader.exec_module(mod);reader=mod.Stage5Reader();approval=P/'阶段5总体中控验收_v1.json'
for sid in auth['existing_results_scope']['source_ids']:
 d=reader.read_for_use(sid,'inReal',purpose='stage6_numeric_validation',**reader.guard_identity(),binding={'fields':['stocks.close']},stage5_approval={'path':str(approval),'sha256':hashlib.sha256(approval.read_bytes()).hexdigest()});assert d.allowed
count=collections.Counter();pins=[];IO=0;contexts=collections.defaultdict(set)
for pin in auth['files']:
 path=Path(pin['path']);before=path.stat();raw=path.read_bytes();IO+=len(raw);assert len(raw)==pin['bytes']and hashlib.sha256(raw).hexdigest()==pin['sha256'];data=json.loads(raw);del raw;pins.append(pin)
 for row in data['outputs']:
  for name,values in row.items():
   if name=='ordinal':continue
   for component,v in enumerate(values):
    count[name]+=1;contexts[name].add(component)
    if name=='HT_TRENDMODE':assert type(v['raw'])is int and v['raw']in (0,1)and v['possible']==[v['raw']]and v['status']=='CERTIFIED_INTEGER';count['integers']+=1;continue
    count['floats']+=1;iv=v.get('interval')
    if iv is None:assert v['raw']is None;count['undefined']+=1;continue
    assert iv['scale_power2']==512;lo,hi=F(int(iv['lo']),1<<512),F(int(iv['hi']),1<<512);mid=(lo+hi)/2;answer=float(mid);inside=all(abs(F(answer)-x)<=F(1,10**12)+F(1,10**10)*abs(x)for x in (lo,hi))
    assert v['raw']==(answer if inside else None);assert v['status']==('CERTIFIED'if inside else'ERROR_BOUND_EXCEEDS_FIXED_TOL');count['certified'if inside else'noncertified']+=1
 if data['kind']=='HT':
  sm={s['ordinal']:s['smoothed']for s in data['states']}
  for state in data['states']:
   n=state['phase_branch'].get('N');t=state['ordinal']
   if n is None or n<2:continue
   w=[sm.get(t-j,dict(lo='0',hi='0',scale_power2=512))for j in range(n)]
   if any(x['lo']!=x['hi']for x in w):continue
   exact=[F(int(x['lo']),1<<x['scale_power2'])for x in w]
   for label,vals in [('sin',[v-exact[-j%n]for j,v in enumerate(exact)]),('cos',[v+exact[-j%n]for j,v in enumerate(exact)])]:
    z=certify(vals,n);assert z['zero_exact']==zero(tuple(vals),n);count['domain_'+label]+=1
 assert before.st_size==path.stat().st_size and before.st_mtime_ns==path.stat().st_mtime_ns
assert IO==10833439 and count['floats']==3527 and count['integers']==693 and count['domain_sin']==count['domain_cos']==717
result=dict(status='PASS_ROOT_STORED_INTERVAL_CERTIFICATES_AND_INDEPENDENT_MOEBIUS_DOMAIN',counts=dict(count),float_status_or_value_changes=0,domain_mismatches=0,old_result_bytes=IO,old_files=2,price_packet_reads=0,original_reads=0,V16_reads=0,recurrence_reruns=0,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,input_pins=pins,actual_stage5_roles_before_body=True,prefix20='Inherited frozenmetadata; notnewpayloadreread',scope='All4220storedhistoryoutputs; v19endpoint-relativebounds checkedusing rootFractioncondition withoutimportnumeric;717sin+717cosdomains crosscheckedindependentMoebius polynomials. Fullrecursive math acceptancealso requiresfrozenv17Decimal220andDpublicringshadow evidence; no sourcebit-equivalence claim')
(H/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items()if k!='input_pins'},ensure_ascii=False))
