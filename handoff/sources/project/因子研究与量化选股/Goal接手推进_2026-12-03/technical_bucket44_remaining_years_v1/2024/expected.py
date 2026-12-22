"""New scope binding over unchanged original independent oracle/frame/STC math."""
from pathlib import Path
from datetime import datetime
from collections import Counter,defaultdict
import sys,json,hashlib,ast,importlib.util,os
HERE=Path(__file__).resolve().parent;BASE=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股');PIPE=BASE/'本地自动流水线_2026-12-03';ORIG=PIPE/'validation/price265_2010_44'
def verify():
 release=json.loads((HERE/'EXPECTED_RELEASE.json').read_text())
 for ref in release['pins']:
  raw=Path(ref['path']).read_bytes();assert len(raw)==ref['bytes'] and hashlib.sha256(raw).hexdigest()==ref['sha256'],'EXPECTED_RELEASE_DRIFT'
def main():
 verify();assert not (HERE/'EXPECTED_READY.json').exists() and not (HERE/'QUOTE_READ_STARTED.json').exists()
 sys.path.insert(0,str(ORIG));import oracle;import plan as p
 p.HERE=HERE;p.YEAR='2024';p.BUCKET=44;p.END='2024-12-31';p.OPENED=set();p.LEDGER=[]
 scope=json.loads((HERE/'SCOPE_READY.json').read_text());pre=json.loads((HERE/'PRESPECIFIED_READY.json').read_text());targets=json.loads((HERE/'TARGETS.json').read_text());ad=json.loads((BASE/'中控/新中控接手_2026-12-01/PRICE265首次真实验收方法与输入采用_v1.json').read_text())
 p.BODY_CAP=scope['prepared_bytes']+scope['qual_npz']['bytes']
 p.need(pre['target_sha256']==targets['target_sha256'] and pre['sample_cases']==4*len(pre['samples']) and scope['prespecified']==p.read(HERE/'PRESPECIFIED_READY.json')[1],'PRESPECIFIED_REAL_SCOPE')
 clocks=p.calendar(scope);dates=list(clocks);positions={d:i for i,d in enumerate(dates)};index=p.document(scope['native_index']);core=oracle.load_public(oracle.B129,oracle.B129_SHA,'_2024_independent_literals');frame=oracle.load_public(oracle.C89,oracle.C89_SHA,'_2024_independent_frame_digest')
 oracle.pa.set_cpu_count(2);oracle.pa.set_io_thread_count(2)
 coordinates=pre['samples'];appointments={a['observation_session']:a for a in targets['appointments']};plan=dict(coordinates=coordinates,indexed_first_physical_by_target={str(x['native']):x['indexed_first_day'] for x in coordinates},appointments=appointments)
 p.store(HERE/'QUOTE_READ_STARTED.json',dict(pid=os.getpid(),prespecified=scope['prespecified'],quote_parts=scope['parts'],original_archive_reads=0,producer_output_reads=0,effects=False))
 frames,audited=oracle.read_selected(scope,plan,index,clocks,frame);rows=[];stc=[];leaves=[]
 for coord in coordinates:
  n,day,seed=coord['native'],coord['day'],coord['indexed_first_day'];cutoff=datetime.fromisoformat(appointments[day]['score_at'])
  for sid in coord['source_ids']:
   z=oracle.derive(sid,n,day,seed,dates,positions,frames[n],clocks,cutoff,core);seq=z.pop('dependencies');key=[day,f'SHARADAR:{n}',sid,'outReal'];leaf_hash=p.digest(seq)
   leaves.append(dict(key=key,sha256=leaf_hash,ordered_close_role_dependencies=seq))
   record=dict(key=key,reason_labels=coord['reasons'],signal_available_at=cutoff.isoformat(),qualification_asof_at=clocks[day].isoformat(),actual_available_at=None,actual_published_at=None,ordered_dependency_sha256=leaf_hash,dependency_count=len(seq),seed_boundary_is_ipo=False,**z)
   if sid==p.STC:stc.append(record|dict(profile=ad['method_profiles']['stc_explicit']))
   else:rows.append(record|dict(profile=ad['method_profiles']['finite_sources' if sid=='TALIB::SMA' else 'ordinary_recursive']))
 # Original pure STC supplement reconciles the same derived gates, then computes exact certificates.
 stc_path=ORIG/'stc_supplement/stc_reference.py';spec=importlib.util.spec_from_file_location('_2024_stc_reference',stc_path);sm=importlib.util.module_from_spec(spec);spec.loader.exec_module(sm)
 helper=ORIG/'stc_supplement/prepare_stc.py';raw=helper.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='order_and_compute');ns=dict(oracle=oracle,plan=p,datetime=datetime,defaultdict=defaultdict,series=sm.series);exec(compile(ast.get_source_segment(raw,node),str(helper)+':unchanged_pure_order_and_compute','exec'),ns)
 stc_rows=ns['order_and_compute'](plan,{tuple(x['key']):x for x in stc},dates,clocks,frames,core)
 p.need(len(rows)==3*len(coordinates) and len(stc_rows)==len(coordinates) and len(leaves)==4*len(coordinates) and len({tuple(x['key']) for x in rows+stc_rows})==4*len(coordinates),'EXACT52_PRESPECIFIED_KEYS')
 dependency_pin=p.store(HERE/'ordered_sample_dependencies.json',leaves)
 read_pin=p.store(HERE/'read_ledger.json',dict(events=p.LEDGER,frame_verification=audited,quote_container_opens=sum(x['role']=='prepared_quote_part' for x in p.LEDGER),quote_bytes=sum(x['bytes'] for x in p.LEDGER if x['role']=='prepared_quote_part'),raw_archive_opens=0,producer_output_opens=0,qualification_recomputed=False,peak_rss_bytes=p.peak_rss(),threads=2,effects=False))
 ready=dict(status='FROZEN_INDEPENDENT_PRICE_EXPECTED_2024_BUCKET44',origin='REAL',year='2024',bucket=44,before_production=True,prespecified=scope['prespecified'],target_sha256=targets['target_sha256'],component_keys=scope['component_keys'],seed_profile=ad['method_profiles']['ordinary_recursive'],stc_profile=ad['method_profiles']['stc_explicit'],expected_rows=rows,stc_expected_rows=stc_rows,ordered_dependencies=dependency_pin,read_ledger=read_pin,tolerance=oracle.TOLERANCE,counts=dict(Counter(x['state'] for x in rows)),stc_counts=dict(Counter(x['state'] for x in stc_rows)),all_keys_independent_arithmetic=False,efficacy_authorized=False,effects=False)
 ref=p.store(HERE/'EXPECTED_READY.json',ready);print(json.dumps(dict(ready=ref,counts=ready['counts'],stc_counts=ready['stc_counts'],sample_cases=4*len(coordinates),frames=len(audited),peak_rss=p.peak_rss()),ensure_ascii=False))
if __name__=='__main__':main()
