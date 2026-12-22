"""Local-checkpoint-only correction to the B33 independent CS sigma constant."""
from pathlib import Path
import importlib.util,inspect,json,hashlib,os,time,resource,math
from decimal import Decimal as D,localcontext
import pyarrow as pa,pyarrow.parquet as pq
H=Path(__file__).resolve().parent;start=time.monotonic();s=importlib.util.spec_from_file_location('b33_executed',H/'qa.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
old=inspect.getsource(m.cs);correct=old.replace('D(8)/(D(3)*D(str(math.pi)))','D(8)/D(str(math.pi))');assert correct!=old
# Public precheck before checkpoint read: exact source uses k2=sqrt(8/pi).
with localcontext()as ctx:
 ctx.prec=60;k=(D(8)/D(str(math.pi))).sqrt();assert abs(k*k*D(str(math.pi))-8)<D('1e-57')
ns={'D':D,'localcontext':localcontext,'math':math};exec(compile(correct,'<independent_cs_fixed_pi_constant>','exec'),ns)
(H/'cs_constant_fix.diff').write_text(__import__('difflib').unified_diff(old.splitlines(True),correct.splitlines(True),fromfile='executed_oracle',tofile='corrected_oracle').__iter__().__next__() if False else ''.join(__import__('difflib').unified_diff(old.splitlines(True),correct.splitlines(True),fromfile='executed_oracle',tofile='corrected_oracle')))
p=H/'base_checkpoint.parquet'
with p.open('rb')as f:b=f.read(286373)
assert len(b)==286372 and hashlib.sha256(b).hexdigest()=='18c4bc6a6146eb0a799db399a0fd1ad3da07192fc7babb2598db970f808f2dae'
rows=pq.read_table(pa.BufferReader(b),use_threads=True).to_pylist();oldanswers=json.loads((H/'representative_numeric_checkpoint.json').read_text());answers=[]
for pid in [107345,108317,108939]:
 arr=[a for a in rows if a['native_security_id']==pid and a['source_observation_present']];out=ns['cs'](arr);current=[a['sigma']for a in out if a['date'].startswith('2020-12')and a['sigma']is not None];assert len(current)>10;expected=float(sum(current)/len(current));prior=next(x for x in oldanswers if x['key'][0]=='JKP-EXT251:rvolhl_21d'and x['key'][1]=='SHARADAR:'+str(pid));actual=prior['actual'];err=abs(actual-expected);assert err<=1e-12+1e-10*abs(expected);answers.append({'key':prior['key'],'expected':expected,'actual':actual,'absolute_error':err,'pass':True,'source_of_actual':'prior run pinned C45 output -> representative_numeric_checkpoint.json (unchanged)','fix':'k=sqrt(8/pi), not sqrt(8/(3*pi))','month_sigma_count':len(current)})
result={'status':'PASS_SIGMA_ORACLE_CORRECTION_ONLY','PID':os.getpid(),'actual_exit':0,'seconds':time.monotonic()-start,'peak_RSS_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'answers':answers,'original_source_reads':0,'local_B33_checkpoint_reads':1,'local_B33_checkpoint_bytes':286372,'single_buffer_SHA_decode':True,'original_failed_qa_source_unchanged':True,'original_failed_result_unchanged':True,'public_constant_precheck_before_local_checkpoint':True}
(H/'sigma_correction_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2));print(json.dumps(result,ensure_ascii=False))
