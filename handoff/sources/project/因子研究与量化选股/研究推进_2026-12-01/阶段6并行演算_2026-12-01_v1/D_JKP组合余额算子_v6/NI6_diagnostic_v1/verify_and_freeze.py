"""NI6 diagnostic output verification only; no source fact/quality reread."""
import hashlib,json,subprocess,sys
from collections import Counter,defaultdict
from fractions import Fraction
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
sys.dont_write_bytecode=True
import pyarrow.parquet as pq
P=Path(__file__).resolve().parent;BASE=P.parent;sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def read(n):return json.loads((P/n).read_text())
def write(n,x):(P/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def pin(p):return {'path':str(p.resolve()),'bytes':p.stat().st_size,'sha256':sha(p)}
assert not(P/'READY.json').exists()
r=read('read_receipt.json');ex=read('launch_execution.json');assert ex['exit']==0;auth=Path(r['authorization']['path']);a=json.loads(auth.read_text());plan=Path(a['plan']['path']);d=json.loads(plan.read_text());assert sha(auth)==r['authorization']['sha256']and sha(plan)==a['plan']['sha256']==r['plan_sha256']
assert sha(P/'ni6_selected.parquet')==r['output_sha256']and sha(P/'ni6_quality.parquet')==r['quality_sha256']
fact=pq.read_table(P/'ni6_selected.parquet');quality=pq.read_table(P/'ni6_quality.parquet');rows=fact.to_pylist();qualities=quality.to_pylist();refs=json.loads(Path(a['approved_source_refs']['path']).read_text());context=read('source_context.json');assert refs==context;known={x['parquet_physical_ordinal']:x for x in refs}
assert len(rows)==len(qualities)==len(known)==108 and fact.num_columns==14 and quality.num_columns==13
assert fact['parquet_physical_ordinal'].to_pylist()==quality['parquet_physical_ordinal'].to_pylist()==sorted(known)
pairs=[];enum=Counter();domains=Counter();dimensions=defaultdict(Counter)
for row,q in zip(rows,qualities):
 ordinal=row['parquet_physical_ordinal'];ref=known[ordinal]
 for col in['ticker','dimension','date','reportperiod','fiscalperiod']:assert str(row[col])==str(ref[col])
 assert ref['published_at']is None and ref['available_at']is None
 for field in a['fields']:
  assert str(fact.schema.field(field).type)=='decimal256(76, 18)';code,domain=q[field],q['domain__'+field];exists=row[field]is not None;assert 0<=code<=12 and 0<=domain<=15
  if code==0:assert exists
  if code in(1,2,3):assert not exists
  pairs.append({'ordinal':ordinal,'field':field,'enum':code,'domain_bits':domain,'nonnull':exists});enum[code]+=1;domains[domain]+=1;dimensions[row['dimension']][str(code)]+=1
assert pairs==read('field_pairs.json')and len(pairs)==648
checks=[]
for kind in['fact','quality']:
 c=r['counts'][kind];assert c['bytes_read']<=a['limits'][kind+'_file_read_bytes']and c['physical_rows']==696219 and c['RGs']==97 and c['files']==84 and c['selected_rows']==108
for group in d['groups']:
 for key in['binding','quality_binding']:
  b=group[key];s=Path(b['path']).stat();assert(s.st_size,s.st_mtime_ns)==(b['bytes'],b['mtime_ns'])
# Two provider-documented arithmetic identities, not an IBQ reconstruction.
for label,terms in [('PARENT_EQUALS_CONSOL_MINUS_NCI',['consolinc','netincnci','netinc']),('COMMON_EQUALS_PARENT_MINUS_PREF',['netinc','prefdivis','netinccmn'])]:
 results=[]
 for row,q in zip(rows,qualities):
  if any(q[f]!=0 or q['domain__'+f]!=0 or row[f]is None for f in terms):results.append({'ordinal':row['parquet_physical_ordinal'],'dimension':row['dimension'],'status':'UNDEFINED_QUALITY_OR_MISSING'});continue
  difference=Fraction(row[terms[0]])-Fraction(row[terms[1]])-Fraction(row[terms[2]]);results.append({'ordinal':row['parquet_physical_ordinal'],'dimension':row['dimension'],'status':'EXACT_MATCH'if difference==0 else'DIFFERENT','exact_difference':str(difference)})
 checks.append({'identity':label,'counts':dict(Counter(v['status']for v in results)),'results':results,'does_not_prove_IBQ':True})
write('accounting_identity_diagnostics.json',{'status':'DESCRIPTIVE_ACCOUNTING_DIAGNOSTICS_ONLY','method':'independent Fraction from sixexisting Decimal256 columns; no ratiosorlaggedfactorvalues','identities':checks,'netincdis_zero_count':sum(x['netincdis']==0 for x in rows if x['netincdis']is not None),'netincdis_zero_qualifier':'provider mayimpute0 whereunreported; zero doesnot prove independent observedabsence ofdiscontinueditems','NIQ_formula_runs':0,'IBQ_mapping':'UNPROVEN_NOT_ADOPTED'})
for f in json.loads((BASE/'delivery_manifest.json').read_text())['files']:assert sha(f['path'])==f['sha256']and Path(f['path']).stat().st_size==f['bytes']
ps=subprocess.run(['ps','-p',str(ex['PID']),'-o','pid=,ppid=,stat=,command='],capture_output=True,text=True);assert ps.returncode==1 and not ps.stdout.strip()
write('output_checks.json',{'status':'PASS_LOCAL_DIAGNOSTIC_CACHE_WAIT_CONTROLLER','identity_keys':108,'quality_pairs':648,'pair_matches':648,'Decimal256_preserved':True,'enum_counts':dict(enum),'domain_counts':dict(domains),'by_dimension_enum':dict(dimensions),'actual_counts':r['counts'],'peak_RSS_bytes':r['peak_RSS_bytes'],'actual_exit':ex['exit'],'actual_published_at':'NULL_retained','assumed_clock':'unchangedsource_context previouslyaccepted','output_source_rereads':0,'parent39_bindings_unchanged':True,'NIQ_runs':0})
write('process_readback.json',{'command':['ps','-p',str(ex['PID']),'-o','pid=,ppid=,stat=,command='],'exit':ps.returncode,'stdout':ps.stdout,'status':'NO_TASK_PID_EXISTS','at':datetime.now(ZoneInfo('Australia/Melbourne')).isoformat()})
write('source_binding_manifest.json',{'authorization':pin(auth),'plan':pin(plan),'source_refs':a['approved_source_refs'],'source_fact_bindings':[g['binding']for g in d['groups']],'source_quality_bindings':[g['quality_binding']for g in d['groups']],'policy':'acceptedSHA pointers plusverifiedpre/poststats, nowholefile rehash','reader':pin(P/'project_once.py'),'outputs':[pin(P/n)for n in['ni6_selected.parquet','ni6_quality.parquet','source_context.json','field_pairs.json']],'schema_and_units':'physicaltypedDecimal256 retained; nativeparent/common/consolidated/discontinued roles remain distinct, same approvednativecurrency snapshot only','readiness':'DIAGNOSTIC_ONLY_NOT_SOURCE_ROLE_ADOPTION'})
(P/'README.md').write_text('''# NI6一次诊断投影

授权的6个候选会计字段已抽取到既有108条记录，状态为本地输出核对通过，等待中控验收。入口是ni6_selected.parquet及ni6_quality.parquet，分别14列和13列；source_context.json保留原ID、币种快照、原始定位及实际未知/假设时钟。

执行PID8937、实际exit0。fact读取48693512bytes、quality读取15424002bytes，各84文件97RG、696219物理行、108选中行，峰值RSS125763584bytes，Arrow线程2。均在签收预算内，每种源只投影一遍，未读ZIP、未换证券、未全扫177文件。实际命令见launch_execution.json；实时ps确认该PID已不存在。

netinc、netinccmn、netincdis、netincnci、consolinc、prefdivis均保留Decimal256(76,18)。648字段质量槽位保留原enum和domain，没有NULL转0或未知转VALID。独立输出核验对照原108ordinal、身份/报告字段及旧source_context，源字段与时钟均未错接。

accounting_identity_diagnostics.json仅报告provider定义下的两个会计恒等式，使用Fraction检查精确差异，不计算因子比率、lag或收益。netincdis源0可能含provider未报时置0，保留该限制。这些列及恒等式不能证明IBQ等价；尚未运行NIQ/IBQ、niq_at或niq_at_chg1公式。

source_binding_manifest.json保留授权、原plan和84fact/quality源绑定。源SHA沿用已签收指针，本次前后核bytes/mtime；未重哈希大源。读取门禁禁止已有execution时盲目重放，所有计数与checkpoints保留。验证阶段只读新小缓存，未重读源。父目录39冻结文件回读未变。

此缓存是诊断材料，不自动成为任何source角色或经济口径的已采用映射。后续若采用native parentNI或其他项目版本，需中控另行确定角色、ARQ期间、时钟与缺失规则。READY.json绑定本次交付。
''')
files=[pin(f)for f in sorted(P.iterdir())if f.is_file()and f.name not in['manifest.json','READY.json']];write('manifest.json',{'status':'FROZEN_DIAGNOSTIC_ONLY_WAIT_CONTROLLER','files':files,'file_count':len(files),'source_passes_each_kind':1});write('READY.json',{'status':'READY_NI6_DIAGNOSTIC_ONLY_108_ROWS_WAIT_CONTROLLER','manifest':pin(P/'manifest.json'),'checks':pin(P/'output_checks.json'),'NIQ_IBQ_adopted':False,'next':'WAIT_CONTROLLER_DIAGNOSTIC_ACCEPTANCE_AND_SEPARATE_MAPPING_DECISION'});print(json.dumps({'status':'READY','files':len(files),'enum':dict(enum),'domain':dict(domains),'identities':{x['identity']:x['counts']for x in checks},'manifest_sha256':sha(P/'manifest.json'),'READY_sha256':sha(P/'READY.json')}))
