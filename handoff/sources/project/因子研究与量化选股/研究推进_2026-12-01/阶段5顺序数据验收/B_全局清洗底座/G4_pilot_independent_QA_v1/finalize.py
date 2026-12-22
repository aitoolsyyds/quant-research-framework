"""Metadata/output-only finalization; never opens original source body."""
from pathlib import Path
import json,csv,hashlib,platform,subprocess
from datetime import datetime,timezone
H=Path(__file__).resolve().parent;S=H.parents[1];A=S/'全局公共清洗多表扩展_v3'
def load(p):return json.loads(Path(p).read_text())
def save(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def bind(p):
 p=Path(p).resolve();return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
dictionary=next(iter(load(A/'production/tables/daily/spec.json')['fields']))['unit_evidence']['dictionary']
with open(dictionary,newline='') as f:rows=list(csv.DictReader(f))
checks=[];units=[];source_stats={}
for t in ['daily','funds']:
 sp=load(A/'production/tables'/t/'spec.json');src=Path(sp['source_path']);st=src.stat()
 assert (st.st_size,st.st_mtime_ns)==(sp['source_bytes'],sp['source_mtime_ns'])
 source_stats[t]=dict(path=str(src),bytes=st.st_size,mtime_ns=st.st_mtime_ns,match_frozen_spec=True,full_hash_recomputed=False)
 counts=load(H/(t+'_field_counts.json'));qc=load(A/'production/tables'/t/'qc/generation_1/report.json')
 assert qc['committed_rows']==qc['unique_source_ordinals']==122880 and qc['duplicate_member_rows']==qc['conflicting_member_rows']==qc['typed_key_collision_member_rows']==qc['missing_key_rows']==0
 for f in sp['fields']:
  ev=f['unit_evidence'];matches=[r for r in rows if r.get('table')==t and r.get('indicator')==f['name']]
  assert len(matches)==1,(t,f['name']);d=matches[0]
  assert all(d[k]==ev[k] for k in ('title','description','unittype'))
  assert f['source_unit']==d['unittype']
  if t=='daily':
   assert f['scale_power10']==(6 if f['name'] in ['ev','marketcap'] else 0)
  else:
   assert f['scale_power10']==0
   if f['name'] in ['open','high','low','close']:
    assert 'stock splits' in d['description'] and 'Not adjusted for cash dividends or spinoffs' in d['description']
   if f['name']=='closeunadj':assert 'unadjusted' in d['title'].lower() or 'unadjusted' in d['description'].lower()
   if f['name']=='closeadj':assert 'cash dividends' in d['description'] and 'spinoffs' in d['description']
   if f['name']=='volume':assert f['normalized_unit']=='numeric'
  units.append({k:f[k] for k in ['name','source_unit','normalized_unit','currency_basis','adjustment_basis','scale_power10','purpose_rules']}|dict(table=t,official_cached_unit=d['unittype'],dictionary_row_bound=True))
 checks.append(dict(table=t,unit_fields=10,source_stat_unchanged=True,global_key_QC_agrees=True,unknown_actual_publication_not_inferred=True,scope='RG0 only'))
save('semantic_and_postflight.json',dict(status='PASS_METADATA_AND_OUTPUT_ONLY_CHECKS',dictionary=bind(dictionary),tables=checks,source_stats=source_stats,field_semantics=units,source_body_reads=0,source_footer_rechecks=0))
# Check process ownership using the real recorded PID, and record precise ps evidence.
pid=load(H/'run_started.json')['pid']
ps=subprocess.run(['ps','-p',str(pid),'-o','pid=,ppid=,etime=,command='],capture_output=True,text=True)
save('process_verification.json',dict(pid=pid,method='ps -p <exact recorded owned PID> -o pid=,ppid=,etime=,command=',returncode=ps.returncode,stdout=ps.stdout,stderr=ps.stderr,owned_QA_active=False if ps.returncode==1 else 'inspect_command',exec_session=61519,exec_session_final_exit_code=0,checked_at_utc=datetime.now(timezone.utc).isoformat()))
assert ps.returncode==1,'PID still exists; inspect exact ownership'
issues=[
dict(id='G4-QA-SCOPE',status='UNVERIFIED_OUTSIDE_RG0',affected='daily remaining39944483 / funds remaining15824979 rows',limitation='No source RG outside0 read; no full-table quality or uniqueness certification'),
dict(id='G4-QA-CLOCK',status='UNKNOWN_PRESERVED_NULL',affected='all245760pilotrows',limitation='Actual publication/availability and assumed clock NULL in bound schema; dates and lastupdated not real publication. Unified reader not invoked/accepted here'),
dict(id='G4-QA-IDENTITY',status='BOUNDED_SNAPSHOT_ONLY',affected='daily/funds nativeIDs',limitation='G1tickers context exact snapshot matching only, no historical qualification; ordinary_pool_membership NULL. Funds not ordinary-stock eligibility'),
dict(id='G4-QA-ECONOMICS',status='USE_RESTRICTED',affected='daily EV/marketcap and funds OHLCV',limitation='USD source dictionaries verified, not precise company/class ME or strict-vintage certification; volume numeric source unit unchanged; no new returns/adjustment'),
dict(id='G4-QA-NATIVE-DOC',status='NONBLOCKING_STALE_SPEC_DESCRIPTION',affected='both spec.native_rule.runtime_support',limitation='Inherited text says branch not implemented. Actual independently checked outputs/code now implement table-context mapping. No data changed; A/controller may update documentation in a later authorized version'),
dict(id='G4-QA-DOMAIN-COVERAGE',status='OBSERVED_REAL_SCOPE_ONLY',affected='20 fields',limitation='All explicit domain_checks empty in these two bound specs; real RG0 domain masks all0. No claim all economic validation rules implemented; source has empties but no real parse-error sidecar rows')
]
save('issues.json',issues)
(H/'README.md').write_text("""# daily / funds RG0 独立QA

当前有效入口：本README、result.json、semantic_and_postflight.json、issues.json。执行者自查结论为 **PASS_TWO_RG0_INDEPENDENT_QA**；等待中控独立验收，不等于第5步或全表完成。

- daily、funds各122,880行，10源字段；共245,760行、2,457,600规范值格。相同数量的解析码和domain mask逐格核对，差异0。
- 只读原始RG0各一次（2流、每流60批×2048）；原始其他RG读取0、生产写入0。source_read_ledger.json与run.log记录实际读取。额外安全IPC缓存来自该唯一源流，不是生产表或通用reader。
- 复用D签收oracle.py，未import A转换器生成预期。除源字段外独立核物理序号、RG/offset、源键和payload哈希、G1tickers原生ID表上下文、row_issue_mask、errors sidecar与QC数量；全部保留行。
- 20字段的来源单位/描述与本地官方缓存字典逐项相符。仅daily.ev/marketcap从USD millions移6位为USD；比率不动。funds三种价格基准分别保留，不二次复权，volume维持numeric、不猜普通股数量单位。
- 原始归档只核stat/footer与继承冻结hash，不重hash大包。白名单facts/quality/errors/keys/qc、receipt、spec/state/catalog和G1 lookup在前后重绑一致。生产reader代码单独绑定，未用于数值预期，代码变化不被当数据漂移。
- actual/assumed时点保持NULL；该QA不调用/验收统一reader的时点闸门。nativeID是当前快照的表上下文匹配，不是历史资格；funds不因此进入普通股池。
- 两表均PARTIAL。尚未QA的daily39,944,483行、funds15,824,979行；经济语义与时间用途限制见issues.json。合法重复未删除；两个RG0实际没有重复键/冲突。

执行（项目根目录）：

    PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python <本目录绝对路径>/qa.py
    PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python <本目录绝对路径>/finalize.py

qa.py具有已有run_started就拒绝的保护，请勿为复查重读源。复查使用冻结结果、白名单输出及本地IPC。真实命令、Python/Arrow版本见run_started.json、environment.json；退出0见exit.json和process_verification.json。已用准确PID核实无本任务活跃后台进程。

变更记录：2026-12-01（Australia/Melbourne），按中控此次两表RG0 QA新授权新增本独占目录；旧B及A生产目录只读。未修改其他范围、未新增模型任务/因子/效果。spec中旧runtime_support说明落后于新分支属于非阻断文档限制，已列账，不静默更改。中控正式验收及后续采用仍待确认。

文件绑定：manifest.json。原始数值缓存仅本地保管，不外发。
""")
save('manifest.json',dict(status='DELIVERED_PENDING_CONTROLLER_ACCEPTANCE',created_at_utc=datetime.now(timezone.utc).isoformat(),input_binding_files=['bindings_before.json','bindings_after.json','code_bindings_before.json','code_bindings_after.json'],result='result.json',files=[bind(p) for p in sorted(H.iterdir()) if p.is_file() and p.name!='manifest.json'],stage=5,original_source_RG_streams=2,controller_signoff=None))
print(json.dumps(dict(status='PASS_FINAL_METADATA',fields=len(units),owned_pid=pid,active=False,files=len(load(H/'manifest.json')['files']))))
