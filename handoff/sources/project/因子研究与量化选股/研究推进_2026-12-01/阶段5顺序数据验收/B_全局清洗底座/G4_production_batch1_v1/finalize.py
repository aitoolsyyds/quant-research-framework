"""Evidence finalization: frozen outputs only, no production changes or source bodies."""
from pathlib import Path
import json,sys,hashlib,subprocess
from datetime import datetime,timezone
from collections import Counter
H=Path(__file__).resolve().parent;S=H.parents[1];V=S/'全局公共清洗多表扩展_v3';sys.path.insert(0,str(V))
from common import atomic_json,read_json,digest
from unified_reader import PublicReader
def save(n,x):atomic_json(H/n,x)
def bind(p):
 p=Path(p);return dict(path=str(p.resolve()),bytes=p.stat().st_size,sha256=digest(p))
def main():
 result=read_json(H/'verification_result.json');assert result['status']=='PASS_TWO_AUTHORIZED_BATCHES_PENDING_CONTROLLER'
 prior=read_json(H/'previous_generation.json')
 assert all(digest(b['path'])==b['sha256'] for b in prior['immutable_code_and_root'])
 for b in prior['backups']:
  if Path(b['original']).name=='delivery_manifest.json':assert digest(b['original'])==b['backup']['sha256']
 reader=PublicReader(V/'production');unresolved=[]
 for batch in reader.iter_facts('daily',['ticker','date','native_security_id','native_key_state','parquet_physical_ordinal'],purpose='committed_partial_data_qa',filters=[('native_key_state','=','UNRESOLVED_TABLE_CONTEXT')],max_total_rows=100,max_total_bytes=1024**2):
  unresolved.extend(batch.to_pylist())
 assert len(unresolved)==68 and all(x['native_security_id'] is None for x in unresolved)
 save('daily_unresolved_snapshot_rows.json',dict(status='RETAINED_NULL_LOCAL_IDENTITY_SCOPE',rows=unresolved,raw_source_body_reads=0,note='All original values retained; snapshot tablecontext mapping only, no guessed aliases or historical qualification'))
 streams={};witnesses=0
 for t in ['daily','funds']:
  g=read_json(H/(t+'_generation.json'));streams[t]=g['source_session']['source_RG_streams'];assert len(streams[t])==16 and set(streams[t].values())=={1}
  witnesses+=g['metrics']['oracle_value_parse_domain_positions']
 assert witnesses==57600
 save('source_stream_summary.json',dict(tables=streams,total_streams=32,RGs_each=list(range(1,17)),RG0_this_generation=0,other_source_body_reads=0,oracle_value_parse_domain_sample_positions=witnesses,full_prefix_value_cells_readback=41779200,output_sample_cells_recomputed=960,no_full_prefix_independent_oracle_claim=True))
 issues=[
 dict(id='B-G4-BATCH1-SCOPE',status='PARTIAL_SOURCE',object='daily/funds',remaining_rows={'daily':37978403,'funds':13858899},impact='OnlyRG0..16 committed. Complete-facts consumer rejects partial tables; no fulltable global QA/Stage5signoff'),
 dict(id='B-G4-BATCH1-CLOCK',status='UNKNOWN_PRESERVED_NULL',object='all4177920prefixrows',impact='Actual publication/available and assumed_available NULL. date/lastupdated are not release times. No inferred historical signal eligibility'),
 dict(id='B-G4-BATCH1-NATIVE',status='LOCAL_UNMATCHED_NULL_RETAINED',object='daily68 rows',evidence='daily_unresolved_snapshot_rows.json',impact='Exact table-context native join unavailable on these source rows; raw typed facts retained. Other rows are snapshot matches, not historical qualification'),
 dict(id='B-G4-BATCH1-UNITS',status='BOUNDED_SOURCE_CONTRACT',object='daily values/funds prices and volume',impact='Onlyev/marketcap millionUSD->USD; vendor snapshot not preciseclass/companyME/vintage. Funds remain separate from ordinary-stock pool, three priceadjustmentbases unchanged, volume source numeric not guessedshareunit'),
 dict(id='B-G4-BATCH1-DOMAIN',status='NO_NEW_DOMAIN_POLICY',object='20 fields',impact='Frozen domain_checks empty, existing parse/domain QC verified; no claim all OHLC economic relationships or research purposes certified'),
 dict(id='B-G4-BATCH1-NATIVE-DOC',status='INHERITED_NONBLOCKING_DOC_LIMIT',object='spec.native_rule.runtime_support',impact='Old description predates v3mapping branch. Spec fixed by authorization; no rewrite. Outputs independently checked under tablecontext rules'),
 ]
 save('issues.json',issues)
 # Relevant mutation journal keeps old and new generation bindings both visible.
 changes=[]
 for t in ['daily','funds']:
  root=V/'production/tables'/t
  for n in ['spec.json','state.json','catalog.json']:
   old=next(b['backup'] for b in prior['backups'] if b['table']==t and Path(b['original']).name==n)
   now=bind(root/n);changes.append(dict(table=t,object=str(root/n),before=old,after=now,changed=old['sha256']!=now['sha256']))
 save('generation_lineage.json',dict(at_utc=datetime.now(timezone.utc).isoformat(),authorization='controller G4 two table batch1 JSON',reason='finite production appendRG1..16 using accepted fixed engine',changes=changes,old_manifest='original v3manifest remains historical RG0 scope, untouched',current_manifest=str(H/'manifest.json'),next_scope_authorized=False))
 checks={}
 for name in ['run_started.json']:
  pid=read_json(H/name)['pid'];p=subprocess.run(['ps','-p',str(pid),'-o','pid=,ppid=,etime=,command='],capture_output=True,text=True);assert p.returncode==1
  checks[str(pid)]=dict(ps_returncode=p.returncode,stdout=p.stdout,active=False)
 save('completion.json',dict(status='DELIVERED_PENDING_CONTROLLER_ACCEPTANCE',build_exit_code=read_json(H/'exit.json')['code'],verification_exit_code=0,verification_exec_session=13277,build_exec_session=43779,exact_owned_process_checks=checks,no_owned_active_background_process=True,source_streams=32,stage5_signoff=None,at_utc=datetime.now(timezone.utc).isoformat()))
 (H/'README.md').write_text("""# G4 daily / funds 后续首批生产清洗

当前人工入口：本README、verification_result.json、generation_lineage.json、issues.json、manifest.json。
执行者结论：**PASS_TWO_AUTHORIZED_BATCHES_PENDING_CONTROLLER**。已停止并等待中控独立验收。不是两表全量或阶段5完成。

| 表 | 本批新增源范围/行 | 现有前缀 | parts | 仍未清洗源行 |
| --- | --- | --- | --- | --- |
| daily | RG1–16 / 1,966,080 | RG0–16 / 2,088,960 | 12 | 37,978,403 |
| funds | RG1–16 / 1,966,080 | RG0–16 / 2,088,960 | 12 | 13,858,899 |

两表顺序运行。真实source流32，RG0重读0。已在生产状态改动前备份旧spec/state/catalog、v3原manifest与旧QC，核旧part全部绑定。原spec、旧RG0part、v3/core代码及rootcatalog均保持原字节。新状态/parts/局部QC和run_scope由既有append_scope写入两个授权子目录，没有写其他表。

## 实际核验

- 导入原生fixed_contract_hash，对完整授权JSON绑定成功；run_scope原样交append_scope。直接复用table_store、configs.lookups、ByteSource、原keyQC和公共reader，没有第二套转换器。
- 本批3,932,160新行，57,600个首/中/末人工位置使用签收oracle独立比较规范值、parse与domain；原缓存首末回查38,400格。另保存96个实源位置，并在落盘读回时独立核960格。
- 公共reader读回全部4,177,920行、20,889,600字段位置/每表（总41,779,200）；这属于全前缀输出读回和QC核对，不冒充全前缀独立oracle逐格重算。
- 全部来源ordinal为0..2,088,959，RG/offset与part ranges连续、无丢行；旧/新代关系见generation_lineage。fieldQC、quality码、零/负数计数和空值计数相符；errors sidecar均0行。全前缀键QC无重复、冲突、碰撞或缺键。
- daily快照原生ID匹配2,088,892行，68行未匹配保留NULL，精确对象见daily_unresolved_snapshot_rows.json；funds匹配2,088,960行。没有猜ticker或重建历史资格。
- 仅daily.ev、marketcap从USD millions转USD，比率不变；funds价格各自基准原样，volume不猜普通股份数；实际/假设可用时刻全NULL。
- 两表状态PARTIAL：默认complete_facts读取均已实际拒绝；显式committed_partial_data_qa读取已提交前缀有效。正式接口复用全局公共清洗多表扩展_v3/unified_reader.py PublicReader，不新增平行reader。

## 命令与资源

从项目根执行，实际绝对命令另见run_started.json：

    PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python <本目录>/run_batch.py
    PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python <本目录>/verify_outputs.py
    PYTHONDONTWRITEBYTECODE=1 .venv-qlib/bin/python <本目录>/finalize.py

build和verify退出0。build约36.45秒，观测进程峰值RSS约1.192GB；这不是强制RSS限额或性能基准。缓存实际峰值daily181,413,580字节/funds198,956,157字节，低于256MiB；QC按512MiB内存/2GiB spill配置。其余实际输入/part边界见preflight和各表source_session/generation。Python、Arrow、DuckDB、代码绑定见environment.json；原始大包hash复用冻结来源，没有重哈希/重新下载。

## 状态和后续边界

新增记录时间2026-12-01，Australia/Melbourne；批准依据是中控本次两表授权JSON，已绑定preflight。当前有效为本批状态；上一代RG0元数据和原manifest保留在previous_generation中，属于历史证据。中控正式验收待确认。未核验剩余RG、真实历史发布时点、精准class/companyME、普通股资格或基金收益/成交；domain合同未新增经济规则，详见issues.json。

已用记录的准确PID查询ps，确认无本任务活跃后台进程。runner存在previous_generation即拒绝重跑；不自行扩展至RG17以后、不跑因子/效果、无外部模型。原始付费样例只留本机。
""")
 # New manifest binds own evidence plus exact current committed whitelist. No broad cache/spill traversal.
 own=[bind(p) for p in sorted(H.rglob('*')) if p.is_file() and p.name!='manifest.json' and '__pycache__' not in p.parts]
 refs=[];seen=set()
 for t,v in result['tables'].items():
  for b in v['bindings']:
   if b['path'] not in seen:refs.append(b);seen.add(b['path'])
 for b in refs:assert digest(b['path'])==b['sha256']
 save('manifest.json',dict(status='DELIVERED_PENDING_CONTROLLER',version='G4-production-batch1-v1',at_utc=datetime.now(timezone.utc).isoformat(),files=own,committed_white_list=refs,file_count=len(own),committed_file_count=len(refs),prior_generation=str(H/'previous_generation.json'),core_code_unchanged=True,source_RG_streams=32,source_body_reads_in_verifier=0,controller_signoff=None,stage5_signoff=None,self_excluded=True))
 print(json.dumps(dict(status='PASS_FINALIZED',files=len(own),committed_files=len(refs),unresolved_daily=len(unresolved))))
if __name__=='__main__':main()
