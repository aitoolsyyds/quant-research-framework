"""Tail-length-only budget check. No facts/quality chunks read if metadata cannot fit."""
from pathlib import Path
import json,struct,hashlib,shutil
import pyarrow.parquet as pq
Q=Path(__file__).resolve().parent;P=Q.parent;G=P.parent/'阶段5顺序数据验收/全局公共清洗有界扩展_v2/production'
meta=json.loads((Q/'metadata_read_ledger.json').read_text());plan=json.loads((Q/'key_read_plan.json').read_text());s=json.loads((G/'state.json').read_text());meta['used']+=(G/'state.json').stat().st_size # actual control read above
# Local self-produced keys are reused, not another source pass. Account owned-derived bytes separately.
local=Q/'selected_key_locators.parquet';selection=pq.read_table(local).to_pylist();local_bytes=local.stat().st_size;selected={}
for r in selection:selected.setdefault(r['part_id'],{}).setdefault(r['row_group'],[]).append(r['parquet_physical_ordinal'])
fields=json.loads((P/'A_真实供给接口复用准备_v44/data_family_inventory.json').read_text())['FISCAL162']['required_fields'];meta['used']+=(P/'A_真实供给接口复用准备_v44/data_family_inventory.json').stat().st_size
controls=['ticker','dimension','calendardate','date','reportperiod','fiscalperiod','lastupdated'];context=['parquet_physical_ordinal','source_row_group','source_row_offset','native_security_id','native_key_state','row_issue_mask','revision_state','history_use_restriction','public_date'];factcols=list(dict.fromkeys(controls+fields+context));qcols=['parquet_physical_ordinal']+[f for k in controls+fields for f in [k,'domain__'+k]];readset=[];sumfoot=0
for part in s['committed_parts']:
 if part['part_id']not in selected:continue
 for kind,cols in [('facts',factcols),('quality',qcols)]:
  ref=part[kind];path=(G/ref['path']).resolve();st=path.stat();assert(st.st_size,st.st_mtime_ns)==(ref['bytes'],ref['mtime_ns'])
  if meta['used']+8>meta['cap']:raise RuntimeError('metadata8MiB-before-tail')
  with path.open('rb')as f:f.seek(-8,2);tail=f.read(8)
  meta['used']+=8;n=struct.unpack('<I',tail[:4])[0];assert tail[4:]==b'PAR1';sumfoot+=n
  readset.append(dict(part_id=part['part_id'],kind=kind,path=str(path),committed_reference=ref,columns=cols,row_groups=sorted(selected[part['part_id']]),selected_ordinals_by_RG={str(rg):xs for rg,xs in selected[part['part_id']].items()},footer_bytes_required=n,footer_length_read_bytes=8,projected_compressed_bytes='NOT_AVAILABLE_WITHOUT_ADDITIONAL_FOOTER_BUDGET'))
result=dict(status='PARTIAL_KEY_LOCATOR_READY_METADATA_BUDGET_INSUFFICIENT_BEFORE_FACTS',targets=plan['targets'],candidate_rows=len(selection),parts=len(selected),fact_quality_files=len(readset),readset=readset,field_count=len(fields),metadata_cap=meta['cap'],metadata_charged_with_2MiB_conservative_reserve=meta['used'],additional_footer_bodies_required=sumfoot,complete_footer_charged_lower_bound=meta['used']+sumfoot,key_source_actual_bytes=json.loads((Q/'key_result.json').read_text())['actual_bytes'],owned_locator_input_bytes=local_bytes,payload_cap=256*1024**2,actual_facts_quality_body_bytes=0,actual_facts_quality_footer_bodies_this_stage=0,source_raw_body_bytes=0,factor_runs=0,readset_compressed_payload_status='NOT_CLOSED_DO_NOT_OPEN_FACTS_OR_QUALITY_CHUNKS',resume='Reuse selected_key_locators.parquet and key_result; never rescan177keyparts. A later revised metadata-only budget or an already accepted exact footer index can close projected bytes. Even then retain cumulative256MiB payload cap until exact budget proves fit.',free_disk=shutil.disk_usage(Q).free)
assert result['complete_footer_charged_lower_bound']>meta['cap'],'unexpected metadata fits; use original authority after exactplan'
(Q/'fact_quality_projection_budget.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');(Q/'metadata_budget_final.json').write_text(json.dumps(dict(metadata_cap=meta['cap'],charged=meta['used'],additional_unread_footer_bytes=sumfoot,prior_control_reserve=meta['reserve'],tail_reads=len(readset),no_footer_body_reads_beyond_prior_sample=True),ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items()if k!='readset'},ensure_ascii=False),flush=True)
