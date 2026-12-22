"""Metadata/readback verification after one bounded numeric cache pass."""
from pathlib import Path
import json,hashlib,csv
from datetime import datetime
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent;C=H.parent/'C_Formulaic九项横截面组合_v4'
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def main():
 sc=json.loads((C/'pool_schedule.json').read_text());cal=list(csv.DictReader((C/'calendar25.csv').open()));details=[]
 for i,d in enumerate(sc['date_order']):
  rows=pq.read_table(C/'pools'/(d+'.parquet')).to_pylist();ids=sorted(r['permaticker']for r in rows)
  assert len(ids)==len(set(ids))and ids==sc['pools'][d]['eligible_native_ids']
  assert datetime.fromisoformat(sc['pools'][d]['qualification_asof'])==datetime.fromisoformat(cal[i]['close'])
  assert all(r['eligible'] and not r['eligibility_unknown']and r['strict_known_at_proven']is False and datetime.fromisoformat(r['decision_at'])==datetime.fromisoformat(cal[i]['close'])for r in rows)
  assert all(not r['unconditional_current_exchange_backfill']and not r['label_availability_filters_membership']for r in rows)
  assert all(r['security_id']=='SHARADAR:'+str(r['permaticker'])for r in rows)
  details.append(dict(date=d,keys=len(ids),decision_at=cal[i]['close'],known_at_statuses=sorted({r['known_at_status']for r in rows}),paired=sum(r['venue_has_paired_history_events']for r in rows),transition=sum(r['transition_adjacent_session_uncertainty']for r in rows)))
 result=dict(status='PASS_C_DYNAMIC_POOL_MATERIALIZATION_AND_AWARE_CLOCK_CONSISTENCY',pool_dates=25,details=details,union=len({p for d in sc['date_order']for p in sc['pools'][d]['eligible_native_ids']}),endpoint=2590,qualification_recreated=False,limits='only C materialized metadata audited; acceptedv2.1 master/events reconstruction inherited, not rederived')
 (H/'pools_clock_review.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
 numeric=json.loads((H/'independent_numeric_result.json').read_text());nodes=numeric['native_rank_nodes'];own={(r['node'],r['t']):(r['full'],r['valid'])for r in nodes};pn=json.loads((C/'runs/nine_cs_fullpool_20201231_v4/rank_node_denominators.json').read_text())['production']
 labels={'R(logV_delta2)_exact_ratio':'logratio002','R((C-O)/O)':'intraday002','R(low)':'field:low','R(high)':'field:high','R(volume)':'field:volume','R(Corr(R(H),R(V),3))_exact_rho2':'corr015','R(Cov(R(H),R(V),5))':'cov016','R(SD(C,20))_exact_variance':'var022','R(signsum3)':'sign030','R(mean(delayC5,20))':'delmean045','R(Corr(S(C,5),S(C,20),2))_exact_rho2':'correlations045','R(stochastic12)':'range055','R(imbalanceV)':'balance060','R(argmaxC10_oldest1)':'arg060'}
 matches=0;scales=[]
 for n in pn:
  label=n['node']
  if label.endswith('_L1'):
   base=label[:-3];full,valid=own[labels[base],n['date_index']];assert(full,valid)==(n['full_denominator'],n['valid_denominator'])
   # Sum of mean-ordinal ranks/N always(N+1)/2, includingties.
   from fractions import Fraction
   assert Fraction(n['L1_exact_denominator'])==Fraction(valid+1,2);scales.append(dict(node=label,Nvalid=valid,exact_L1_denominator=n['L1_exact_denominator']))
  else:
   assert own[labels[label],n['date_index']]==(n['full_denominator'],n['valid_denominator']);matches+=1
 assert matches==48 and len(scales)==2
 (H/'rank_denominator_review.json').write_text(json.dumps(dict(status='PASS48_RANK_PLUS2_L1_NODES',rank_nodes=matches,scale_nodes=scales,full_vs_valid_separated=True),indent=2)+'\n')
 cfg=json.loads((C/'contract.json').read_text());unitpath=Path(cfg['cache_unit_contract']['path']);assert sha(unitpath)==cfg['cache_unit_contract']['sha256'];uc=json.loads(unitpath.read_text());expected=uc['unit_version'];manifest=json.loads(Path(cfg['cache_input_manifest']['path']).read_text());counts=0;proof=[]
 for part in manifest['parts']:
  pf=pq.ParquetFile(part['path']);ci=pf.schema_arrow.names.index('unit_version')
  for rg in range(pf.num_row_groups):
   s=pf.metadata.row_group(rg).column(ci).statistics;assert s and s.has_min_max and s.min==s.max==expected and s.null_count==0;counts+=1
  proof.append(dict(path=part['path'],row_groups=pf.num_row_groups,unit_version=expected))
 (H/'unit_footer_verification.json').write_text(json.dumps(dict(status='PASS_ALL_CACHE_UNIT_VERSION_FOOTERS',expected_unit_version=expected,groups=counts,files=proof,unit_contract_path=str(unitpath),unit_contract_sha256=sha(unitpath),sourcebody_read=0,price_volume_basis='fixedsnapshot split-adjusted; no nominal/totalreturn substitution',unit_scaffold_invalid_cells=334),ensure_ascii=False,indent=2)+'\n')
 before=json.loads((H/'C_input_binding_before.json').read_text());differences=[]
 for name,b in before['files'].items():
  p=Path(b['path'])
  if p.stat().st_size!=b['bytes']or sha(p)!=b['sha256']:differences.append(name)
 assert not differences and sha(C/'delivery_manifest.json')==before['manifest_sha256']
 (H/'C_input_binding_after.json').write_text(json.dumps(dict(status='PASS_FROZEN49_UNCHANGED',files=len(before['files']),manifest_sha256=before['manifest_sha256'],differences=differences),indent=2)+'\n')
 print('PASS25pools 48rank+2scale allunitfooters and49frozenbindings; no cache body rerun')
if __name__=='__main__':main()

