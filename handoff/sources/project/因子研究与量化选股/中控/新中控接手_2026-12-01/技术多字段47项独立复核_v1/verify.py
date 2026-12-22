"""Controller QA: reconstruct from accepted packet; fresh native calls + reviewed independent Decimal120 reference."""
from pathlib import Path
import sys,json,hashlib,math,collections,datetime
from decimal import Decimal as D
import pyarrow.parquet as pq
P=Path(__file__).resolve().parent;AREA=P.parents[2];A=AREA/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/A_多字段48技术组件_v7';sys.path.insert(0,str(A))
import native,oracle,stable_project,consumer

def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def equal(v,q,typ):return D(v)==q if typ=='int'else math.isfinite(v)and q.is_finite()and abs(D.from_float(float(v))-q)<=D('1e-12')+D('1e-10')*abs(q)
def main():
 cfg=json.loads((A/'contract.json').read_text());ready=json.loads((A/'READY.json').read_text())
 for name,r in ready['core_files'].items():assert(A/name).stat().st_size==r['bytes']and sha(A/name)==r['sha256'],name
 for r in json.loads((A/'input_manifest.json').read_text())['source_code_bindings']:assert Path(r['path']).stat().st_size==r['bytes']and sha(r['path'])==r['sha256']
 guards=consumer.stage5_guards();assert guards['before_packet_decode'];pin=cfg['input'];assert sha(pin['path'])==pin['sha256'];rows=pq.read_table(pin['path']).to_pylist();assert len(rows)==17367
 raw=json.loads((A/'raw_results.json').read_text());lookup={(r['source_id'],r['native_security_id'],r['execution_version']):r for r in raw};assert len(lookup)==243
 hist=pq.read_table(A/'real_history.parquet').to_pylist();history={(r['source_id'],r['native_security_id'],r['execution_version'],r['input_ordinal']):r for r in hist};assert len(hist)==len(history)==24385
 cases=0;missing=0;vectors=scalars=projects=0;failures=collections.Counter();seen=set();good=collections.Counter()
 for pid in cfg['fixed_IDs']:
  seq=sorted((r for r in rows if r['native_security_id']==pid),key=lambda r:r['session_date']);assert len(seq)==5789
  for sid,f in cfg['functions'].items():
   if sid=='TALIB::WAVETREND':continue
   versions=[(s['version'],[r for r in seq if str(r['session_date'])[:10]>=s['start']])for s in cfg['state_starts']]if f['kind']=='STRICT_PREFIX_STATE'else[('SOURCE_EXACT_FINITE_WINDOW_v1',seq[-f['container_bars']:])]
   for version,w in versions:
    cases+=1;seen.add(sid);out=lookup[sid,pid,version];absent=any(not r['source_observation_present']for r in w)
    if absent:
     assert out['value_status']==('MISSING_REQUIRED_PREFIX'if f['kind']=='STRICT_PREFIX_STATE'else'MISSING_REQUIRED_WINDOW');assert out['native_raw']is None and out['project_raw']is None;missing+=1;continue
    assert len(w)>=f['container_bars'];assert str(w[0]['session_date'])[:10]==out['input_start'];assert out['parameters']==f['parameters']and out['output_types']==f['output_types'];assert out['score_at']==cfg['score_at']
    for row in w:
     for field in f['fields']:
      v=row[field];assert v is not None and math.isfinite(v)and(v>=0 if field=='volume'else v>0);assert not(int(row['field_issue_mask'])&cfg['field_masks'][field])
     assert row['published_at']is None and row['available_at']is None and row['assumed_available_at']<=datetime.datetime.fromisoformat(cfg['score_at'])
    cols={field:[r[field]for r in w]for field in f['fields']};beg,ns=native.call(sid,cols);ob,ref=oracle.series(f['name'],cols,f['parameters'],f['lookback'],f['kind'],precision=120);assert beg==ob==f['lookback']and len(ns)==len(ref);project=stable_project.call_project(sid,cols);pp=project[1]if project else None
    assert out['native_raw']==ns[-1];assert out['project_raw']==(pp[-1]if pp is not None else None)
    for at,(nv,want)in enumerate(zip(ns,ref),beg):
     h=history[sid,pid,version,at];assert h['native']==list(map(str,nv));vectors+=1
     for j,(value,q)in enumerate(zip(nv,want)):
      typ=f['output_types'][j];ok=equal(value,q,typ);scalars+=1
      if not ok:failures[sid]+=1
      assert ok==h['native_math_pass'][j]
      if not ok:assert sid=='TALIB::KVO'
      assert equal(float(h['reference80'][j]),q,'double')
      if pp is not None:assert equal(pp[at-beg][j],q,typ)and h['project_math_pass'][j];assert h['project'][j]==str(pp[at-beg][j]);projects+=1
    good[sid]+=1
 assert len(seen)==47 and all(good[s]>0 for s in seen)and failures=={'TALIB::KVO':1167}
 result={'at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat(),'status':'ROOT47_SCOPED_CASES_NATIVE38_PROJECT9_WITH_KVO_DIAGNOSTICS_VERIFIED','definitions':47,'native_math_definitions':38,'stable_project_definitions':9,'config_cases':cases,'missing_cases':missing,'finite_case_counts':dict(good),'native_vectors':vectors,'native_scalars':scalars,'project_scalar_checks':projects,'retained_native_failures':dict(failures),'precision':120,'WAVETREND_excluded':True,'guard_before_packetdecode':True,'raw_source_reads':0,'packet_sha256':pin['sha256'],'root_original_packet_verified':True,'external_review_not_substituted_for_root':True};(P/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result,ensure_ascii=False))
if __name__=='__main__':main()
