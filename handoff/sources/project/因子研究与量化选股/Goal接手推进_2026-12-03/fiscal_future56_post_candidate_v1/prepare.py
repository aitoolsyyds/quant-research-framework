from pathlib import Path
import json,sys,subprocess
import post as P
H=P.H;G=P.G;Q=P.Q

def main():
 restore=G/'fiscal201606_201607_orphan_readback_v1/STATE_RESTORE_PLAN.json';r=P.doc(restore);dispatch=G/'fiscal201606_201607_orphan_readback_v1/ROOT_FUTURE56_DISPATCH.json';d=P.doc(dispatch);assert d['pid']==54806
 identity=P.process_identity(54806);assert identity is not None
 actual=subprocess.check_output(['ps','-p','54806','-o','command='],text=True).strip().split();assert actual[1:]==d['argv'][1:],'ACTUAL_SCHEDULER_ARGV_SUFFIX'
 selected={x['id']:x['identity']for x in r['candidates']};assert len(selected)==56 and all(k.startswith('fiscal162.')for k in selected)
 paths=[Q/'config.json',Q/'registry.json',Q/'READY.json',restore,dispatch,P.OLD/'CODE_RELEASE.json',P.OLD/'target.py',G/'fiscal_queue_v2/evidence_v2.py',G/'fiscal_queue_v2/ledger_context.py',G/'fiscal201606_201607_orphan_readback_v1/posting.py']
 refs={str(p):P.pin(p)for p in paths}
 for ref in P.doc(P.OLD/'CODE_RELEASE.json')['pins']:
  assert 'dependency_windows'not in Path(ref['path']).name;assert P.pin(Path(ref['path']))==ref;refs[ref['path']]=ref
 for f in P.T.helpers():
  path=Path(f.__code__.co_filename);assert path.is_file();refs[str(path)]=P.pin(path)
 b=dict(status='EXACT_RESUMED_OWNER56_CONFIG_REGISTRY_AND_HISTORICAL_RESTORE_SELECTION',pid=54806,identity=list(identity),launch_argv=d['argv'],runtime_argv=actual,database=str(Path(r['root'])/'pipeline.sqlite3'),selected56=selected,pins=list(refs.values()),poll_seconds=30,export_min_interval_seconds=300,owner_timeout_seconds=7*86400,original_prior_official_pairs=31,prior_verification='original per-source verifier and exact record equality on every publication',historical_issues_source=P.pin(G/'fiscal201606_201607_orphan_readback_v1/ROOT_POST_PLAN.json'),no_legacy_follower_relaunch=True)
 with(H/'OWNER_BINDING.json').open('x')as f:json.dump(b,f,ensure_ascii=False,indent=2)
 rows,owner=P.small_state(b);print(dict(selected56=len(selected),passed=sum(rows[k]['state']=='passed'for k in selected),owner=owner,baseline_official_pairs=len(P.doc(P.T.v1.evidence.CTL/P.L.INDEX)['pairs']),historical_issues=len(P.doc(b['historical_issues_source']['path'])['exceptions'])))
if __name__=='__main__':main()
