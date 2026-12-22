"""Actual frozen whitelist with archive-visible path gate; no file hiding/writing."""
from pathlib import Path
import json, sys, hashlib
sys.dont_write_bytecode=True
HERE=Path(__file__).resolve().parent
ROOT=Path('/Users/LOCAL_USER/Documents/项目/量化研究')
STAGE=ROOT/'因子研究与量化选股/研究推进_2026-12-01/阶段5顺序数据验收'
sys.path.insert(0,str(STAGE/'全局公共清洗有界扩展_v2'))
import bounded_store
closure=json.loads((HERE.parent/'A_有效数据归档/closure_manifest.json').read_text())
visible={x['source_path'] for x in closure['files']}
historical={x['path'] for x in closure['excluded_superseded_quality']}
original=bounded_store.checked
results=[]
for allow_history in [False,True]:
    allowed=visible|historical if allow_history else visible
    trace=[]
    def checked(root,ref,deep=False):
        p=str((Path(root)/ref['path']).resolve());trace.append(p)
        if p not in allowed:raise FileNotFoundError('not in archive visibility: '+p)
        return original(root,ref,deep)
    bounded_store.checked=checked
    for table in ['holdings','holdings_ticker','holdings_investor']:
        try:
            spec,state=bounded_store.whitelist(STAGE/'全局公共清洗多表扩展_v3/production/tables'/table)
            results.append({'historical_validation_files_visible':allow_history,'table':table,'status':'PASS','parts':len(state['committed_parts'])})
        except FileNotFoundError as e:
            results.append({'historical_validation_files_visible':allow_history,'table':table,'status':'EXPECTED_RESTORE_FAILURE','error':str(e)})
bounded_store.checked=original
assert all(x['status']==('PASS' if x['historical_validation_files_visible'] else 'EXPECTED_RESTORE_FAILURE') for x in results)
report={'status':'PASS_REAL_FROZEN_WHITELIST_DEPENDENCY_PROOF','method':'Original bounded_store.whitelist and checked; read-only archive membership gate models missing restore files. All original files remain untouched. No claim of actual tar extraction yet.','results':results,'data_body_reads':0,'visibility_extra_files':len(historical),'module_sha256':hashlib.sha256(Path(bounded_store.__file__).read_bytes()).hexdigest()}
(HERE/'parent_validation_probe.json').write_text(json.dumps(report,ensure_ascii=False,indent=2)+'\n')
print(json.dumps(report,ensure_ascii=False,indent=2))
