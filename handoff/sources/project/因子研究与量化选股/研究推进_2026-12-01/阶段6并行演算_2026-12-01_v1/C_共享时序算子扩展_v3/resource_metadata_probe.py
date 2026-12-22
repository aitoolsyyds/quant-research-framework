from pathlib import Path
import sys,json,tracemalloc,resource
sys.dont_write_bytecode=True
from adapter import Calculator
h=Path(__file__).resolve().parent;c=Calculator();before=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;tracemalloc.start();cfg=c.v2.policy['stage5'];decisions=[]
for sid in c.contract['source_ids']:
 role='close'if sid.startswith('QLIB')else'C'
 d=c.v2.reader.read_for_use(sid,role,purpose='stage6_numeric_validation',**c.v2.reader.guard_identity(),binding={'fields':['stocks.close']},stage5_approval={k:cfg['approval'][k]for k in ['path','sha256']});assert d.allowed;decisions.append({'source_id':sid,'role':role,'code':d.code,'allowed':d.allowed})
current,peak=tracemalloc.get_traced_memory();r={'status':'METADATA_ONLY_ATTRIBUTION_AND_USE_RECHECK','source_body_reads':0,'factor_computations':0,'baseline_process_peak_bytes':before,'post_guard_process_peak_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'guard_metadata_python_alloc_peak':peak,'guard_metadata_current_alloc':current,'actual_source_decisions':decisions,'limitations':['separate process attribution, not a direct subtraction/correction of prior run','prior real run retains exit2 and traced-data-cap result','existing run invoked per-source guard at calculate after bounded accepted packet read; future entries must preflight all guards before read; not retrospectively claimed as pre-read enforcement']};(h/'resource_metadata_probe_result.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in r.items()if k!='actual_source_decisions'},ensure_ascii=False))
