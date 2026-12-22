import sys
sys.dont_write_bytecode = True
from pathlib import Path
from collections import Counter, defaultdict
import importlib.util
import json
import resource
import pyarrow as pa
import pyarrow.ipc as ipc

OUT = Path(__file__).resolve().parent
BASE = Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1')
D = BASE / 'D_收入研发共享输入_v22'
C = BASE / 'C_V22修正输入独立QA_v1'
sys.path.insert(0, str(D))
spec = importlib.util.spec_from_file_location('root_v22_qual_guard', D / 'signed_input_gate.py')
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)
config = json.loads((D / 'input_contract.json').read_text())
assert module.require(config)['no_math_permission'] is True
columns = ['score_month','security_id','eligible','eligibility_unknown','venue_has_paired_history_events','unconditional_current_exchange_backfill']
keys, counts = defaultdict(set), defaultdict(Counter)
with pa.memory_map(str(C / 'checkpoints/qualification_reference.arrow'), 'r') as source:
    reader = ipc.open_file(source)
    for i in range(reader.num_record_batches):
        batch = reader.get_batch(i).select(columns)
        for row in batch.to_pylist():
            month = str(row['score_month'])
            assert row['security_id'] not in keys[month]
            keys[month].add(row['security_id'])
            counts[month]['rows'] += 1
            for field in columns[2:]:
                counts[month][field] += row[field] is True
assert len(keys) == 18 and {int(m) for m in keys} == set(config['months'])
reference = next(iter(keys.values()))
assert len(reference) == 21052 and all(v == reference for v in keys.values())
reported = json.loads((C / 'qualification_check.json').read_text())
for month, count in counts.items():
    assert count['rows'] == reported['months'][month]['rows'] == 21052
    assert count['eligible'] == reported['months'][month]['eligible']
    assert count['eligibility_unknown'] == reported['months'][month]['unknown']
    assert count['unconditional_current_exchange_backfill'] == 0
rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
assert rss <= 536870912
result = {'status':'PASS_ROOT_INDEPENDENT_18_COMPLETE_NAMESPACE_KEYSETS', 'rows':sum(c['rows'] for c in counts.values()), 'months':{m:dict(v) for m,v in counts.items()}, 'namespace_size':21052, 'RSS_bytes':rss, 'D_payload_reopens':0, 'original_source_reads':0, 'checkpoint_read':'memory-mapped record batches; six-column projection only', 'actual_guard_before_checkpoint':True}
(OUT / 'qualification_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
print(result['status'], result['rows'], 'RSS', rss)
