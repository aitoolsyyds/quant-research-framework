"""Metadata and argv AST probes; never call phase or dispatch."""
from pathlib import Path
import ast,json
import run,recover
m=recover.module();r,b=m.context(recover.OWN);ns,changes=m.preparation_functions();cal=m.common.doc(r['input']['calendar'])['calendar'];dates=[x['period_id']for x in cal];assert dates.index(r['scope']['first'])==250;assert max(s['full_slots']for s in r['sources'])==251;assert len(changes)==3
node=ast.parse(run.phase_source());calls=[n for n in ast.walk(node)if isinstance(n,ast.Call)];assert any(isinstance(c.func,ast.Attribute)and c.func.attr=='wait'for c in calls)
assert "str(HERE/'recover.py'),kind,task"in run.phase_source();assert 'cap=1<<30'in run.phase_source();assert "['prepare','input_qa']"in Path(run.__file__).read_text();assert recover.TASK==run.TASK
result=dict(status='METADATA_WINDOW_AND_ORIGINAL_NATIVE_ARGV_FIXTURES_PASSED',max_full_slots=251,prefix_sessions=250,calendar_sessions=len(cal),framing_sites=3,quote_reads=0,oracle_calls=0,production_calls=0,effects=False)
print(json.dumps(result))
