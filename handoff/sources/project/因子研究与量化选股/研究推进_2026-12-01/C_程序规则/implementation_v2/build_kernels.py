"""Pin pure legacy code; relocate formal admission to the new explicit run boundary."""
import ast,hashlib,json
from pathlib import Path
HERE=Path(__file__).resolve().parent
BASE=HERE.parents[3];OLD=BASE/'因子研究与量化选股/研究框架'
refs=[]
def definitions(path,names):
 source=path.read_text();nodes=ast.parse(source).body;parts=[]
 for name in names:
  node=next(n for n in nodes if getattr(n,'name',None)==name or isinstance(n,ast.Assign) and any(isinstance(t,ast.Name) and t.id==name for t in n.targets))
  parts.append(ast.get_source_segment(source,node))
  refs.append({'path':str(path),'sha256':hashlib.sha256(path.read_bytes()).hexdigest(),'name':name,'lines':[node.lineno,node.end_lineno]})
 return '\n\n'.join(parts)+'\n'
text='"""Pinned arithmetic only; no old I/O or admission routines."""\nfrom __future__ import annotations\nimport numpy as np\nimport pandas as pd\nfrom types import SimpleNamespace\n'
text+=definitions(BASE/'.agents/skills/claude-quant/templates/factor_research.py',['information_coefficient'])
text+='_kernels=SimpleNamespace(information_coefficient=information_coefficient)\n'
text+=definitions(OLD/'evaluation.py',['KEY','SCORE_COLUMNS','LABEL_COLUMNS','_scores','form_groups','validate_labels','_rank_ic','_evaluate_verified_frames'])
# Remove only old file-bound admission/rules lookups. All data validation and statistical arithmetic retained.
text=text.replace("    admission = inspect_contract(contract_path)\n    if not admission['formal_research_allowed']:\n        raise ValueError('formal research blocked: ' + '; '.join(admission['reasons']))\n",'')
text=text.replace("    approved = json.loads(Path(contract_path).read_text())['decisions']['evaluation_rules']['value']\n    if rules != approved:\n        raise ValueError('evaluation rules differ from approved contract')\n",'')
text=text.replace('def _evaluate_verified_frames(', 'def evaluate_arithmetic(')
text+=definitions(OLD/'label_builder.py',['PLAN_COLUMNS','WEALTH_COLUMNS','build_labels_from_wealth'])
(HERE/'kernels.py').write_text(text)
# Unchanged v1 legacy arithmetic and audited guards. Lift its overall row cap; v2 owns streaming chunks.
v1=HERE.parent/'implementation_v1'
(HERE/'legacy_kernels.py').write_bytes((v1/'legacy_kernels.py').read_bytes())
text='"""Audited v1 wealth guard; no dataset-size cap, called on v2 work units."""\nfrom pathlib import Path\nimport hashlib,json\nimport pandas as pd\nimport numpy as np\nfrom legacy_kernels import wealth_candidates,apply_verified_cash_rights,score_factor\n'
text+=definitions(v1/'patch.py',['HERE','OLD','MAX_BYTES','UNIT','FEATURE_COLUMNS','PLAN_COLUMNS','QUOTE_COLUMNS','ACTION_COLUMNS','TYPED_COLUMNS','MARKETCAP','unit_contract','clock','score_features','typed_relationships','safe_wealth','read_reference'])
text=text.replace("    if not 0<len(plans)<=MAX_ROWS or len(quotes)>MAX_ROWS or len(actions)>MAX_ROWS or len(rights)>MAX_ROWS:\n        raise ValueError('local bounded wealth inputs only')", "    if not len(plans):\n        raise ValueError('nonempty wealth work unit required')")
text=text.replace("if set(frame)!=set(FEATURE_COLUMNS) or frame.empty or len(frame)>MAX_ROWS:","if set(frame)!=set(FEATURE_COLUMNS) or frame.empty:")
text=text.replace("    available=clock(frame.latest_input_available_at);signal=clock(frame.signal_available_at)","    validate_month_keys(frame.period_id)\n    available=clock(frame.latest_input_available_at);signal=clock(frame.signal_available_at)")
text=text.replace("    return pd.concat(results,ignore_index=True)","    result=pd.concat(results,ignore_index=True)\n    key=['period_id','security_id','factor_id']\n    if len(result)!=len(frame) or set(map(tuple,result[key].itertuples(index=False,name=None)))!=set(map(tuple,frame[key].itertuples(index=False,name=None))):\n        raise ValueError('score output keys/rows not preserved')\n    return result")
text=text.replace("        if len(frame)>MAX_ROWS:raise ValueError('input exceeds bounded row limit')\n",'')
text += '\n\ndef validate_month_keys(values):\n    if not values.map(lambda x:isinstance(x,str) and len(x)==6 and x.isascii() and x.isdigit()).all():\n        raise ValueError("period_id must be exactly six ASCII digits YYYYMM")\n    pd.PeriodIndex(values,freq="M")\n'
(HERE/'wealth_guard.py').write_text(text)
(HERE/'kernel_receipts.json').write_text(json.dumps({'definitions':refs,'changes':['evaluation: formal admission and rule-file lookup relocated to pipeline authorization; validations/arithmetic preserved','wealth guard: dataset row cap removed; input references still bounded small policies only','all old source files read-only']},ensure_ascii=False,indent=2)+'\n')
