from pathlib import Path
import importlib.util,json,copy
from datetime import datetime
H=Path(__file__).resolve().parent;s=importlib.util.spec_from_file_location('_candidate',H/'transaction.py');T=importlib.util.module_from_spec(s);s.loader.exec_module(T)
d=json.loads(next((H/'artificial2/fixture_cache').glob('*.json')).read_bytes());other=copy.deepcopy(d);source=H/'equivalent_input';source.write_bytes(Path(d['creator_contract']['input_pins'][0]['path']).read_bytes());other['creator_contract']['input_pins'][0]=T.pin(source);T.equivalent_winner(d,other)
bad=copy.deepcopy(other);a=T.unpack(bad['after']);a['ctx']['max_clock']=datetime.fromisoformat('2099-01-01T00:00:00+00:00');bad['after']=T.pack(a);bad['after_sha256']=T.digest(bad['after']);T.validate_document(bad,bad['key'],bad['before'],bad['creator_contract'])
try:T.equivalent_winner(d,bad)
except ValueError as e:assert str(e)=='CACHE_RACING_DIFFERENT_SEMANTICS_OR_AFTER'
else:raise AssertionError('WHOLE_VALID_CLOCK_DRIFT_NOT_REJECTED')
with(H/'EXTRA_FIXTURE_RESULT.json').open('x')as f:json.dump(dict(equivalent_content_different_input_path_accepted=True,fully_well_formed_after_clock_drift_rejected=True,real_factor_calls=0),f,indent=2)
