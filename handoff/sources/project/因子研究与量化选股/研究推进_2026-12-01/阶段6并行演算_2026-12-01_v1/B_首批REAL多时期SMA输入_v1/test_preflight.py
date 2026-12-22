"""Artificial metadata perturbations, actual matrix open/np.load tripwire."""
from pathlib import Path
from copy import deepcopy
from unittest.mock import patch
import json
import prepare_input as m
H=Path(__file__).resolve().parent;a=json.loads(Path(m.AUTH_PIN['path']).read_text());p=json.loads(Path(a['proposal']['path']).read_text());matrix=Path(a['read_sources']['prepared_matrix']['path']).resolve();opens=[];original=Path.open;checks=[]
def watch(path,*args,**kwargs):
 if path.resolve()==matrix:opens.append(str(path));raise RuntimeError('MATRIX_TOUCHED_BEFORE_ALLOWED_EXECUTION')
 return original(path,*args,**kwargs)
with patch.object(Path,'open',watch),patch.object(m.np,'load',side_effect=RuntimeError('ARRAY_DECODE_BEFORE_EXECUTION')):
 m.preflight();checks.append(dict(test='actual_full_preflight_before_matrix',status='PASS',matrix_opens=0))
 for name,change in [('wrong_ID',lambda x:x.update(native_ids=[108994.5,109026,109426])),('bool_ID',lambda x:x.update(native_ids=[True,109026,109426])),('old_project',lambda x:x['source'].update(project_version='OLD')),('wrong_basis',lambda x:x['source'].update(input_basis='MILLION_USD_NOMINAL')),('wrong_signal',lambda x:x['signals'][0].update(signal_at='2020-12-24T17:59:59+00:00')),('extra_array',lambda x:x['projection']['npz_arrays'].append('volume')),('future_grid',lambda x:x['projection'].update(retain_grid_end='2020-12-31')),('wrong_purpose',lambda x:x.update(status='CONTROLLER_AUTHORIZE_FACTOR_OUTPUTS'))]:
  aa=deepcopy(a);change(aa)
  try:m.validate_scope(aa,p)
  except ValueError as e:checks.append(dict(test=name,status='PASS',error=str(e),matrix_opens=0))
  else:raise AssertionError('UNEXPECTED_ACCEPT_'+name)
 assert not opens
(H/'preflight_tests.json').write_text(json.dumps(dict(status='PASS',origin='ARTIFICIAL_METADATA_NEGATIVES_PLUS_ACTUAL_AUTHORIZED_PREFLIGHT',checks=checks,matrix_body_reads=0,np_array_decodes=0,factor_outputs=0),ensure_ascii=False,indent=2)+'\n');print('PASS_PREFLIGHT',len(checks))
