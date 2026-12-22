"""Execute only the public Pandas export helper on an artificial fixture."""
import importlib.util,json,os
from pathlib import Path
import pandas as pd,numpy as np
P=Path(__file__).resolve().parent;C=json.loads((P/'batch_contract.json').read_text());source=next(Path(x['path'])for x in C['helper_files']if x['path'].endswith('saveplacebo.py'));spec=importlib.util.spec_from_file_location('public_export_artificial_only',source);module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
work=P/'fixtures/work';work.mkdir(parents=True,exist_ok=True);os.chdir(work)
df=pd.DataFrame({'permno':[1,2,3],'time_avail_m':pd.to_datetime(['2020-12-01']*3),'ARTIFICIAL_PROFILE':[np.nan,np.inf,0.]});result=module.save_placebo(df,'ARTIFICIAL_PROFILE');assert result.permno.tolist()==[2,3]and np.isinf(result.ARTIFICIAL_PROFILE.iloc[0])and result.ARTIFICIAL_PROFILE.iloc[1]==0
(P/'export_reference.json').write_text(json.dumps({'status':'PASS','fixture_only':True,'public_function_executed':'save_placebo','NaN_dropped':True,'Infinity_preserved':True,'finite_zero_preserved':True,'source':str(source),'output':str(P/'fixtures/pyData/Placebos/ARTIFICIAL_PROFILE.csv'),'Polars_full_formula_executed':False},ensure_ascii=False,indent=2)+'\n');print('PASS_ARTIFICIAL_PUBLIC_EXPORT_HELPER')
