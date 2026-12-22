"""Evaluate only reviewed, dependency-free official feature-string generators."""
from pathlib import Path
import ast,json,zipfile,hashlib
P=Path(__file__).resolve().parent;ROOT=P.parent.parent
S=ROOT/'因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
cat=json.loads((S/'D_REAL统一计算入口_v46/catalog.json').read_text())['records']
z=zipfile.ZipFile(P/'qlib_official_pinned.zip');n=next(n for n in z.namelist()if n.endswith('/qlib/contrib/data/loader.py'));blob=z.read(n);tree=ast.parse(blob);generated={}
for cls in tree.body:
 if not isinstance(cls,ast.ClassDef)or cls.name not in ['Alpha158DL','Alpha360DL']:continue
 fn=next(x for x in cls.body if isinstance(x,ast.FunctionDef)and x.name=='get_feature_config');fn.decorator_list=[]
 for node in ast.walk(fn):
  if isinstance(node,(ast.Import,ast.ImportFrom,ast.Global,ast.Nonlocal,ast.With,ast.Try,ast.While)):raise ValueError('UNREVIEWED_GENERATOR_OPERATION')
  if isinstance(node,ast.Attribute)and node.attr not in ['get','lower','upper']:raise ValueError('UNREVIEWED_ATTRIBUTE:'+node.attr)
  if isinstance(node,ast.Call)and isinstance(node.func,ast.Name)and node.func.id not in ['range','str','use']:raise ValueError('UNREVIEWED_CALL:'+node.func.id)
 ns={'__builtins__':{'range':range,'str':str}};exec(compile(ast.fix_missing_locations(ast.Module(body=[fn],type_ignores=[])),n,'exec'),ns)
 fields,names=ns['get_feature_config']();generated[cls.name]=dict(zip(names,fields))
out=[]
for sid,r in cat.items():
 if not sid.startswith('QLIB::'):continue
 p=r['parameters'];expected=generated[p['source_family']][p['column']];row={'source_id':sid,'selected_column':p['column'],'official_family':p['source_family'],'local_expression':p['formula'],'official_expression':expected,'exact_expression_equal':p['formula']==expected,'window_or_lag':p.get('parameter'),'authority_url':'https://github.com/microsoft/qlib/blob/54355232463878d2eebb91fe0ee5fa7fa1f5976c/qlib/contrib/data/loader.py'};out.append(row)
(P/'qlib_exact_expression_check.json').write_text(json.dumps({'official_loader_sha256':hashlib.sha256(blob).hexdigest(),'scope':'ONLY_FEATURE_STRING_GENERATION_NO_MARKET_DATA_OR_BACKTEST','rows':out},ensure_ascii=False,indent=2));print('Qlib selected expressions',len(out),'exact_matches',sum(r['exact_expression_equal']for r in out));print('mismatches',[r for r in out if not r['exact_expression_equal']])
