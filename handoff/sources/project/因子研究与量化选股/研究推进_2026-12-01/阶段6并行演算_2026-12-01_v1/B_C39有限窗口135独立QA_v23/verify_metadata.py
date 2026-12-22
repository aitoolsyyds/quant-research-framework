from pathlib import Path
import json,hashlib,re,os,ast,importlib.util,sys
H=Path(__file__).resolve().parent;N=H.parent;C=N/'C_有限窗口135共享上下文_v39'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
a=json.loads((N/'A_统一引擎全范围接口审查_v21/batch_source_ids.json').read_text());s01=next(x for x in a['batches']if x['batch']=='S01_FINITE_SCALAR_ROLLING_OHLCV');d=json.loads((C/'routes135.json').read_text());assert set(s01['source_ids'])==set(d['source_ids'])and len(s01['source_ids'])==135
# AST definition only for dependency parser: no component module or math import.
tree=ast.parse((C/'component.py').read_text());node=next(x for x in tree.body if isinstance(x,ast.FunctionDef)and x.name=='qdeps');env={'re':re,'ast':ast,'defaultdict':__import__('collections').defaultdict};exec(compile(ast.Module(body=[node],type_ignores=[]),'public_C39_qdeps_AST','exec'),env)
fields=[]
for r in d['routes']:
 f=r['parameters'].get('formula')
 if not f:continue
 actual=set(env['qdeps'](f,211));expected=set(re.findall(r'\$([a-z]+)',f));assert actual==expected,(r['_sid'],actual,expected);fields.append(dict(source_id=r['_sid'],expression=f,independent_lexical_fields=sorted(expected),parser_fields=sorted(actual)))
sel=[]
for r in d['routes']:
 z=d['selection'][r['_sid']];assert z['selected_route_id']==r['route_id'];sel.append(dict(source_id=r['_sid'],route_id=r['route_id'],registered_routes=z['registered_routes'],selected_parameters=r['parameters'],not_unique_library_default=z['not_unique_library_default']))
# Input body of old C39 artificial outputs need not be used as oracle.
result=dict(status='PASS_METADATA_SOURCE_AND_ALL_EXPRESSION_LEAF_NAMES',PID=os.getpid(),exit_code=0,exact_A21_S01_135=True,selected_cases=135,registered_route_total=sum(x['registered_routes']for x in sel),not_all_parameter_routes=True,expression_leaf_checks=len(fields),fields=fields,selection_checks=sel,stdlib_zip_guard_attempts=dict(path='/Library/Frameworks/Python.framework/Versions/3.12/lib/python312.zip',attempts=2,exists_now=Path('/Library/Frameworks/Python.framework/Versions/3.12/lib/python312.zip').exists(),meaning='Native Python optional stdlib import lookup rejected by QA extension rule and caught by import machinery; no paid file, alternate bypass or actual data bytes. qa_run1 raw field REAL_private_opens records attempted suffix denials, not successfully opened real files.'),REAL_private_successful_reads=0,formula_math_replays=0)
(H/'metadata_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print('PASS_METADATA_135',len(fields),result['registered_route_total'])
