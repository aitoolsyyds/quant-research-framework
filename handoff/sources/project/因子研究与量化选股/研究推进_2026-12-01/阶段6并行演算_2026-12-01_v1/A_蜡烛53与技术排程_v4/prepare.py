from pathlib import Path
import json,re,hashlib,subprocess,ctypes,importlib.util,collections
from pycparser import c_parser,c_ast,c_generator
H=Path(__file__).resolve().parent;R=H.parents[2];PREV=H.parent/'A_OHLCV与递归组件_v3';SRC=R/'资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned';M=R/'中控/新中控接手_2026-12-01';load=lambda p:json.loads(Path(p).read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def bind(p):return {'path':str(p),'bytes':p.stat().st_size,'sha256':sha(p)}
def put(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
assert not(H/'READY.json').exists();ids=load(PREV/'batch_summary.json')['candle61']['remaining53'];assert len(ids)==53
sp=importlib.util.spec_from_file_location('candles53_specs',R/'研究推进_2026-12-01/阶段6计算正确性验收/A_全533候选分批规格修订_v2/read_specs.py');m=importlib.util.module_from_spec(sp);sp.loader.exec_module(m);specs={x['source_id']:x for x in m.effective_specs()}
header=(PREV/'source_reference.c').read_text().split('#include "'+str(SRC/'ta_codegen/input/avgprice/avgprice.c')+'"')[0];includes=[];contracts={};programs={};THRESHOLD_CALLS=[];SKIPPED_CACHE=[];gen=c_generator.CGenerator();parser=c_parser.CParser()
def expr(node):
 if node is None:return None
 typ=type(node).__name__
 if typ=='ID':return['id',node.name]
 if typ=='Constant':return['literal',node.type,node.value]
 if typ=='BinaryOp':return[node.op,expr(node.left),expr(node.right)]
 if typ=='UnaryOp':return[node.op,expr(node.expr)]
 if typ=='ArrayRef':return['at',expr(node.name),expr(node.subscript)]
 if typ=='FuncCall':
  args=node.args.exprs if node.args else[]
  if node.name.name=='ta_candleaverage':
   assert len(args)==8
   prefix=args[0].name.removesuffix('_rangeType');assert args[1].name==prefix+'_avgPeriod'and args[2].name==prefix+'_factor'
   assert all(isinstance(a,c_ast.ArrayRef)and isinstance(a.name,c_ast.ID)and a.name.name==field for a,field in zip(args[4:],['inOpen','inHigh','inLow','inClose']))
   assert len({gen.visit(a.subscript)for a in args[4:]})==1
   THRESHOLD_CALLS.append({'source_id':sid,'source_line':node.coord.line-1,'setting':prefix,'bar_index':gen.visit(args[4].subscript),'source_rolling_total':gen.visit(args[3]),'subscripts_validated':True})
   return['fresh_threshold',prefix,expr(args[4].subscript)]
  return['call',node.name.name,[expr(a)for a in args]]
 if typ=='TernaryOp':return['choose',expr(node.cond),expr(node.iftrue),expr(node.iffalse)]
 raise ValueError((typ,gen.visit(node)))
def stmt(node):
 if node is None:return[]
 if isinstance(node,c_ast.Compound):return sum((stmt(x)for x in node.block_items or[]),[])
 if isinstance(node,c_ast.If):return[['if',expr(node.cond),stmt(node.iftrue),stmt(node.iffalse)]]
 if isinstance(node,c_ast.Assignment):
  target=node.lvalue
  if isinstance(target,c_ast.ArrayRef)and isinstance(target.name,c_ast.ID)and target.name.name=='outInteger':return[['output',node.op,expr(node.rvalue)]]
  # Native moving-total update is deliberately not the exact mathematical algorithm.
  text=gen.visit(target);base=target.name.name if isinstance(target,c_ast.ArrayRef)and isinstance(target.name,c_ast.ID)else target.name if isinstance(target,c_ast.ID)else''
  cached=bool(re.fullmatch(r'(?:Body(?:Long|VeryLong|Short|Doji)?|Shadow(?:Long|VeryLong|Short|VeryShort)?|Near|Far|Equal)PeriodTotal(?:[0-9]|(?:Trail)?Range[0-9])?',base))or base in {'range0','range1','range2','trailRange0','trailRange1','trailRange2'}
  if cached:SKIPPED_CACHE.append({'source_id':sid,'source_symbol':base,'source_line':node.coord.line-1});return[]
  if isinstance(target,c_ast.ID):return[['assign',target.name,node.op,expr(node.rvalue)]]
  raise ValueError(('unexpectedassign',text))
 if isinstance(node,c_ast.For):
  if 'PeriodTotal' in gen.visit(node.stmt)and 'outInteger'not in gen.visit(node.stmt):return[]
  raise ValueError(('unhandled recognition loop',gen.visit(node)))
 if isinstance(node,c_ast.UnaryOp):
  assert isinstance(node.expr,c_ast.ID)and(node.expr.name in ['i','outIdx']or node.expr.name.endswith('TrailingIdx')),(sid,gen.visit(node))
  return[] # exact counter whitelist; state programs are explicitly non-executable
 if isinstance(node,c_ast.Decl):return[['assign',node.name,'=',expr(node.init)]]if node.init else[]
 raise ValueError(('statement',type(node).__name__,gen.visit(node)))
for sid in ids:
 n=sid.split('::')[1].lower();x=specs[sid];p=SRC/'ta_codegen/input'/n/(n+'.c');s=p.read_text();params={v['name'].strip('`'):float(v['default'])for v in x['source_full_contract']['parameters']};y=p.with_suffix('.yaml').read_text();assert [float(v)for v in re.findall(r'default: ([0-9.]+)',y)]==list(params.values());includes.append('#include "'+str(p)+'"\n')
 ast=parser.parse('typedef int TA_RetCode;\n'+re.sub(r'//[^\n]*','',re.sub(r'/\*.*?\*/','',s,flags=re.S)));func=next(f for f in ast.ext if isinstance(f,c_ast.FuncDef)and f.decl.name==n)
 class ValidateEveryAverage(c_ast.NodeVisitor):
  def visit_FuncCall(self,node):
   if isinstance(node.name,c_ast.ID)and node.name.name=='ta_candleaverage':expr(node)
   self.generic_visit(node)
 ValidateEveryAverage().visit(func)
 main=next(a for a in func.body.block_items if isinstance(a,c_ast.DoWhile));program={'status':'NOT_EXECUTABLE_MANUAL_BOUNDED_STATE','oracle':'Oracle.state, with explicit detectionprelude and3bar confirmation'}if n in ['cdlhikkake','cdlhikkakemod']else stmt(main.stmt)
 contracts[sid]={'source_id':sid,'name':n,'parameters':params,'source_version':x['source_version'],'source_C':bind(p),'source_yaml':bind(p.with_suffix('.yaml')),'formula':x['exact_formula'],'units':x['input_units'],'fields':['open','high','low','close'],'output':'integer source pattern flag, not adopted investmentdirection','kind':'BOUNDED_CONFIRMATION_STATE'if n in ['cdlhikkake','cdlhikkakemod']else'FINITE_PATTERN_PREDICATE','original_local_gates':x['local_gates'],'source_minimum':x['minimum_history_source_rule'],'independent_target':'fresh exact-rational candle thresholds and explicit predicates, not native incremental float totals; helper arithmetic independent, predicates mechanically extracted and require actual source review','program_extraction':'pycparser main recognition AST; excluded moving totals recomputed independently. Hikkake state independently implemented with bounded prelude'}
 programs[sid]=program
wrapper=H/'source_reference.c';wrapper.write_text(header+''.join(includes));cmd=['/usr/bin/clang','-shared','-fPIC','-O2','-fno-fast-math','-ffp-contract=off',str(wrapper),'-o',str(H/'source_reference.dylib')];r=subprocess.run(cmd,capture_output=True,text=True);put('compile_receipt.json',{'command':cmd,'exit':r.returncode,'stderr':r.stderr,'library':bind(H/'source_reference.dylib')if r.returncode==0 else None,'fixed_C_bodies_unchanged':True,'header_inherited':bind(PREV/'source_reference.c'),'not_official_distribution_ABI':True});assert r.returncode==0,r.stderr
lib=ctypes.CDLL(str(H/'source_reference.dylib'))
for sid,c in contracts.items():
 fn=getattr(lib,c['name']+'_lookback');fn.argtypes=[ctypes.c_double]*len(c['parameters']);fn.restype=ctypes.c_int;c['lookback']=fn(*c['parameters'].values());c['container_bars']=c['lookback']+1
put('contract.json',{'version':'candles53-fixed-defaults.4','status':'FROZEN_BEFORE_REAL_VALUES','functions':contracts,'fixed_IDs':[107345,108317,108939],'endpoint':'2020-12-31','score_at':'2021-01-04T21:00:00+00:00','source_settings':load(PREV/'contract.json')['source_settings'],'input':load(PREV/'contract.json')['packet'],'input_acceptance':bind(M/'共享OHLCV真实输入中控验收_v1.json'),'previous8':bind(PREV/'delivery_manifest.json'),'53_count':53,'mathematical_constant_profile':'BINARY64_OPERANDS_EXACT_RATIONAL_V1: frozen binary64 sourceinputs/factors/literals/optionalparameters interpreted as exact rational values; NOT decimal1/10 and NOT promised bit-equivalent native arithmetic','rickshawman_project_version':'RICKSHAWMAN_EXACT_BINARY64_OPERANDS_PREDICATE_v1; same thresholds, strictness and sourceidentity; native raw retained','missing':'all OHLC required for registered exact source window; no fill/reset. Per-field leaf projection refine only if separately proved; this batch all 3 windows fullyobserved','integer_comparison':'exact, any rounding-induced branch difference is local ISSUE, cannot widen tolerance','basis':'same accepted splitadjusted fixedsnapshot numeric only; actual clocks NULL, assumed nextsessionclose retained','new_source_reads':0,'effects':0,'controller_acceptance':None});put('predicate_programs.json',programs);put('threshold_call_sites.json',list({(x['source_id'],x['source_line']):x for x in THRESHOLD_CALLS}.values()));put('skipped_cache_symbols.json',SKIPPED_CACHE);print('compiled53 publicfixedC and extracted explicit predicate programs; realdata0')
