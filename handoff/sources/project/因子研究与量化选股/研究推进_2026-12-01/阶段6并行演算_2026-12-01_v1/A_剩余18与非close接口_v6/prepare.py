import sys
sys.dont_write_bytecode=True
from pathlib import Path
import re,json,hashlib,importlib.util,subprocess,ctypes,collections
H=Path(__file__).resolve().parent;R=H.parents[2];M=R/'中控/新中控接手_2026-12-01';SRC=R/'资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input';PREV=H.parent/'A_OHLCV与递归组件_v3';load=lambda p:json.loads(Path(p).read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def bind(p):return {'path':str(p),'bytes':p.stat().st_size,'sha256':sha(p)}
def put(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
assert not(H/'READY.json').exists()
finite='coppock kst kstext'.split();state='kama mama vidya cmo crsi dosc stc stochrsi tsi rvi ht_trendline ht_dcphase ht_sine ht_trendmode'.split();names=finite+state;assert len(names)==17
plan=load(H.parent/'A_蜡烛53与技术排程_v4/remaining_technical_plan.json');allowed=plan['remaining_close_only_actual_IDs'];assert len(allowed)==55 and all('TALIB::'+n.upper()in allowed for n in names)
s=importlib.util.spec_from_file_location('shared37specs',R/'研究推进_2026-12-01/阶段6计算正确性验收/A_全533候选分批规格修订_v2/read_specs.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m);specs={r['source_id']:r for r in m.effective_specs()}
# Actual dependency closure, mathematical libc names are not TA entrypoints.
reserved=set('min max sqrt exp pow fabs floor ceil sin cos tan atan atan2 asin acos log log10 fmax fmin trunc round isfinite fma frexp ldexp malloc calloc free sizeof memcpy memset'.split());queue=names[:];deps={};contracts={}
while queue:
 n=queue.pop(0)
 if n in deps:continue
 p=SRC/n/(n+'.c');text=p.read_text();clean=re.sub(r'/\*.*?\*/|//[^\n]*','',text,flags=re.S)if False else re.sub(r'//[^\n]*','',re.sub(r'/\*.*?\*/','',text,flags=re.S));deps[n]={'path':p,'text':text,'clean':clean}
 for callee in sorted(set(re.findall(r'\b([a-z][a-z0-9_]*)\s*\(',clean))):
  candidate=callee.removesuffix('_lookback')
  if candidate not in reserved and (SRC/candidate/(candidate+'.c')).exists()and candidate not in deps:queue.append(candidate)
header=(PREV/'source_reference.c').read_text().split('#include "'+str(SRC/'helpers/candlestick.c')+'"')[0]
header+='''#include <string.h>
#include <float.h>
typedef int TA_MAType;
enum {TA_MAType_DEFAULT=-1,TA_MAType_SMA=0,TA_MAType_EMA=1,TA_MAType_WMA=2,TA_MAType_DEMA=3,TA_MAType_TEMA=4,TA_MAType_TRIMA=5,TA_MAType_KAMA=6,TA_MAType_MAMA=7,TA_MAType_T3=8,TA_MAType_HMA=9,TA_MAType_ZLEMA=10,TA_MAType_RMA=11,TA_MAType_VIDYA=12,TA_MAType_ALMA=13,TA_MAType_SSF=14,TA_MAType_DISABLED=15};
#define TA_GLOBALS_COMPATIBILITY 0
#define TA_COMPATIBILITY_DEFAULT 0
#define TA_COMPATIBILITY_METASTOCK 1
#undef CIRCBUF_PROLOG
#define CIRCBUF_PROLOG(name,type,defaultSize) enum{name##_DefaultSize=(defaultSize)}; type *name=0;int name##_Idx=0,name##_Size=0
#define CIRCBUF_INIT_LOCAL_ONLY(name,type) type name##_localbuf[name##_DefaultSize];memset(name##_localbuf,0,sizeof(name##_localbuf));name=name##_localbuf;name##_Idx=0;name##_Size=name##_DefaultSize
#define TA_BAD_PARAM 2
#define TA_ALLOC_ERR 3
#define TA_INTERNAL_ERROR 5000
#define TA_IS_ZERO(x) (((x)>-TA_EPSILON)&&((x)<TA_EPSILON))
#define TA_IS_ZERO_OR_NEG(x) ((x)<TA_EPSILON)
#define TA_OPAQUE(a,b,c) __asm__ __volatile__("" : "+m"(a), "+m"(b), "+m"(c))
'''
prototypes=[]
for n,d in deps.items():
 for typ,fn,args in re.findall(r'\b(TA_RetCode|int|double)\s+(\w+)\s*\(([^{};]*)\)\s*\{',d['clean']):
  if fn=='var':fn='pinned_var_impl'
  prototypes.append(f'{typ} {fn}({args});\n')
prototypes.append('int var(int,int,const double*,int,double,int*,int*,double*);\n')
includes=[]
patched={}
if 'stochrsi'in deps:
 source=deps['stochrsi']['text'];olddecl='double *tempRSIBuffer = malloc((tempArraySize) * sizeof(double));';assert source.count(olddecl)==1
 fixed=source.replace(olddecl,'tempRSIBuffer = malloc((tempArraySize) * sizeof(double));');target=H/'stochrsi_declaration_only.c';target.write_text(fixed);patched['stochrsi']=target
 put('source_patch_receipt.json',{'source':bind(deps['stochrsi']['path']),'patch':bind(target),'version':'STOCHRSI_LOCAL_DUPLICATE_DECLARATION_NORMALIZATION_v1','diff':''.join(__import__('difflib').unified_diff(source.splitlines(True),fixed.splitlines(True),fromfile='frozenoriginal',tofile='localdeclarationonly')),'math_state_seed_allocation_and_free_unchanged':True,'original_C_compile_rejected':True,'controller_sourcecompatibility_acceptance':None})
for n,d in deps.items():
 if n=='var':includes+=['#define var pinned_var_impl\n#include "'+str(d['path'])+'"\n#undef var\nint var(int s,int e,const double*x,int n,double unused,int*b,int*c,double*y){(void)unused;return pinned_var_impl(s,e,x,n,b,c,y);}\n']
 else:includes+=['#include "'+str(patched.get(n,d['path']))+'"\n']
wrapper=H/'source_reference.c';wrapper.write_text(header+''.join(prototypes)+''.join(includes));cmd=['/usr/bin/clang','-shared','-fPIC','-O2','-fno-fast-math','-ffp-contract=off',str(wrapper),'-o',str(H/'source_reference.dylib')];p=subprocess.run(cmd,capture_output=True,text=True);put('compile_receipt.json',{'command':cmd,'exit':p.returncode,'stderr':p.stderr,'source_dependency_files':[bind(d['path'])for d in deps.values()],'library':bind(H/'source_reference.dylib')if not p.returncode else None,'source_bodies_unchanged':True,'private_source_harness_not_official_distribution':True,'MA_enums_scope':'registered defaults only0SMA/1EMA, documented frozen cards+YAML. Other dispatch enum/errorconstants auxiliary uniqueness for compiling unused branches, not officialABI proof; caller rejects nonregistered defaults','VAR_bridge':'same previously accepted unusedNbDev8to7 bridge; no arithmeticbodychange','OPAQ':'three-variable compiler memorybarrier only; not mathematical operation'});assert p.returncode==0,p.stderr
lib=ctypes.CDLL(str(H/'source_reference.dylib'))
for n in names:
 sid='TALIB::'+n.upper();x=specs[sid];d=deps[n];signature=re.search(r'TA_RetCode\s+'+n+r'\s*\((.*?)\)\s*\{',d['clean'],re.S)[1];paramtypes=re.findall(r'\b(int|double|TA_MAType)\s+(optIn\w+)',signature);params={};rawdefaults={p['name'].strip('`'):p['default']for p in x['source_full_contract']['parameters']}
 for typ,k in paramtypes:
  value=str(rawdefaults[k]);token=re.search(r'\((-?[0-9]+)\)',value)if typ=='TA_MAType'else None;val=token[1]if token else value;params[k]=float(val)if typ=='double'else int(val)
 y=d['path'].with_suffix('.yaml').read_text();assert [float(v)for v in re.findall(r'default: (-?[0-9.]+)',y)]==[float(v)for v in params.values()],(sid,params);assert all(v in [0,1]for k,v in params.items()if'MAType'in k)
 f=getattr(lib,n+'_lookback');f.argtypes=[ctypes.c_double if typ=='double'else ctypes.c_int for typ,k in paramtypes];f.restype=ctypes.c_int;look=f(*params.values());outs=[v for v in re.findall(r'(?:double|int)\s*\*?\s*(out\w+)(?:\[\])?',signature)if v not in ['outBegIdx','outNBElement']]
 contracts[sid]={'name':n,'source_id':sid,'source_version':x['source_version'],'parameters':params,'parameter_types':paramtypes,'raw_default_tokens':rawdefaults,'outputs':outs,'output_integer':n=='ht_trendmode','lookback':look,'container_bars':look+1,'kind':'STRICT_PREFIX_STATE'if n in state else'FINITE_WINDOW','source_C':bind(d['path']),'build_C':bind(patched.get(n,d['path'])),'source_math_unchanged_local_declaration_normalization':n=='stochrsi','source_yaml':bind(d['path'].with_suffix('.yaml')),'formula':x['exact_formula'],'units':x['input_units'],'source_minimum':x['minimum_history_source_rule'],'local_gates':x['local_gates'],'role':'inReal','field':'stocks.close','settings':'compatibility0/unstable0/autoOFF','seed':'registered19971231prefix and separate20180102projectcontrol; no trim/reset'if n in state else'exact lastsource lookback+1bars only, no valid-only compression'}
put('contract.json',{'version':'remaining17TA-and-prc-disposition.6','functions':contracts,'parameters_only_registered_defaults':True,'state_starts':[{'version':'SOURCE_ALGORITHM_PREFIX19971231_v1','start':'1997-12-31'},{'version':'PROJECT_INTEGRATION_SEED20180102_v1','start':'2018-01-02'}],'fixed_IDs':[107345,108317,108939],'endpoint':'2020-12-31','score_at':'2021-01-04T21:00:00+00:00','input':load(PREV/'contract.json')['packet'],'input_acceptance':bind(M/'共享OHLCV真实输入中控验收_v1.json'),'settings':{'compatibility':0,'unstable':0,'auto_stabilization':False,'math_libm':'system scalar double; independentoracle transcendentalcoefficients declare roundinglimits'},'tolerances_preregistered':{'ordinary_atol':'1e-12','ordinary_rtol':'1e-10','Hilbert_atol':'1e-8','Hilbert_rtol':'1e-9','singular_outputs':'NaN/Inf classification exact, no fill0','policy':'do not widen after observing realresults; failcase local ISSUE'},'source_implementation_vs_math_target':'fixedC outputs retained; independent directwindow/Decimal cascades/directlag FIR/IIRstate reference, not sourceC selfcomparison','new_source_reads':0,'future_labels_IC_effects':0,'full_source_families_complete':0,'controller_signoff':None});put('batch_scope.json',{'close_actual55':allowed,'this_group17':sorted(contracts),'previous37_accepted':'A_复合时序与Hilbert组件_v5','remaining_thisscope':['JKP153:prc'],'actualcurrent17':sorted(contracts),'A_all_scope283_unchanged':True,'source_fields_metadata_not_formula_acceptance':True,'sourceCdependencies_extra_not_claimed_pass':sorted(set(deps)-set(names))});print(json.dumps({'functions':len(contracts),'source_dependencies':len(deps),'state':len(state),'finite':len(finite),'remaining_local_prc':1},ensure_ascii=False))
