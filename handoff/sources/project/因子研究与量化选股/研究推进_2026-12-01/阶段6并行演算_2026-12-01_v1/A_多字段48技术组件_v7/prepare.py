import sys
sys.dont_write_bytecode=True
from pathlib import Path
import json,re,hashlib,subprocess,ctypes,collections
H=Path(__file__).resolve().parent;R=H.parents[2];M=R/'中控/新中控接手_2026-12-01';SRC=R/'资料整理/全量因子指标目录_2026-12-01/technical/sources/pinned/ta_codegen/input';OLD=H.parent/'A_剩余18与非close接口_v6';load=lambda p:json.loads(Path(p).read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def bind(p):p=Path(p);return {'path':str(p),'bytes':p.stat().st_size,'sha256':sha(p)}
def put(n,x):(H/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
assert not(H/'READY.json').exists()
rows=load(OLD/'remaining114_registration_preparation_v1/dependency_registration_draft.json')['records'];rows={r['source_id']:r for r in rows if r['source_id'].startswith('TALIB::')};assert len(rows)==48;names=[r.split('::')[1].lower()for r in rows]
reserved=set('min max sqrt exp pow fabs floor ceil sin cos tan tanh sinh cosh atan atan2 asin acos log log10 log1p expm1 fmax fmin trunc round isfinite fma frexp ldexp malloc calloc free sizeof memcpy memset'.split());queue=names[:];deps={}
while queue:
 n=queue.pop(0)
 if n in deps:continue
 p=SRC/n/(n+'.c');text=p.read_text();clean=re.sub(r'//[^\n]*','',re.sub(r'/\*.*?\*/','',text,flags=re.S));deps[n]={'path':p,'text':text,'clean':clean}
 for callee in sorted(set(re.findall(r'\b([a-z][a-z0-9_]*)\s*\(',clean))):
  k=callee.removesuffix('_lookback')
  if k not in reserved and(SRC/k/(k+'.c')).exists()and k not in deps:queue.append(k)
head=(OLD/'source_reference.c').read_text().split('typedef int TA_MAType;')[0]
proof=load(R/'资料整理/全量因子指标目录_2026-12-01/technical/lookback_default_closeout/settings_and_macro_proof.json')['MAType_enum_proof'];assert sha(proof['path'])==proof['sha256'];enum=re.findall(r'TA_MAType_\w+\s*=\s*\d+',Path(proof['path']).read_text());assert len(enum)==17
head+='typedef int TA_MAType;\nenum{'+','.join(enum)+'};\n'+'''#define TA_UNSTABLE_AUTO(a,b) 0
#define TA_UNSTABLE_OFFSET(a,b) 0
#define TA_GLOBALS_COMPATIBILITY 0
#define TA_COMPATIBILITY_DEFAULT 0
#define TA_COMPATIBILITY_METASTOCK 1
#define TA_BAD_PARAM 2
#define TA_ALLOC_ERR 3
#define TA_INTERNAL_ERROR 5000
#define TA_IS_ZERO(x) (((x)>-TA_EPSILON)&&((x)<TA_EPSILON))
#define TA_IS_ZERO_OR_NEG(x) ((x)<TA_EPSILON)
#define TA_OPAQUE(a,b,c) __asm__ __volatile__("" : "+m"(a), "+m"(b), "+m"(c))
#undef CIRCBUF_PROLOG_CLASS
#undef CIRCBUF_INIT_CLASS
#define CIRCBUF_PROLOG_CLASS(name,type,size) type *name=0;int name##_Idx=0,name##_Size=0
#define CIRCBUF_INIT_CLASS(name,type,size) do{name##_Size=(size);name=calloc(size,sizeof(type));if(!name)abort();}while(0)
'''
prototypes=[]
for n,d in deps.items():
 for typ,fn,args in re.findall(r'\b(TA_RetCode|int|double)\s+(\w+)\s*\(([^{};]*)\)\s*\{',d['clean']):
  if fn=='var':fn='pinned_var_impl'
  prototypes.append(f'{typ} {fn}({args});\n')
prototypes.append('int var(int,int,const double*,int,double,int*,int*,double*);\n');includes=[]
for n,d in deps.items():
 if n=='ultosc':includes+=['#undef CIRCBUF_PROLOG_CLASS\n#undef CIRCBUF_INIT_CLASS\n#define CIRCBUF_PROLOG_CLASS(name,type,size) double *name##_closeMinusTrueLow=0,*name##_trueRange=0;int name##_Idx=0,name##_Size=0\n#define CIRCBUF_INIT_CLASS(name,type,size) do{name##_Size=(size);name##_closeMinusTrueLow=calloc(size,sizeof(double));name##_trueRange=calloc(size,sizeof(double));}while(0)\n#undef CIRCBUF_DESTROY\n#define CIRCBUF_DESTROY(name) do{free(name##_closeMinusTrueLow);free(name##_trueRange);}while(0)\n']
 if n=='mfi':includes+=['#undef CIRCBUF_PROLOG_CLASS\n#undef CIRCBUF_INIT_CLASS\n#define CIRCBUF_PROLOG_CLASS(name,type,size) double *name##_positive=0,*name##_negative=0;int name##_Idx=0,name##_Size=0\n#define CIRCBUF_INIT_CLASS(name,type,size) do{name##_Size=(size);name##_positive=calloc(size,sizeof(double));name##_negative=calloc(size,sizeof(double));}while(0)\n#undef CIRCBUF_DESTROY\n#define CIRCBUF_DESTROY(name) do{free(name##_positive);free(name##_negative);}while(0)\n']
 if n=='var':includes+=['#define var pinned_var_impl\n#include "'+str(d['path'])+'"\n#undef var\nint var(int s,int e,const double*x,int n,double unused,int*b,int*c,double*y){(void)unused;return pinned_var_impl(s,e,x,n,b,c,y);}\n']
 else:
  target=d['path']
  if n=='adxr':
   text=re.sub(r'\badx\b(?!\s*\()', 'adx_buffer',d['text']);target=H/'adxr_buffer_name_only.c';target.write_text(text);put('adxr_local_compatibility_patch.json',{'original':bind(d['path']),'compiled_local':bind(target),'diff':''.join(__import__('difflib').unified_diff(d['text'].splitlines(True),text.splitlines(True))),'version':'ADXR_LOCAL_BUFFER_IDENTIFIER_NORMALIZATION_v1','math_operations_and_function_call_unchanged':True,'controller_compatibility_signoff':None})
  includes+=['#include "'+str(target)+'"\n']
 if n in ['mfi','ultosc']:includes+=['#undef CIRCBUF_PROLOG_CLASS\n#undef CIRCBUF_INIT_CLASS\n#define CIRCBUF_PROLOG_CLASS(name,type,size) type *name=0;int name##_Idx=0,name##_Size=0\n#define CIRCBUF_INIT_CLASS(name,type,size) do{name##_Size=(size);name=calloc(size,sizeof(type));if(!name)abort();}while(0)\n#undef CIRCBUF_DESTROY\n#define CIRCBUF_DESTROY(name) free(name)\n']
wrapper=H/'source_reference.c';wrapper.write_text(head+'\n'.join('#include "'+str(H/'public_helper_lookup'/n)+'"'for n in ['range.c','rounding.c'])+'\n'+''.join(prototypes)+''.join(includes));cmd=['/usr/bin/clang','-shared','-fPIC','-O2','-fno-fast-math','-ffp-contract=off',str(wrapper),'-o',str(H/'source_reference.dylib')];p=subprocess.run(cmd,capture_output=True,text=True);put('compile_receipt.json',{'command':cmd,'exit':p.returncode,'stderr':p.stderr,'source_dependency_files':[bind(d['path'])for d in deps.values()],'library':bind(H/'source_reference.dylib')if not p.returncode else None,'original_source_files_unchanged':True,'source_bodies_unchanged':False,'compiled_local_patch':'ADXR bufferidentifier only, math unchanged; adxr_local_compatibility_patch.json','private_not_official_ABI':True,'enum_proof':proof,'MFI_ring':'two paired calloc arrays positive/negative as consumed by originalbody, explicitfree; fixture stillrequired','VAR_bridge':'same8to7 unusedNbDev bridge previouslylimitedaccepted; mathbodyunchanged'});assert p.returncode==0,p.stderr
lib=ctypes.CDLL(str(H/'source_reference.dylib'));contracts={}
finite={'ichimoku','accbands','stoch','mfi','ac','ao','fractal','imi','qstick','si','stochf','ultosc','vortex','emv','sqzmom'}
for sid,row in rows.items():
 n=sid.split('::')[1].lower();r=row['public_source_readback'];sig=r['actual_signature'];params={};types=r['parameter_args']
 for typ,k in types:
  v=str(r['default_tokens_exact_from_frozen_card'][k]);token=re.search(r'\((-?[0-9]+)\)',v)if typ=='TA_MAType'else None;params[k]=float(v)if typ=='double'else int(token[1]if token else v)
 f=getattr(lib,n+'_lookback');f.argtypes=[ctypes.c_double if typ=='double'else ctypes.c_int for typ,k in types];f.restype=ctypes.c_int;lb=f(*params.values());assert lb>=0,(sid,params,lb)
 arrays=r['input_args'];outs=r['output_args'];outtypes=[typ for typ,k in re.findall(r'\b(double|int)\s+(out\w+)\[\]',sig)];assert len(outtypes)==len(outs)
 contracts[sid]={'source_id':sid,'name':n,'source_version':row['source_version'],'parameters':params,'parameter_types':types,'array_inputs':arrays,'fields':[{'inHigh':'high','inLow':'low','inOpen':'open','inClose':'close','inVolume':'volume'}[a]for a in arrays],'outputs':outs,'output_types':outtypes,'lookback':lb,'container_bars':lb+1,'kind':'FINITE_WINDOW'if n in finite else'STRICT_PREFIX_STATE','source_C':r['C'],'source_yaml':r['yaml'],'source_default_tokens':r['default_tokens_exact_from_frozen_card'],'units':row['frozen_definition_readback']['input_units'],'formula':row['frozen_definition_readback']['exact_formula'],'original_local_gates':row['local_gates'],'plot_shift_not_availability_shift':True}
base=load(OLD/'contract.json');put('contract.json',{'version':'multi-field48.7','functions':contracts,'fixed_IDs':base['fixed_IDs'],'endpoint':base['endpoint'],'score_at':base['score_at'],'state_starts':base['state_starts'],'input':base['input'],'input_acceptance':base['input_acceptance'],'settings':base['settings'],'tolerance':{'atol':'1e-12','rtol':'1e-10','integer':'exact; eachoutputctypefixed, no tolerance','no_afterseeing_tuning':True},'basis':'samefixedsnapshot splitadjustedOHLCV; no nominal/totalreturnreplacement, not vintagePITproof','field_masks':{'open':897,'high':898,'low':900,'close':776,'volume':784},'actual_published_available':None,'MA_enum_actual_proof':proof,'new_source_body_reads':0,'effects':0,'full_source_families_complete':0,'controller_signoff':None});put('remaining66_dependency_register.json',{'parent':bind(OLD/'remaining114_registration_preparation_v1/dependency_registration_draft.json'),'records':[r for r in load(OLD/'remaining114_registration_preparation_v1/dependency_registration_draft.json')['records']if not r['source_id'].startswith('TALIB::')],'count':66,'not_silently_discarded':True,'no_new_fact_reads':True});print('compiled48 functions',len(deps),'dependencies',collections.Counter(c['kind']for c in contracts.values()))
