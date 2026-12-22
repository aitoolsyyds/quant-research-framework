from pathlib import Path
import ctypes,json
H=Path(__file__).resolve().parent;C=json.loads((H/'contract.json').read_text())['functions'];LIB=ctypes.CDLL(str(H/'source_reference.dylib'))
def call(sid,x):
 c=C[sid];n=len(x);a=(ctypes.c_double*n)(*x);otype=ctypes.c_int if c.get('output_integer')else ctypes.c_double;outs=[(otype*n)()for _ in c['outputs']];b=ctypes.c_int();cnt=ctypes.c_int();fn=getattr(LIB,c['name']);fn.argtypes=[ctypes.c_int,ctypes.c_int,ctypes.POINTER(ctypes.c_double)]+[ctypes.c_double if typ=='double'else ctypes.c_int for typ,key in c['parameter_types']]+[ctypes.POINTER(ctypes.c_int)]*2+[ctypes.POINTER(otype)]*len(outs);fn.restype=ctypes.c_int;ret=fn(0,n-1,a,*c['parameters'].values(),ctypes.byref(b),ctypes.byref(cnt),*outs);assert ret==0;return b.value,[[out[i]for out in outs]for i in range(cnt.value)]
