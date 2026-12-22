from pathlib import Path
import ctypes,json
H=Path(__file__).resolve().parent;C=json.loads((H/'contract.json').read_text())['functions'];LIB=ctypes.CDLL(str(H/'source_reference.dylib'))
def call(sid,columns):
 c=C[sid];n=len(columns[c['fields'][0]]);assert all(len(columns[f])==n for f in c['fields']);args=[(ctypes.c_double*n)(*columns[f])for f in c['fields']];types=[ctypes.c_int if t=='int'else ctypes.c_double for t in c['output_types']];outs=[(t*n)()for t in types];b=ctypes.c_int();cnt=ctypes.c_int();fn=getattr(LIB,c['name']);fn.argtypes=[ctypes.c_int,ctypes.c_int]+[ctypes.POINTER(ctypes.c_double)]*len(args)+[ctypes.c_double if t=='double'else ctypes.c_int for t,k in c['parameter_types']]+[ctypes.POINTER(ctypes.c_int)]*2+[ctypes.POINTER(t)for t in types];fn.restype=ctypes.c_int;ret=fn(0,n-1,*args,*c['parameters'].values(),ctypes.byref(b),ctypes.byref(cnt),*outs);assert ret==0,(sid,ret);return b.value,[[out[i]for out in outs]for i in range(cnt.value)]
