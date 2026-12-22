from pathlib import Path
import ctypes,json
H=Path(__file__).resolve().parent;C=json.loads((H/'contract.json').read_text())['functions'];LIB=ctypes.CDLL(str(H/'source_reference.dylib'))
def call(sid,columns,parameters=None):
 c=C[sid];params=parameters or c['parameters'];n=len(columns[c['fields'][0]]);arrays=[(ctypes.c_double*n)(*columns[f])for f in c['fields']];outtype=ctypes.c_int if c['output_integer']else ctypes.c_double;out=[(outtype*n)()for _ in c['outputs']];b=ctypes.c_int();cnt=ctypes.c_int();fn=getattr(LIB,c['name']);paramtypes=[ctypes.c_double if 'Annualization'in p else ctypes.c_int for p in params];fn.argtypes=[ctypes.c_int,ctypes.c_int]+[ctypes.POINTER(ctypes.c_double)]*len(arrays)+paramtypes+[ctypes.POINTER(ctypes.c_int)]*2+[ctypes.POINTER(outtype)]*len(out);fn.restype=ctypes.c_int;ret=fn(0,n-1,*arrays,*params.values(),ctypes.byref(b),ctypes.byref(cnt),*out)
 if ret:raise RuntimeError('private source returned '+str(ret))
 return b.value,{name:list(a[:cnt.value])for name,a in zip(c['outputs'],out)}
