from pathlib import Path
import ctypes,json
H=Path(__file__).resolve().parent;C=json.loads((H/'contract.json').read_text())['functions'];LIB=ctypes.CDLL(str(H/'source_reference.dylib'))
def call(sid,cols):
 c=C[sid];size=len(cols['open']);arr=[(ctypes.c_double*size)(*cols[f])for f in ['open','high','low','close']];out=(ctypes.c_int*size)();b=ctypes.c_int();n=ctypes.c_int();fn=getattr(LIB,c['name']);fn.argtypes=[ctypes.c_int,ctypes.c_int]+[ctypes.POINTER(ctypes.c_double)]*4+[ctypes.c_double]*len(c['parameters'])+[ctypes.POINTER(ctypes.c_int)]*3;fn.restype=ctypes.c_int;r=fn(0,size-1,*arr,*c['parameters'].values(),ctypes.byref(b),ctypes.byref(n),out);assert r==0;return b.value,list(out[:n.value])
