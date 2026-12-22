from pathlib import Path
import ctypes
H=Path(__file__).resolve().parent
lib=ctypes.CDLL(str(H/'pinned_reference.dylib'))
for name in ['mom','roc']:
 f=getattr(lib,name);f.argtypes=[ctypes.c_int,ctypes.c_int,ctypes.POINTER(ctypes.c_double),ctypes.c_int,ctypes.POINTER(ctypes.c_int),ctypes.POINTER(ctypes.c_int),ctypes.POINTER(ctypes.c_double)];f.restype=ctypes.c_int

def native(source_id,values,period):
 a=(ctypes.c_double*max(1,len(values)))(*values);out=(ctypes.c_double*max(1,len(values)))();begin=ctypes.c_int();count=ctypes.c_int();code=getattr(lib,'mom'if source_id=='TALIB::MOM'else'roc')(0,len(values)-1,a,period,ctypes.byref(begin),ctypes.byref(count),out)
 if code!=0:raise RuntimeError('native source status')
 return begin.value,[out[i]for i in range(count.value)]
