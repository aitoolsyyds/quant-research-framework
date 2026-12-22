from pathlib import Path
import ctypes
H=Path(__file__).resolve().parent;lib=ctypes.CDLL(str(H/'source_reference.dylib'))
def call(name,values,p):
 param=[int(p['optInTimePeriod'])];types=[ctypes.c_int]
 if name in ['VAR','STDDEV']:param.append(float(p['optInNbDev']));types.append(ctypes.c_double)
 if name=='PERCENTILE':param.append(float(p['optInPercentile']));types.append(ctypes.c_double)
 fn=getattr(lib,name.lower());fn.argtypes=[ctypes.c_int,ctypes.c_int,ctypes.POINTER(ctypes.c_double),*types,ctypes.POINTER(ctypes.c_int),ctypes.POINTER(ctypes.c_int),ctypes.POINTER(ctypes.c_double)];fn.restype=ctypes.c_int
 array=(ctypes.c_double*max(1,len(values)))(*values);out=(ctypes.c_double*max(1,len(values)))();start=ctypes.c_int();count=ctypes.c_int();ret=fn(0,len(values)-1,array,*param,ctypes.byref(start),ctypes.byref(count),out)
 if ret!=0:raise RuntimeError('pinned source nonzero status')
 return start.value,[out[i]for i in range(count.value)]
