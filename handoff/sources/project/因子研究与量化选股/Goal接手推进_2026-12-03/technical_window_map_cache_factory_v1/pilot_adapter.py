"""Pure private facades: original annual/math/codecs never monkeypatched globally."""
from types import FunctionType
from factory import CodecProxy
class BaseProxy:
 def __init__(self,base):self.original=base
 def __getattr__(self,n):return getattr(self.original,n)
 def runtime(self,req):
  batch,codec,rt,frame=self.original.runtime(req);return batch,CodecProxy(codec),rt,frame
class ProducerProxy:
 def __init__(self,original):self.original=original
 def __getattr__(self,n):return getattr(self.original,n)
 def frozen_base(self):return BaseProxy(self.original.frozen_base())
class AnnualProxy:
 def __init__(self,original):self.original=original;self.Book=original.Book
 def __getattr__(self,n):return getattr(self.original,n)
 def run(self,*args,**kwargs):
  f=self.original.run;fn=FunctionType(f.__code__,f.__globals__|dict(PRODUCER=ProducerProxy(self.original.PRODUCER),Book=self.Book),f.__name__,f.__defaults__,f.__closure__);fn.__kwdefaults__=f.__kwdefaults__.copy()if f.__kwdefaults__ else None;return fn(*args,**kwargs)
def bind_adapter(adapter):
 original=adapter.basis
 def basis(native):
  annual,*rest=original(native);return(AnnualProxy(annual),*rest)
 adapter.basis=basis # Only the newly loaded private boundadapter instance.
 return adapter
