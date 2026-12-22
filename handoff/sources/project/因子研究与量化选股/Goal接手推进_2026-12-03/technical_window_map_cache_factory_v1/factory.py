"""Pure factory only: no benchmark/source IO, factor execution or global codec mutation.
4MiB bounds retained-entry estimates only, never total incremental RSS.
"""
from types import MappingProxyType
from collections import OrderedDict
import sys
def weight(x):
 return sys.getsizeof(x)+(sum(weight(v)for v in x)if type(x)is tuple else 0)

def make_window_class(codec):
 class CachedWindow(codec.Window):
  MAX_BYTES=4<<20;MAX_ITEMS=128
  def __setattr__(self,name,value):
   if getattr(self,'_sealed',False)and name in['coordinates','ids','_sealed']:raise TypeError('IMMUTABLE_NATIVE_COORDINATES')
   object.__setattr__(self,name,value)
  def __delattr__(self,name):
   if getattr(self,'_sealed',False)and name in ['coordinates','ids','_sealed']:raise TypeError('IMMUTABLE_NATIVE_COORDINATES')
   object.__delattr__(self,name)
  def __init__(self,table):
   super().__init__(table);self.coordinates=tuple(MappingProxyType(x)for x in self.coordinates);self.ids=MappingProxyType(self.ids);self.cache=OrderedDict();self.cache_bytes=0;self.max_cache_bytes=0;self.stats={};self._sealed=True
  def count(self,key,n=1):self.stats[key]=self.stats.get(key,0)+n
  def retain(self,key,value):
   size=weight(key)+weight(value)+256
   if size>self.MAX_BYTES:return
   while self.cache and(len(self.cache)>=self.MAX_ITEMS or self.cache_bytes+size>self.MAX_BYTES):
    _,(_,removed)=self.cache.popitem(last=False);self.cache_bytes-=removed;self.count('evictions')
   self.cache[key]=(value,size);self.cache_bytes+=size;self.max_cache_bytes=max(self.max_cache_bytes,self.cache_bytes)
  def spans(self,sid,locators):
   locators=tuple(locators);self.count('spans_calls');self.count('spans_atoms',len(locators))
   if type(sid)is not str:return super().spans(sid,locators)
   key=('S',sid,locators)
   if key in self.cache:
    self.cache.move_to_end(key);self.count('spans_hits');self.count('spans_atoms_not_rebuilt',len(locators));return self.cache[key][0]
   result=super().spans(sid,locators);self.count('spans_misses');self.retain(key,result);return result
  def expand(self,sid,starts,lengths):
   starts=tuple(starts);lengths=tuple(lengths);self.count('expand_calls')
   # Original strict span bounds/types run on EVERY call, including cache hit.
   for start,length in zip(starts,lengths,strict=True):codec.need(type(start)is type(length)is int and 0<=start<start+length<=len(self.coordinates),'EXACT_ORDERED_SPAN_BOUND')
   self.count('expand_atoms',sum(lengths))
   if type(sid)is not str:return super().expand(sid,starts,lengths)
   key=('E',sid,starts,lengths)
   if key in self.cache:
    self.cache.move_to_end(key);self.count('expand_hits');self.count('expand_atoms_not_rebuilt',sum(lengths));return list(self.cache[key][0])
   result=super().expand(sid,starts,lengths);self.count('expand_misses');self.retain(key,tuple(result));return result
 return CachedWindow

class CodecProxy:
 """Read-through private codec view with one private Window class."""
 def __init__(self,original):
  self._original=original;self.Window=make_window_class(original)
 def __getattr__(self,name):return getattr(self._original,name)
