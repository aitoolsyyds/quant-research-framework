"""The frozen compact format with serialized asset retention."""
from collections import OrderedDict
import json

from compact import Book, identity, need


class WireBook(Book):
    """Store canonical bytes for all assets and decode at most four recent ones."""
    CACHE_WIRE_LIMIT = 1 << 20
    CACHE_ITEMS_LIMIT = 4

    def __init__(self,codec):
        super().__init__(codec)
        self.recent = OrderedDict()
        self.recent_bytes = 0

    def add(self,kind,value):
        raw=self.codec.wire(value)
        ref=identity(kind,raw)
        if ref not in self.items:
            self.items[ref]=(kind,raw)
            self.pending.append(dict(id=ref,kind=kind,wire=raw))
            if type(value) is list:
                self.groups.setdefault((kind,self.stamp(kind,value)),[]).append(ref)
        return ref

    def get(self,ref,kind):
        need(ref in self.items and self.items[ref][0]==kind,"TYPED_NATIVE_ASSET_REFERENCE")
        if ref in self.recent:
            self.recent.move_to_end(ref)
            return self.recent[ref][0]
        raw=self.items[ref][1]
        value=json.loads(raw)
        if len(raw)<=self.CACHE_WIRE_LIMIT:
            while self.recent and (len(self.recent)==self.CACHE_ITEMS_LIMIT or
                                    self.recent_bytes+len(raw)>self.CACHE_WIRE_LIMIT):
                _,(_,size)=self.recent.popitem(last=False)
                self.recent_bytes-=size
            self.recent[ref]=(value,len(raw))
            self.recent_bytes+=len(raw)
        return value

    def prefix(self,kind,seq):
        raw=self.codec.wire(seq)
        exact=identity(kind,raw)
        if exact in self.items:
            return [exact,len(seq),None]
        refs=self.groups.get((kind,self.stamp(kind,seq)),[])[-32:]
        for ref in reversed(refs):
            full=self.get(ref,kind)
            n=len(seq)
            if not n<=len(full):
                continue
            if self.codec.wire(full[:n])==raw:
                return [ref,n,None]
            if (kind=="path" and n and full[n-1][0]==seq[-1][0]
                    and full[n-1][1]>seq[-1][1] and full[:n-1]==seq[:-1]):
                return [ref,n,seq[-1][1]]
        return [self.add(kind,seq),len(seq),None]
