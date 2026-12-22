"""Lossless canonical locator sets without materializing repeated full lists."""
import ast
import base64
from collections.abc import Iterable
from dataclasses import dataclass
import zlib

from runtime import digest, require

LAYOUT='LOCATOR_DICTIONARY_INTERNED_BITSETS_V2'


@dataclass(frozen=True)
class Token:
    mask: int


class LocatorSets:
    def __init__(self):
        self.ids={}
        self.unique={0:Token(0)}

    def capture(self, values: Iterable[str]):
        # The original call sorts a set of locators by Python Unicode ordering.
        # Only that call is bound to this collector; the mathematical routines
        # and other sorts retain the original globals.
        b=bytearray((len(self.ids)+7)//8)
        for value in values:
            require(type(value) is str,'LOCATOR_TEXT_CONTRACT')
            i=self.ids.get(value)
            if i is None:
                i=len(self.ids)
                self.ids[value]=i
            if i//8>=len(b):
                b.append(0)
            b[i//8]|=1<<(i%8)
        n=int.from_bytes(b,'little')
        token=self.unique.get(n)
        if token is None:
            token=Token(n)
            self.unique[n]=token
        return token

    def freeze(self, rows):
        ids={}
        wire=[]
        bitsets=[]
        for row in rows:
            token=row['input_locators']
            require(isinstance(token,Token) or token==[],'CANONICAL_LOCATOR_INTERCEPTION')
            mask=token.mask if isinstance(token,Token) else 0
            if mask not in ids:
                ids[mask]=len(bitsets)
                b=mask.to_bytes((mask.bit_length()+7)//8,'little')
                bitsets.append(base64.b64encode(zlib.compress(b)).decode('ascii'))
            modeled=dict(row)
            del modeled['input_locators']
            modeled['locator_set_id']=ids[mask]
            wire.append(modeled)
        return dict(layout=LAYOUT,locators=list(self.ids),sets=bitsets,rows=wire)


def verify_capture_site(raw,expected):
    require(digest(raw)==expected,'FROZEN_C68_ORCHESTRATOR_PIN')
    cls=next(n for n in ast.parse(raw).body if isinstance(n,ast.ClassDef) and n.name=='Prepared')
    fn=next(n for n in cls.body if isinstance(n,ast.FunctionDef) and n.name=='_historical')
    sites=[c for c in ast.walk(fn) if isinstance(c,ast.Call) and isinstance(c.func,ast.Name) and c.func.id=='sorted']
    allowed=[k.value for n in ast.walk(fn) if isinstance(n,ast.Call)
             for k in n.keywords if k.arg=='input_locators' and isinstance(k.value,ast.Call)
             and isinstance(k.value.func,ast.Name) and k.value.func.id=='sorted']
    require(len(sites)==1 and sites==allowed,'EXACT_C68_LOCATOR_SORT_SITE')


class LocatorReader:
    def __init__(self,doc):
        require(doc['layout']==LAYOUT and len(doc['locators'])==len(set(doc['locators']))
                and all(type(s) is str for s in doc['locators']),'EXACT_LOCATOR_DICTIONARY')
        self.names=doc['locators']
        self.masks=[]
        width=(len(self.names)+7)//8
        for s in doc['sets']:
            z=zlib.decompressobj()
            data=z.decompress(base64.b64decode(s,validate=True),width+1)
            require(z.eof and not z.unused_data and not z.unconsumed_tail
                    and len(data)<=width,'BOUNDED_LOCATOR_SET_DECODE')
            bit=int.from_bytes(data,'little')
            require(bit.bit_length()<=len(self.names),'LOCATOR_SET_OUTSIDE_DICTIONARY')
            self.masks.append(bit)
        require(len(set(self.masks))==len(self.masks),'DUPLICATE_INTERNED_SET')

    def index(self,row):
        i=row['locator_set_id']
        require(type(i) is int and 0<=i<len(self.masks),'LOCATOR_SET_INDEX')
        return i

    def expanded(self,row):
        mask=self.masks[self.index(row)]
        bits=mask.to_bytes((len(self.names)+7)//8,'little')
        return sorted(s for i,s in enumerate(self.names) if bits[i//8]&(1<<(i%8)))
