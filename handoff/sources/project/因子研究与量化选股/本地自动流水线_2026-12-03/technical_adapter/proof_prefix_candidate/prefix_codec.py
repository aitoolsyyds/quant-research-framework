"""A native-scoped, reversible replacement for the C140 evidence dictionary."""
from collections import Counter
from hashlib import sha256
import json

import pyarrow as pa

VERSION='PRICE_C140_EVIDENCE_PREFIX_V1'
HISTORIES=('first_range_branches','second_range_certificates')
ROW_SCHEMA=pa.schema([
    ('part',pa.uint16()),('ordinal',pa.uint32()),('base',pa.binary()),
    ('seed',pa.uint32()),
    *((n,pa.uint32()) for field in HISTORIES for n in (field,field+'_length')),
])
BOOK_SCHEMA=pa.schema([('kind',pa.string()),('value',pa.binary())])


def wire(obj):
    return json.dumps(obj,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()


def need(condition,error):
    if not condition:
        raise ValueError(error)


def evidence_sha(parts):
    h=sha256()
    for wires in parts:
        h.update(len(wires).to_bytes(8,'big'))
        for raw in wires:
            h.update(len(raw).to_bytes(8,'big'))
            h.update(raw)
    return h.hexdigest()


def encode(parts):
    rows=[]
    books=[]
    statistics=Counter()
    interned_seeds={}
    histories={field:[] for field in HISTORIES}
    for i,part in enumerate(parts):
        for j,raw in enumerate(part):
            obj=json.loads(raw)
            need(type(obj) is dict and wire(obj)==raw,'ORIGINAL_CANONICAL_EVIDENCE_REQUIRED')
            row=dict(part=i,ordinal=j,seed=None)
            if type(obj.get('seed_identity')) is dict:
                identity=wire(obj.pop('seed_identity'))
                if identity not in interned_seeds:
                    interned_seeds[identity]=len(books)
                    books.append(dict(kind='seed',value=identity))
                row['seed']=interned_seeds[identity]
                statistics['seed_refs']+=1
            cert=obj.get('certificate')
            for field in HISTORIES:
                row[field]=row[field+'_length']=None
                if type(cert) is dict and type(cert.get(field)) is list:
                    seq=tuple(wire(x) for x in cert.pop(field))
                    histories[field].append((seq,row))
                    statistics[field+'_logical_atoms']+=len(seq)
            row['base']=wire(obj)
            rows.append(row)
    for field, pending in histories.items():
        # Longer sequences own shorter exact prefixes. A fork owns its full data.
        families=[]
        for seq,row in sorted(pending,key=lambda x:-len(x[0])):
            match=next((i for full,i in families if full[:len(seq)]==seq),None)
            if match is None:
                match=len(books)
                families.append((seq,match))
                books.append(dict(kind=field,value=b'['+b','.join(seq)+b']'))
                statistics[field+'_stored_atoms']+=len(seq)
                statistics[field+'_sequences']+=1
            row[field]=match
            row[field+'_length']=len(seq)
            statistics[field+'_refs']+=1
    statistics['seed_objects']=len(interned_seeds)
    return pa.Table.from_pylist(rows,schema=ROW_SCHEMA),pa.Table.from_pylist(books,schema=BOOK_SCHEMA),dict(statistics)


def decode(row_table,book_table,part_sizes,expected_sha):
    need(row_table.schema.equals(ROW_SCHEMA) and book_table.schema.equals(BOOK_SCHEMA),'PREFIX_TABLE_SCHEMA')
    parts=[[] for _ in part_sizes]
    book=book_table.to_pylist()
    values=[]
    for entry in book:
        kind=entry['kind']
        value=json.loads(entry['value'])
        need(((kind=='seed' and type(value) is dict) or (kind in HISTORIES and type(value) is list))
             and wire(value)==entry['value'],'PREFIX_BOOK_KIND_AND_CANONICAL')
        values.append((kind,value))
    refs=set()

    def read(index,kind):
        need(type(index) is int and 0<=index<len(values) and values[index][0]==kind,'PREFIX_TYPED_REFERENCE')
        refs.add(index)
        return values[index][1]

    expected_positions=((i,j) for i,n in enumerate(part_sizes) for j in range(n))
    need(row_table.num_rows==sum(part_sizes),'PREFIX_EVIDENCE_ROW_COUNT')
    for r,pos in zip(row_table.to_pylist(),expected_positions,strict=True):
        need((r['part'],r['ordinal'])==pos,'PREFIX_OWNED_DICTIONARY_ORDER')
        obj=json.loads(r['base'])
        need(type(obj) is dict and wire(obj)==r['base'],'PREFIX_CANONICAL_BASE')
        if r['seed'] is not None:
            need('seed_identity' not in obj,'PREFIX_SEED_COLLISION')
            obj['seed_identity']=read(r['seed'],'seed')
        for field in HISTORIES:
            ref,length=r[field],r[field+'_length']
            need((ref is None)==(length is None),'PREFIX_REFERENCE_LENGTH_PRESENCE')
            if ref is not None:
                cert=obj.get('certificate')
                full=read(ref,field)
                need(type(cert) is dict and field not in cert and 0<=length<=len(full),'PREFIX_END_OR_COLLISION')
                cert[field]=full[:length]
        parts[pos[0]].append(wire(obj))
    need(len(refs)==len(values),'PREFIX_UNREFERENCED_BOOK_ENTRY')
    need(evidence_sha(parts)==expected_sha,'ORIGINAL_EVIDENCE_BYTES_CHANGED')
    return parts
