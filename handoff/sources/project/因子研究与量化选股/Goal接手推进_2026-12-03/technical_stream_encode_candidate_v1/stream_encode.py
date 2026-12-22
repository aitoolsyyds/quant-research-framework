"""Only consume a closed validated output list; original encode/Book mathematics unchanged."""
from pathlib import Path
from hashlib import sha256
import gzip,json

def pin(path):
 path=Path(path);h=sha256();size=0
 with path.open('rb')as stream:
  for block in iter(lambda:stream.read(1<<20),b''):size+=len(block);h.update(block)
 return dict(path=str(path),bytes=size,sha256=h.hexdigest())

def closure(ref,expected):
 path=Path(ref['path']);assert pin(path)==ref,'SPOOL_BYTES_PIN'
 h=sha256();lines=0;size=0;last=b''
 with gzip.open(path,'rb')as stream:
  for block in iter(lambda:stream.read(1<<20),b''):
   h.update(block);lines+=block.count(b'\n');size+=len(block);last=block[-1:]
 assert lines==expected['rows'] and size==expected['uncompressed_bytes'] and h.hexdigest()==expected['canonical'] and last==b'\n','COMPLETE_ORIGINAL_CANONICAL_CLOSURE'
 return path

def records(c,path,expected,keys):
 previous=None;seen=set();digest=sha256();size=0
 with gzip.open(path,'rb')as stream:
  for line in stream:
   row=json.loads(line);key=tuple(row[k]for k in c.KEY)
   assert previous is None or previous<key,'SPOOL_SORTED_KEYS';previous=key
   assert key in keys and key not in seen,'SPOOL_EXACT_KEYS';seen.add(key)
   assert c.fiscal.line(row)==line,'SPOOL_CANONICAL_TYPES_AND_FIELDS'
   digest.update(line);size+=len(line)
   yield row
 assert seen==keys and len(seen)==expected['rows'] and size==expected['uncompressed_bytes'] and digest.hexdigest()==expected['canonical'],'SPOOL_COMPLETE_AFTER_CONSUMPTION'

def consume_encode(c,rows,window,ref,expected,observe=lambda stage,rows:None):
 # Every future caller must already have original core/grid validation and key binding.
 assert type(rows)is list and len(rows)==expected['rows'] and rows,'EXACT_OWN_CONSUMED_OUTPUT_LIST'
 keys={tuple(row[k]for k in c.KEY)for row in rows};assert len(keys)==len(rows),'ORIGINAL_UNIQUE_KEYS'
 path=closure(ref,expected)  # CRC/full bytes canonical before dropping any list reference.
 observe('before_clear_consumed_output_list',rows)
 rows.clear()  # Drop only this list's references. Never mutate rows, pool or caches.
 observe('after_clear_consumed_output_list',rows)
 tables,canonical=c.encode(records(c,path,expected,keys),window)
 assert canonical==expected['canonical'] and pin(path)==ref,'ORIGINAL_ENCODE_CANONICAL_AND_SOURCE_UNCHANGED'
 return tables,canonical,keys


def daily_class(original):
 class StreamDays(original):
  def add(self,rows):
   c=self.codec;c.need(rows,'NONEMPTY_DAY');rows.sort(key=lambda r:tuple(r[k]for k in c.KEY));n=len(rows)
   days={r['period_id']for r in rows};c.need(len(days)==1,'ONE_DAY_ONLY');day=next(iter(days));c.need(day not in self.parts,'UNIQUE_DAY')
   keys={tuple(r[k]for k in c.KEY)for r in rows};c.need(len(keys)==n and not keys.intersection(self.keys),'EXACT_DISJOINT_DAY_KEYS');self.keys.update(keys)
   path=self.spool/(day+'.jsonl.gz');h=sha256();size=0
   with path.open('xb')as stream:
    with gzip.GzipFile(fileobj=stream,mode='wb',mtime=0)as z:
     for row in rows:
      line=c.fiscal.line(row);z.write(line);h.update(line);size+=len(line)
   del row,line  # No last-row alias survives the closed-spool boundary.
   ref=pin(path);self.spool_refs[path.name]=(ref['bytes'],ref['sha256']);expected=dict(rows=n,uncompressed_bytes=size,canonical=h.hexdigest())
   tables,day_hash,_=consume_encode(c,rows,self.window,ref,expected)
   compact=self.book.pack(tables);self.parts[day]=compact
   return dict(day=day,keys=n,day_canonical=day_hash,consumed_output_list=True)
 return StreamDays
