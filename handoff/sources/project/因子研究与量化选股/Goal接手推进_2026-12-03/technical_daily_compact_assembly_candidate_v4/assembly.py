"""Per-day original encoding/Book.pack, remap local dictionary IDs, original4day publication."""
from pathlib import Path
from hashlib import sha256
import gzip,json,os,stat
import pyarrow as pa
import pyarrow.compute as pc

# facts refs point to row ordinals, never shared asset content IDs.
DICTIONARIES={'contract':'contract','clock':'clock','evidence':'evidence_refs','envelope':'envelope','path':'path_refs'}
class CompactDays:
    def __init__(self,codec,book,window,spool):
        self.codec=codec;self.book=book;self.window=window;self.spool=Path(spool);self.spool.mkdir(exist_ok=False)
        self.parts={};self.keys=set();self.spool_refs={};st=self.spool.stat();self.spool_identity=(st.st_dev,st.st_ino);self.canonical=None
    def add(self,rows):
        c=self.codec;c.need(rows,'NONEMPTY_DAY')
        rows.sort(key=lambda r:tuple(r[k] for k in c.KEY))
        days={r['period_id'] for r in rows};c.need(len(days)==1,'ONE_DAY_ONLY');day=next(iter(days));c.need(day not in self.parts,'UNIQUE_DAY')
        keys={tuple(r[k] for k in c.KEY) for r in rows};c.need(len(keys)==len(rows) and not keys.intersection(self.keys),'EXACT_DISJOINT_DAY_KEYS')
        self.keys.update(keys)
        # Streaming canonical spool preserves exact ascending-key original block hash.
        # Retain no Python result/line after this call; failed spools remain evidence.
        with (self.spool/(day+'.jsonl.gz')).open('xb') as stream:
            with gzip.GzipFile(fileobj=stream,mode='wb',mtime=0) as z:
                for row in rows:z.write(c.fiscal.line(row))
        data=(self.spool/(day+'.jsonl.gz')).read_bytes();self.spool_refs[day+'.jsonl.gz']=(len(data),sha256(data).hexdigest());del data
        tables,day_hash=c.encode(rows,self.window)
        compact=self.book.pack(tables)
        self.parts[day]=compact
        return dict(day=day,keys=len(rows),day_canonical=day_hash)
    def finish(self):
        c=self.codec;c.need(1<=len(self.parts)<=4,'ORIGINAL_BLOCK_DAY_BOUND')
        offsets={name:0 for name in DICTIONARIES};merged={};shared_ids=set();canonical=sha256()
        for day,tables in sorted(self.parts.items()):
            facts=tables['facts']
            for name,target in DICTIONARIES.items():
                n=tables[target].num_rows;arr=facts[name]
                if n:
                    for bound in [pc.min(arr).as_py(),pc.max(arr).as_py()]:
                        c.need(bound is None or 0<=bound<n,'LOCAL_DICTIONARY_REF_BOUND')
                else:c.need(arr.null_count==len(arr),'EMPTY_DICTIONARY_NULL_REFS_ONLY')
                c.need(offsets[name]+n<1<<32,'UINT32_DICTIONARY_BOUND')
                shifted=pc.add_checked(arr,pa.scalar(offsets[name],type=pa.uint32()))
                facts=facts.set_column(facts.schema.get_field_index(name),facts.schema.field(name),shifted)
                offsets[name]+=n
            tables=tables|dict(facts=facts)
            ids=tables['shared']['id'].to_pylist();c.need(len(ids)==len(set(ids)) and not shared_ids.intersection(ids),'SHARED_CONTENT_IDS_UNIQUE_ACROSS_DAYS');shared_ids.update(ids)
            for name,table in tables.items():
                if name in merged:c.need(table.schema.equals(merged[name][0].schema,check_metadata=True),'EXACT_DAILY_SCHEMA_METADATA')
                merged.setdefault(name,[]).append(table)
            with gzip.open(self.spool/(day+'.jsonl.gz'),'rb') as z:
                for line in z:canonical.update(line)
        result={name:pa.concat_tables(parts) for name,parts in merged.items()}
        c.need(result['facts'].num_rows==len(self.keys),'MERGED_EXACT_KEY_COUNT')
        self.parts={}
        self.canonical=canonical.hexdigest()
        return result,self.canonical,self.keys

    def cleanup_published(self,folder,commit,verified_keys,verified_states):
        """Only newly created own spool, after successful full readback+published COMMIT."""
        c=self.codec;folder=Path(folder)
        c.need(self.canonical is not None and verified_keys==self.keys and verified_states==commit['states'] and commit['canonical']==self.canonical,'SUCCESSFUL_FULL_READBACK_REQUIRED_FOR_CLEANUP')
        c.need((folder/'COMMIT.json').is_file() and json.loads((folder/'COMMIT.json').read_bytes())==commit,'ACTUAL_PUBLISHED_COMMIT_REQUIRED')
        st=self.spool.lstat();c.need(stat.S_ISDIR(st.st_mode) and (st.st_dev,st.st_ino)==self.spool_identity and not self.spool.is_symlink(),'OWN_CREATED_SPOOL_IDENTITY')
        c.need(set(p.name for p in self.spool.iterdir())==set(self.spool_refs),'EXACT_OWN_SPOOL_MEMBERS_NO_EXTRA')
        total=0
        # Verify all allowlisted bytes before deleting even the first own file.
        for name,expected in self.spool_refs.items():
            path=self.spool/name;c.need(not path.is_symlink() and path.is_file(),'OWN_REGULAR_SPOOL_FILE');data=path.read_bytes();c.need((len(data),sha256(data).hexdigest())==expected,'SPOOL_BYTES_DRIFT');total+=len(data)
        for name in self.spool_refs:(self.spool/name).unlink()
        self.spool.rmdir()
        return dict(removed_spool=str(self.spool),removed_files=len(self.spool_refs),removed_bytes=total,after_full_readback_and_published_commit=True)
