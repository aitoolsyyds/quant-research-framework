"""Opt-in candidate for A92's native reader. The production launcher is unchanged."""
from collections import OrderedDict
from pathlib import Path

from thinrunner import CAP, PreparedCache, expiry, need, pa, stat


class PreparedFrameLRU(PreparedCache):
    def __init__(self,*args,frame_cache_bytes,frame_cache_entries=1024,**kwargs):
        super().__init__(*args,**kwargs)
        need(type(frame_cache_bytes) is int and 0<=frame_cache_bytes<=64*2**20 and
             type(frame_cache_entries) is int and 0<frame_cache_entries<=4096,'EXACT_FRAME_CACHE_CAPS')
        self.frame_cache_bytes=frame_cache_bytes
        self.frame_cache_entries=frame_cache_entries
        self.frames=OrderedDict()
        self.retained_bytes=0
        self.peak_retained_bytes=0
        self.frame_requests=[]
        self.evictions=0

    def _lookup(self,key,identity):
        entry=self.frames.get(key)
        if entry is not None:
            stored_identity,part,size=entry
            need(stored_identity==identity,'VERIFIED_FRAME_IDENTITY_CHANGED')
            self.frames.move_to_end(key)
            return part
        return None

    def _retain(self,key,identity,part):
        size=part.get_total_buffer_size()
        if self.frame_cache_bytes==0 or size>self.frame_cache_bytes:
            return
        while self.retained_bytes+size>self.frame_cache_bytes or len(self.frames)>=self.frame_cache_entries:
            _,(_,_,old_size)=self.frames.popitem(last=False)
            self.retained_bytes-=old_size
            self.evictions+=1
        self.frames[key]=(identity,part,size)
        self.retained_bytes+=size
        self.peak_retained_bytes=max(self.retained_bytes,self.peak_retained_bytes)

    def close(self):
        self.frames.clear()
        self.retained_bytes=0
        super().close()

    def _read_verified_frame(self,path,before,g,ref,n):
        handle,footer_bytes=self.owned_file(path,before)
        meter=handle['meter']
        actual=handle['metadata'].row_group(g)
        ranges=[self.c.chunk(actual,k,i,handle['footer'])[:2] for i,k in enumerate(self.schema.names)]
        meter.enable_body(ranges)
        prev=meter.counts['body']
        part=handle['file'].read_row_group(g,use_threads=False)
        body_bytes=meter.counts['body']-prev
        need(body_bytes==sum(b-a for a,b in ranges),'NATIVE_LOCAL_COLUMN_BYTES')
        self.encoded_bytes+=body_bytes
        need(stat(path)==before and part.schema.equals(self.schema,check_metadata=True) and len(part)==ref['rows']
             and self.p.exact_hash(part)==ref['hash'],'EXACT_OWNED_NATIVE_ARROWS')
        need(set(part['native_security_id'].to_pylist())=={n},'UNRELATED_NATIVE_IN_OWNED_GROUP')
        self.rows_read+=len(part)
        self.cache_decode_bytes+=part.nbytes
        return part,body_bytes,footer_bytes

    def native(self,n,cap):
        clips=[]
        refs=self.index['observations'].get(str(n),{'windows':[]})['windows']
        need(len(refs)==len({(r['path'],r['cache_row_group']) for r in refs}),'REPEATED_NATIVE_RG_INDEX')
        for ref in refs:
            if ref['day_start']>cap:
                continue
            path=Path(ref['path'])
            binding=self.wanted.get(str(path))
            need(binding is not None and path.is_relative_to(self.owned_root) and path.resolve()==path,'OWNED_ONLY_NATIVE_READ')
            before=stat(path)
            need(before[2]==binding['bytes'] and ref['part_sha256']==binding['sha256'],'OWNED_PART_IDENTITY')
            g=ref['cache_row_group']
            key=(path,g)
            identity=(before,binding['sha256'],ref['hash'],ref['rows'],n)
            part=self._lookup(key,identity)
            hit=part is not None
            body_bytes=footer_bytes=0
            if not hit:
                part,body_bytes,footer_bytes=self._read_verified_frame(path,before,g,ref,n)
                self._retain(key,identity,part)
            clipped=part.filter(expiry(part['date'],cap))
            event=dict(path=str(path),cache_rg=g,observed_rows=len(part),
                       selected_rows=len(clipped),excluded_after_native_cap=len(part)-len(clipped),
                       bytes_arrow=part.nbytes,encoded_body_bytes=body_bytes,footer_bytes=footer_bytes,
                       logical_hash=ref['hash'])
            if not hit:
                self.cache_physical_events.append(event)
            self.frame_requests.append(dict(event,cache_hit=hit))
            need(self.cache_decode_bytes+self.encoded_bytes<=CAP['encoded_plus_arrow'],'OWNED_NATIVE_ARROW_DECODE_BUDGET')
            clips.append(clipped)
        t=pa.concat_tables(clips).sort_by([('date','ascending')]) if clips else pa.Table.from_batches([],schema=self.schema)
        need(len(t)<=7400 and len(set(t['date'].to_pylist()))==len(t),'UNIQUE_DATED_NATIVE_HISTORY')
        return t.select(self.p.SCHEMA.names)
