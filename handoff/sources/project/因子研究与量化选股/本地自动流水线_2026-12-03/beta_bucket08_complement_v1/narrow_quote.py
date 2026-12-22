"""Exact single-handle, single-projection Parquet source reader."""
from hashlib import sha256
import struct
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


def need(ok,reason):
    if not ok:
        raise ValueError(reason)


def read_quote(core, source, footer_pin, groups, columns, expected_bytes, event, old=None):
    """Yield one group at a time. Metadata bypasses Arrow I/O; chunks may open once only."""
    path=Path(source["path"])
    core.stat_pin(path,source)
    d=core.Meter()
    saved_cap=core.BODY_CAP
    core.BODY_CAP=expected_bytes

    class ReadOnce(core.SelectedPages):
        def read(self,n=-1):
            if n==0:
                return b""
            at=self.tell()
            result=super().read(n)
            hash_value=sha256(result).hexdigest()
            if old is not None:
                need(old.get((at,n))==hash_value,"old independent frozen compressed chunk hash mismatch")
            event(dict(phase="pages",group=self.rg,offset=at,bytes=len(result),sha256=hash_value))
            return result

    try:
        with ReadOnce(path,dict(source_pin=source,kind="NARROW_TYPED"),d) as raw:
            event(dict(phase="open",path=str(path),bytes=0))
            def probe(pos,n):
                raw.src.seek(pos)
                value=raw.src.read(n)
                digest=sha256(value).hexdigest()
                event(dict(phase="footer",offset=pos,bytes=len(value),sha256=digest))
                need(len(value)==n,"short footer read")
                if old is not None:
                    need(old.get((pos,n))==digest,"old independent frozen footer hash mismatch")
                return value
            start=footer_pin["start"]
            length=footer_pin["bytes"]
            need(source["bytes"]==start+length+8,"exact footer placement")
            head=probe(0,4);trailer=probe(source["bytes"]-8,8)
            need(head==b"PAR1" and struct.unpack("<I4s",trailer)==(length,b"PAR1"),"Parquet footer declaration")
            footer=probe(start,length)
            need(sha256(footer).hexdigest()==footer_pin["sha256"],"exact frozen footer")
            meta=pq.read_metadata(pa.BufferReader(head+footer+trailer))
            if "row_groups" in source:
                need(meta.num_row_groups==source["row_groups"] and meta.num_rows==source["rows"],"locked typed footer shape")
            schema=meta.schema.to_arrow_schema()
            for g in groups:
                rg=meta.row_group(g["rg"])
                cmap={rg.column(i).path_in_schema:rg.column(i) for i in range(rg.num_columns)}
                check={}
                for name in columns:
                    c=cmap[name]
                    offset=min(x for x in (c.dictionary_page_offset,c.data_page_offset) if x is not None and x>=4)
                    check[name]=[offset,offset+c.total_compressed_size]
                need(rg.num_rows==g["rows"] and check==g["chunks"] and set(check)==set(columns),
                     "all projected chunks match metadata before body")
            reader=pq.ParquetFile(pa.PythonFile(raw,mode="r"),metadata=meta,pre_buffer=False)
            for g in groups:
                raw.rg=g["rg"]
                raw.remaining={(l,h-l) for l,h in g["chunks"].values()}
                table=reader.read_row_group(raw.rg,columns=list(columns),use_threads=False).select(list(columns))
                need(not raw.remaining and table.num_rows==g["rows"] and table.schema==pa.schema(
                    [schema.field(f) for f in columns],metadata=table.schema.metadata),"exact group schema/count/read")
                yield g,table
            need(d.body==expected_bytes and len(d.pages)==len(groups)*len(columns),"all selected chunks read once")
        core.stat_pin(path,source)
    finally:
        core.BODY_CAP=saved_cap
