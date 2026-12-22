"""One bounded continuation of the exact frozen real annual task."""
from hashlib import sha256
import json
import os
from pathlib import Path
import resource
import sys

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
ANNUAL = ROOT/"technical_adapter/price265_full_native_adapter_v1"
sys.path.insert(0,str(ANNUAL))
import entry

RESULT = "BOUNDARY_RESULT.json"


def emit(path,data):
    with path.open("x") as f:
        json.dump(data,f,ensure_ascii=False,sort_keys=True)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())


def pins(folder):
    return {p.parent.name:sha256(p.read_bytes()).hexdigest() for p in folder.glob("block_*/COMMIT.json")}


def measure_book(book):
    return dict(items=len(book.items), prefix_groups=len(book.groups),
        json_wire_bytes=sum(len(book.codec.wire(value)) for _,value in book.items.values()))


def main():
    max_new = int(sys.argv[1])
    assert 1 <= max_new <= 12
    assert len(sys.argv)==7 and sys.argv[2:4]==["compute","capacity"]
    original = entry.run
    annual_module = sys.modules[original.__module__]
    Book = annual_module.Book
    evidence = []
    attempt = Path(os.environ["PIPELINE_RECEIPT"]).parent

    class MeasuredBook(Book):
        def __init__(self,codec):
            super().__init__(codec)
            evidence.append(self)

    def bounded(req,out,**kwargs):
        folder=out/"122988"
        before=pins(folder)
        assert 20 <= len(before) < 63 and (folder/"source_frame/BOUNDARY.json").is_file()
        allowed=[r["path"] for r in req["parts"]]
        permitted=set(allowed)
        def close_raw_gate(action,args):
            if action=="open" and isinstance(args[0],(str,bytes,os.PathLike)):
                path=os.fsdecode(args[0])
                if path in permitted or any("dependency_windows" in part for part in Path(path).parts):
                    raise PermissionError("checkpoint continuation forbids reopening this source")
        sys.addaudithook(close_raw_gate)
        first=len(before)
        quota=None if 63-first<=max_new else max_new
        # The frozen early-return path has a legacy journal event named SYNTHETIC_INTERRUPT_AFTER_COMMIT.
        # Computations and output identity remain REAL. The external boundary receipt records the actual cause.
        annual_module.Book=MeasuredBook
        try:
            value=original(req,out,stop_after=quota,**kwargs)
        finally:
            annual_module.Book=Book
        current=pins(folder)
        assert all(current[n]==h for n,h in before.items()) and not value["opens"]
        new=len(current)-first
        assert new==(63-first if quota is None else max_new) and value["published"]==new
        assert value["complete"]==(len(current)==63)
        book=measure_book(evidence[0])
        snapshots=dict(status="COMPLETE" if value["complete"] else "REAL_BOUNDED_COMMIT_RETURN",
                       pid=os.getpid(),before=first,after=len(current),published=new,
                       raw_prepared_piece_opens=0, old_commits_unchanged=True, book=book,
                       process_peak_rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                       root_ready=(out/"READY.json").is_file(),native_exit_is_from_supervisor=True)
        emit(attempt/RESULT,snapshots)
        if not value["complete"]:
            raise SystemExit(0)
        return value

    entry.run=bounded
    sys.argv=[str(ANNUAL/"entry.py"),*sys.argv[2:]]
    entry.main()


if __name__=="__main__":
    main()
