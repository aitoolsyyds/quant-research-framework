"""Canonical-wire book adapter for the already scoped annual checkpoint call."""
from pathlib import Path
import sys

HERE=Path(__file__).resolve().parent
ROOT=HERE.parent
sys.path.insert(0,str(ROOT/"tech265_capacity_checkpoint_resume_v1"))
import resume_entry as previous
import entry
from wire_book import WireBook


def main():
    if sys.argv[1]=="check":
        entry.Book=WireBook
        sys.argv=[str(ROOT/"technical_adapter/price265_full_native_adapter_v1/entry.py"),*sys.argv[1:]]
        entry.main()
        return

    def metadata(book):
        return dict(items=len(book.items),prefix_groups=len(book.groups),
                    json_wire_bytes=sum(len(raw) for _,raw in book.items.values()),
                    cached_decoded_objects=len(book.recent),cached_wire_bytes=book.recent_bytes)
    previous.measure_book=metadata
    # previous.main installs and restores a measuring subclass of annual.Book.
    sys.modules[entry.run.__module__].Book=WireBook
    previous.main()


if __name__=="__main__":
    main()
