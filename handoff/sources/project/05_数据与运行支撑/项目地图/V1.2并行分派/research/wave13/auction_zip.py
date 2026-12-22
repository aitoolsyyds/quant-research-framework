"""Read the public archive index or its one pre-opening capture by validated byte ranges."""
import argparse
from datetime import datetime, timezone
from hashlib import sha256
from io import RawIOBase
import json
from pathlib import Path
from urllib.request import Request, urlopen
from zipfile import ZipFile


HERE = Path(__file__).resolve().parent
URL = "https://sample-pcaps-dl.databento.com/xnas/20230822/ny4-xnas-tvitch-a-20230822.zip"
SIZE = 10201282335
ETAG = '"63b0cd00-2600b371f"'
CAP = 112 * 1024**2
MEMBER = "ny4-xnas-tvitch-a-20230822T132000.pcap.zst"


class RemoteZip(RawIOBase):
    def __init__(self):
        self.position = 0
        self.transfers = []

    def seekable(self):
        return True

    def tell(self):
        return self.position

    def seek(self, offset, whence=0):
        base = {0: 0, 1: self.position, 2: SIZE}[whence]
        position = base + offset
        if position < 0:
            raise ValueError("Negative archive position")
        self.position = position
        return position

    def read(self, size=-1):
        begin = self.position
        end = SIZE if size < 0 else min(SIZE, begin + size)
        if end <= begin:
            return b""
        if end - begin + sum(row["bytes"] for row in self.transfers) > CAP:
            raise ValueError("The selected public archive extract exceeds the bounded transfer size")
        span = f"bytes={begin}-{end-1}"
        request = Request(URL + f"?sample-range={begin}-{end-1}", headers={"Range": span, "If-Match": ETAG})
        with urlopen(request, timeout=25) as response:
            declared = f"bytes {begin}-{end-1}/{SIZE}"
            if (response.status != 206 or response.headers.get("Content-Range") != declared
                    or response.headers.get("ETag") != ETAG):
                raise ValueError(f"Unexpected range receipt for {span}")
            raw = response.read(end-begin+1)
        if len(raw) != end-begin:
            raise ValueError(f"Unexpected byte count for {span}")
        self.transfers.append({"range": span, "status": 206, "bytes": len(raw), "sha256": sha256(raw).hexdigest()})
        self.position = end
        return raw


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("index", "preopen"))
    mode = parser.parse_args().mode
    receipt = HERE / f"zip_{mode}.json"
    if receipt.exists():
        raise ValueError("Capture receipt already exists")
    remote = RemoteZip()
    with ZipFile(remote) as archive:
        entries = archive.infolist()
        matching = [entry for entry in entries if Path(entry.filename).name == MEMBER]
        entry, = matching
        window = [
            {"name": row.filename, "compressed_size": row.compress_size, "size": row.file_size,
             "archive_offset": row.header_offset, "crc32": f"{row.CRC:08x}"}
            for row in entries if any(f"T{hhmm}00.pcap.zst" in row.filename for hhmm in ("1310", "1320", "1330"))
        ]
        payload = None
        if mode == "preopen":
            payload = archive.read(entry)
            sample = HERE / MEMBER
            with sample.open("xb") as file:
                file.write(payload)
    result = {
        "url": URL, "mode": mode, "archive_size": SIZE, "archive_etag": ETAG, "entry_count": len(entries),
        "window_members": window, "transfers": remote.transfers,
        "captured_at": datetime.now(timezone.utc).isoformat(),
        "payload": {"name": MEMBER, "size": len(payload), "sha256": sha256(payload).hexdigest()} if payload else None,
        "scope": "Public historical sample only. No entitlement confirmed for operational use.",
    }
    receipt.write_text(json.dumps(result, indent=2) + "\n")
    print(mode, len(entries), window, sum(row["bytes"] for row in remote.transfers))


if __name__ == "__main__":
    main()
