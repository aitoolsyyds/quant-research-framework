"""只读、小流量核对公开 Parquet；不下载全表，不调用项目计算入口。"""
import io
import json
import pathlib
import struct
import urllib.request

import pyarrow.parquet as pq

OUT = pathlib.Path(__file__).resolve().parent


class RangeFile(io.RawIOBase):
    def __init__(self, url):
        self.url, self.pos, self.receipts, self.cache = url, 0, [], []
        with urllib.request.urlopen(urllib.request.Request(url, headers={"Range": "bytes=-8"}), timeout=45) as f:
            if f.status != 206:
                raise RuntimeError("服务器没有接受范围读取")
            self.size = int(f.headers["Content-Range"].split("/")[-1])
            tail = f.read(9)
        if len(tail) != 8 or tail[-4:] != b"PAR1":
            raise RuntimeError("Parquet 尾部无效")
        self.bytes = 8
        self.cache.append((self.size - 8, tail))
        footer_len = struct.unpack("<I", tail[:4])[0]
        self.footer = self.fetch(self.size - footer_len - 8, footer_len + 8)

    def fetch(self, start, count):
        for offset, data in self.cache:
            if offset <= start and start + count <= offset + len(data):
                return data[start-offset:start-offset+count]
        if self.bytes + count > 12_000_000:
            raise RuntimeError("达到12MB只读流量上限")
        request = urllib.request.Request(self.url, headers={"Range": f"bytes={start}-{start+count-1}"})
        with urllib.request.urlopen(request, timeout=45) as f:
            expected = f"bytes {start}-{start+count-1}/{self.size}"
            if f.status != 206 or f.headers.get("Content-Range") != expected:
                raise RuntimeError("范围响应不匹配；拒绝下载全表")
            data = f.read(count+1)
            if len(data) != count:
                raise RuntimeError("范围长度不匹配")
        self.bytes += count
        self.receipts.append({"start": start, "bytes": count, "status": 206})
        self.cache.append((start, data))
        return data

    def readable(self): return True
    def seekable(self): return True
    def tell(self): return self.pos
    def seek(self, offset, whence=0):
        self.pos = offset if whence == 0 else self.pos + offset if whence == 1 else self.size + offset
        return self.pos
    def read(self, size=-1):
        size = self.size-self.pos if size < 0 else min(size, self.size-self.pos)
        if size == 0: return b""
        data = self.fetch(self.pos, size)
        self.pos += len(data)
        return data


def main():
    results = {}
    for name in ["Predictors", "Placebos"]:
        url = f"https://huggingface.co/datasets/OpenSourceAP/CrossSection/resolve/Data-Release-2026.10/Firm%20Level%20Characteristics/{name}.parquet"
        reader = RangeFile(url)
        metadata = pq.read_metadata(io.BytesIO(b"PAR1" + reader.footer))
        cols = metadata.schema.names
        dates = []
        for i in range(metadata.num_row_groups):
            st = metadata.row_group(i).column(cols.index("yyyymm")).statistics
            if st and st.has_min_max: dates.append([st.min, st.max])
        pf = pq.ParquetFile(reader, pre_buffer=False)
        sample_cols = ["permno", "yyyymm"] + (["Mom12m"] if "Mom12m" in cols else ["AssetGrowth_q"] if "AssetGrowth_q" in cols else [cols[2]])
        table = pf.read_row_group(metadata.num_row_groups-1, columns=sample_cols, use_threads=False)
        sample = [row for row in table.to_pylist() if row[sample_cols[-1]] is not None][:3]
        results[name] = {"url": url, "file_bytes": reader.size, "columns": cols, "rows": metadata.num_rows, "row_groups": metadata.num_row_groups, "yyyymm_stats": dates, "sample": sample, "downloaded_bytes": reader.bytes, "http_ranges": reader.receipts, "evidence_boundary": "已读取文件schema、行组日期统计及一组3行样本；未验收所有冻结因子的值、缺失率、可用时点和逐股历史覆盖"}
        print(name, len(cols), metadata.num_rows, reader.bytes, sample, flush=True)
        (OUT / "OSAP_公开文件实读证据.json").write_text(json.dumps(results, ensure_ascii=False, indent=2), encoding="utf-8")


if __name__ == "__main__": main()
