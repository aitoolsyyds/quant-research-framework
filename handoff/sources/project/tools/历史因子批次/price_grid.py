"""Shared fixed-session quote grid with immutable source row locators."""
import csv
from datetime import date
import gzip
from pathlib import Path
import numpy as np
import pyarrow.parquet as pq
import 计划 as plan
from daily_scope import check
from quote_audit import OUT


def verify_inputs():
    plan.verify_plan_files()
    audit = plan.load(OUT / "行情核对.json")
    pins = OUT / "输入摘要.json"
    check(plan.digest(pins) == audit["input_sha256"] and not any(audit["mismatches"].values()), pins)
    for path, sha in plan.load(pins).items():
        check(plan.digest(Path(path)) == sha, path)
    sources = plan.load(plan.PLAN / "公共输入候选索引.json")
    return plan.load(Path(sources["price"]["path"]))


class Grid:
    def __init__(self, manifest, start, end, fields, warmup=0):
        with gzip.open(manifest["calendar"]["path"], "rt") as f:
            sessions = [r["session_date"] for r in csv.DictReader(f)]
        first = sessions.index(start) - warmup
        check(first >= 0, start)
        self.days = sessions[first:sessions.index(end)+1]
        days = np.array(self.days, dtype="datetime64[D]")
        self.ids = np.array(sorted(int(r["permaticker"]) for r in plan.read_csv(Path(manifest["security_index"]))))
        shape = (len(days), len(self.ids))
        self.loc = np.full(shape, -1, dtype=np.int32)
        self.data = {name: np.full(shape, np.nan) for name in fields}
        self.mask = np.zeros(shape, dtype=np.uint16)
        for item in manifest["partitions"]:
            table = pq.read_table(item["path"], columns=["permaticker","date","source_row_id","field_issue_mask",*fields],
                                  filters=[("date",">=",date.fromisoformat(self.days[0])),
                                           ("date","<=",date.fromisoformat(end))])
            check(all(not c.null_count for c in table.columns), item["bucket"])
            d = table["date"].to_numpy()
            s = table["permaticker"].to_numpy()
            i, j = days.searchsorted(d), self.ids.searchsorted(s)
            check(np.array_equal(days[i], d) and np.array_equal(self.ids[j], s), "axes")
            check(np.all(self.loc[i,j] == -1), "duplicate grid")
            self.loc[i,j] = table["source_row_id"].to_numpy()
            self.mask[i,j] = table["field_issue_mask"].to_numpy()
            for name in fields:
                self.data[name][i,j] = table[name].to_numpy()

    def positions(self, table):
        dates = table["observation_date"].to_numpy()
        ids = np.array([int(s.removeprefix("SHARADAR:")) for s in table["security_id"].to_pylist()])
        days = np.array(self.days)
        i, j = days.searchsorted(dates), self.ids.searchsorted(ids)
        check(np.array_equal(days[i], dates) and np.array_equal(self.ids[j], ids), "key outside grid")
        check(len(np.unique(i*len(self.ids)+j)) == len(i), "duplicate")
        return i, j

