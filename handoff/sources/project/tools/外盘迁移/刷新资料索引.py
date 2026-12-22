"""Refresh the T7 user index from verified migration receipts and current plan files."""
import csv
import fcntl
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from migrate_tree import MIGRATION, ROOT, SOURCE, UUID, volume_guard


def category(path):
    name = str(path)
    if path.parts[0] == "因子历史库" and "规划与交接" in path.parts:
        return "04_现行标准与批次计划"
    if path.parts[0] in {"01_投资目标与研究", "03_风控与交易执行", "04_绩效评估与改进"}:
        return "05_项目规划与验收资料"
    if "研究清洗云端归档" in name:
        return "03_历史研究与验收"
    if any(key in name for key in ("研究数据", "数据备份", "共享输入", "公共清洗", "full_daily_v1")):
        return "01_公共数据与原件"
    if "长线MVP月度候选" in name or path.parts[0] in {"因子历史库", "量化选股_月度试点_DeepSeek工作区"}:
        return "02_因子历史与月度候选"
    return "03_历史研究与验收"


def refresh():
    volume_guard()
    nav = ROOT / "量化资料导航"
    if nav.resolve(strict=True) != nav or nav.stat().st_dev != ROOT.stat().st_dev:
        raise ValueError(nav)
    rows = {}
    with (MIGRATION / "已迁移.jsonl").open(encoding="utf-8") as ledger:
        fcntl.flock(ledger, fcntl.LOCK_SH)
        for item in map(json.loads, ledger):
            path = Path(item["path"])
            original = SOURCE / path
            target = Path(item["destination"])
            if (path.is_absolute() or ".." in path.parts or item["volume_uuid"] != UUID
                    or not original.is_symlink() or original.resolve(strict=True) != target
                    or not target.is_relative_to(ROOT) or target.stat().st_dev != ROOT.stat().st_dev
                    or os.path.lexists(item["source_backup"]) or not item["original_path_verified"]):
                raise ValueError(f"入口或迁移副本需核查 {path}")
            rows[path] = [category(path), str(path), str(target.relative_to(ROOT)),
                          "目录" if target.is_dir() else "文件"]
    migrated = len(rows)
    for file in (ROOT / "因子历史库/规划与交接/2015-2025").iterdir():
        if file.is_file() and not file.name.startswith("."):
            relative = file.relative_to(ROOT)
            rows[relative] = [category(relative), "", str(relative), "外盘计划文件"]
    table = [["分类", "原项目相对路径", "T7计算结果相对路径", "类型"], *sorted(rows.values())]
    with TemporaryDirectory(dir=nav) as folder:
        path = Path(folder) / "资料路径索引.csv"
        with path.open("w", encoding="utf-8-sig", newline="") as stream:
            csv.writer(stream).writerows(table)
            stream.flush()
            os.fsync(stream.fileno())
        with path.open(encoding="utf-8-sig", newline="") as stream:
            if list(csv.reader(stream)) != table:
                raise ValueError("索引读回不一致")
        volume_guard()
        path.replace(nav / path.name)
    print(f"已验证迁移入口 {migrated}，计划文件 {len(rows) - migrated}")


if __name__ == "__main__":
    refresh()
