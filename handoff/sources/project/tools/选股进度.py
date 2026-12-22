"""更新同一份项目进度文档。只读研究回执，不变更研究结论或业务权限。"""
import argparse
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import tempfile
import time
from datetime import datetime
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parent))
import quant_results_volume as volume

PAGE = Path(__file__).resolve().parents[1] / "05_数据与运行支撑/项目地图/选股研究进度.md"
ROOTS = {
    "data": volume.ROOT / "金融数据中心/00_执行管理/V4.0五榜收益/4e52778143f50212",
    "research": volume.ROOT / "05_数据与运行支撑/研究工作台",
}
ROLES = {"data": "数据处理", "research": "因子与组合"}
STAMP = "> 核对状态更新于 "
PIN = re.compile(r"\[回执\]\(([^)\n]+)\) <!-- sha256=([a-f0-9]{64}) -->")


def now():
    return datetime.now(ZoneInfo("Asia/Shanghai")).strftime("%Y-%m-%d %H:%M 北京时间")


def section(text, role):
    heading = "### " + ROLES[role] + "\n"
    if text.count(heading) != 1:
        raise ValueError("进度栏标题缺失或重复")
    start = text.index(heading) + len(heading)
    end = text.index("\n\n##", start)
    return text[start:end]


def verify(role, path, expected):
    root = ROOTS[role]
    if not path.is_relative_to(root) or path.resolve(strict=True) != path or path.suffix != ".json":
        raise ValueError("回执不在对应目录内")
    if path.stat().st_dev != volume.ROOT.stat().st_dev or path.stat().st_size > 16_000_000:
        raise ValueError("回执设备或大小异常")
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != expected:
        raise ValueError("回执摘要不符")
    obj = json.loads(raw)
    if not isinstance(obj, dict) or obj.get("grade") != "C" or obj.get("formal") is not False:
        raise ValueError("仅限 C 级非正式研究")
    if role == "data" and path.name != "复验.json":
        raise ValueError("数据侧需使用复验回执")
    return path.stat().st_mtime_ns


def update(text, args):
    role = args.update
    old = section(text, role)
    pin = PIN.search(old)
    if not pin or pin[2] != args.previous:
        raise ValueError("本栏已变化，请先重读再更新")
    for value in [args.result, args.blocker, args.next]:
        if not value.strip() or len(value) > 180 or re.search(r"[\r\n<>\[\]#]", value):
            raise ValueError("请用单行简明中文描述")
    path = args.evidence
    if re.search(r"[\s()<>]", str(path)):
        raise ValueError("回执路径含不支持的字符")
    if verify(role, path, args.sha256) < verify(role, Path(pin[1]), pin[2]):
        raise ValueError("新回执早于原记录，请核对时间顺序")
    new = (f"**{args.result}**\n\n- 卡点为{args.blocker}\n- 下一步{args.next}\n\n"
           f"更新于 {now()} · [回执]({path}) <!-- sha256={args.sha256} -->")
    return text.replace(old, new, 1)


def inspect_page(text):
    notices = []
    for role, label in ROLES.items():
        pins = PIN.findall(section(text, role))
        if len(pins) != 1:
            raise ValueError(label + "回执标记异常")
        path, digest = pins[0]
        cutoff = verify(role, Path(path), digest)
        pattern = "*/复验.json" if role == "data" else "*-????????????.json"
        recent = [p for p in ROOTS[role].glob(pattern)
                  if not p.is_symlink() and not p.parent.is_symlink() and p.stat().st_mtime_ns > cutoff]
        if recent:
            names = []
            for entry in sorted(recent, key=lambda p: p.stat().st_mtime_ns)[-2:]:
                name = entry.parent.name if role == "data" else entry.stem
                names.append(re.sub(r"[^\w与]", "", name.rsplit("-", 1)[0])[:28])
            notices.append(f"{label}新增 {len(recent)} 份待核，含{'、'.join(names)}")
    return "两份回执与登记时一致。" + ("。".join(notices) + "。" if notices else "未发现更晚的同类回执。")


def run(args):
    fd = os.open(PAGE.parent, os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        if PAGE.is_symlink():
            raise ValueError("进度页不能是链接")
        original = PAGE.read_text()
        text = original
        ok = True
        try:
            volume.require_external_output(volume.ROOT)
            if args.update:
                text = update(text, args)
            message = inspect_page(text)
        except (RuntimeError, ValueError, OSError) as error:
            if args.update:
                raise
            ok = False
            message = "无法核对 T7 或登记回执，只保留上次记录。"
            if not args.watch:
                print(error, file=sys.stderr)
        if not args.watch:
            print(message)
        if args.check:
            return ok
        lines = [line for line in text.splitlines() if line.startswith(STAMP)]
        if len(lines) != 1:
            raise ValueError("检查时间栏异常")
        line = STAMP + now() + " · " + message
        if args.watch and lines[0].endswith(" · " + message):
            return ok
        text = text.replace(lines[0], line, 1)
        with tempfile.NamedTemporaryFile(mode="w", dir=PAGE.parent, delete=False) as tmp:
            tmp.write(text)
        staged = Path(tmp.name)
        try:
            if PAGE.read_text() != original:
                raise ValueError("页面正被修改，请重读")
            staged.chmod(PAGE.stat().st_mode & 0o777)
            os.replace(staged, PAGE)
            if PAGE.read_text() != text:
                raise ValueError("写后读回不符")
        finally:
            staged.unlink(missing_ok=True)
        return ok
    finally:
        os.close(fd)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--check", action="store_true", help="只核对，不写入")
    mode.add_argument("--refresh", action="store_true", help="更新待核提示")
    mode.add_argument("--watch", action="store_true", help="每 30 秒检查一次，仅在提示变化时改文档")
    mode.add_argument("--update", choices=ROLES, help="更新本栏，必须提供下列六项")
    parser.add_argument("--previous", help="更新前本栏登记的完整 SHA256")
    parser.add_argument("--evidence", type=Path, help="已复核的研究回执绝对路径")
    parser.add_argument("--sha256", help="独立核对的回执 SHA256")
    for item in ("result", "blocker", "next"):
        parser.add_argument("--" + item, help="结果、卡点、下一步各填一句")
    args = parser.parse_args()
    if args.update and not all([args.previous, args.evidence, args.sha256, args.result, args.blocker, args.next]):
        parser.error("请补全更新参数")
    while True:
        ok = run(args)
        if not args.watch:
            return 0 if ok else 1
        time.sleep(30)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (ValueError, RuntimeError, OSError) as exc:
        sys.exit(str(exc))
