"""Read-only continuity check. No business imports or computation."""
import hashlib
import json
import sys
from pathlib import Path

TOOLS = Path(__file__).resolve().parent
sys.path.insert(0, str(TOOLS))
import quant_results_volume as volume

WORK = volume.ROOT / "05_数据与运行支撑/研究工作台"
PINS = {
    "screen_candidate_inventory.py": "1e601b465e9e10f98a1985ef0a92f4337f5a7887008411a2d4da1f39ef1bfbd4",
    "screen_inputs.py": "57c8423e8b53e70c30b1622fe8fe566b738c7122baccb54b62db2e744283686b",
    "quant_results_volume.py": "6935e8a0388426832f95a46c1cd5f0cb1def8eab706508ea55a845cd45d9e1aa",
    "选股进度.py": "af2903e901df84abbdabcd16a34d5993c82d37de930420ee0feef531f9595604",
}
AUDIT = "a218794dcb9f565680afe3e6322b23ffd8bb2877e9946019a0c1a060c6ffffcb"
CATALOG = "d77832ccc0e244cde03cdf0ea093177edf4f3090da0c723155b545e11b9accea"


def verify(path, expected):
    if path.resolve(strict=True) != path or not path.is_file():
        raise ValueError(path)
    with path.open("rb") as f:
        if hashlib.file_digest(f, "sha256").hexdigest() != expected:
            raise ValueError(f"文件变化，先核对原因，保留原件。{path}")


def receipt(title, expected, source):
    path = WORK / f"{title}-{expected[:12]}.json"
    verify(path, expected)
    obj = json.loads(path.read_bytes())
    if obj["formal"] is not False or obj["grade"] != "C" or obj["script"] != PINS[source]:
        raise ValueError("仅允许原 C 级研究回执")
    return obj


def main():
    if sys.argv[1:] not in ([], ["--offline"]):
        raise ValueError("仅支持 --offline 或无参数")
    for name, pin in PINS.items():
        verify(TOOLS / name, pin)
    print("本机四份程序摘要一致。")
    if sys.argv[1:]:
        print("离线核对结束，未查外盘。")
        return
    volume.require_external_output(WORK)
    catalog = receipt("首批新因子候选", CATALOG, "screen_candidate_inventory.py")
    audit = receipt("新因子历史输入核查", AUDIT, "screen_inputs.py")
    if (len(catalog["disposition"]), len(catalog["candidates"]), len(audit["pins"]),
        audit["returns_read"], audit["accounting"]["total"], audit["prices"]["total"]) != (
            527, 6, 29, False, 27698, 2462365):
        raise ValueError("断点范围有变化")
    for name, pin in audit["pins"].items():
        path = Path(name)
        if not (path.is_relative_to(volume.ROOT) or path.is_relative_to(TOOLS)):
            raise ValueError("意外路径")
        verify(path, pin)
    print("T7 卷、两份研究回执及 29 个绑定输入相符。未启动研究或读取候选收益。")


if __name__ == "__main__":
    main()

