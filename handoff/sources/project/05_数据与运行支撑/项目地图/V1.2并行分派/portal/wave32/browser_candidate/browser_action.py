"""Drive one verified Chrome window through native Portal controls and capture readback."""
import argparse
import json
from pathlib import Path
import subprocess
from urllib.parse import urlencode

ROOT=Path(__file__).resolve().parent
BASE={"pid":21630,"window_id":30796,"session":"v12-wave32-profile12"}
SOURCE=json.loads((ROOT/"http_READBACK.json").read_bytes())
VISIBLE="周汇总|报表可见时点|缺已发布日终|期初净值|期末净值|扣费净收益|费用|上期收盘账本|提前收盘|交易所休市|所选策略|相邻日终|纽约交易日期|受管运行 ID|查看本机收件|已准入模拟账本|地址和搜索栏"


def portal_origin(log):
    value=(ROOT/log).read_text().splitlines()[0].split("Investment OS: ",1)[1]
    assert value.startswith("http://127.0.0.1:")
    return value.removesuffix("/apps/web/")


def call(name, tool, options):
    result=subprocess.run(["cua-driver","call",tool],input=json.dumps(options,ensure_ascii=False),
                          capture_output=True,text=True,timeout=24,check=True)
    (ROOT/f"{name}.json").write_text(result.stdout)
    r=json.loads(result.stdout)
    if tool=="run_steps":
        assert r["ok"],(name,r.get("steps"))
        return r["observation"]["state"]
    return r


def controls(*steps):
    return {**BASE,"steps":list(steps),
            "observe":{"include_screenshot":False,"query":VISIBLE,"since":None,"timeout_ms":3500}}


def navigation(url):
    return ({"press_key":{"key":"l","modifiers":["cmd"],"delivery_mode":"foreground"}},
            {"type_text":{"text":url,"delivery_mode":"foreground"}},
            {"press_key":{"key":"return","delivery_mode":"foreground"}})


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("scenario",choices=SOURCE)
    parser.add_argument("method",choices=("saved_query","submit_form"))
    parser.add_argument("expected",nargs="+")
    parser.add_argument("--label")
    parser.add_argument("--screenshot",action="store_true")
    args=parser.parse_args()
    label=args.label or "ui_"+args.scenario
    row=SOURCE[args.scenario]["query"]
    if args.method=="saved_query":
        is_real=args.scenario.startswith("real_")
        origin=portal_origin("real_quote_partial_server.log" if is_real else "isolated_week_server.log")
        strategy="mom12m" if is_real else row["strategy"]
        params={k:v for k,v in row.items() if k!="strategy"}
        url=origin+f"/apps/web/research-history?strategy={strategy}#close-reports?"+urlencode(params)
        wait={"expect":{"text":args.expected[0],"timeout_ms":6500}}
        state=call(label,"run_steps",controls(*navigation(url),wait))
    else:
        steps=[{"set_value":{"name":"报表可见时点（ISO 8601，含时区）","role":"textfield","value":row["reported_at"]}}]
        steps.append({"click":{"name":"查询报表","role":"button"},
                      "expect":{"text":args.expected[0],"timeout_ms":6000}})
        state=call(label,"run_steps",controls(*steps))
    query=VISIBLE+"|"+"|".join(args.expected)
    state=call(label+"_assert","get_window_state", {**BASE,"query":query,"include_screenshot":False,"timeout_ms":4500})
    tree=state.get("tree_markdown","")
    assert all(token in tree for token in args.expected),(label,args.expected,tree)
    if args.screenshot:
        pics=ROOT/f"{label}.png"
        proof=call(label+"_capture","get_window_state",
                   {**BASE,"query":query,"screenshot_out_file":str(pics),"max_image_dimension":1366})
        assert pics.is_file() and proof.get("screenshot_file_path")
    print(label+" PASS")


if __name__=="__main__":
    main()
