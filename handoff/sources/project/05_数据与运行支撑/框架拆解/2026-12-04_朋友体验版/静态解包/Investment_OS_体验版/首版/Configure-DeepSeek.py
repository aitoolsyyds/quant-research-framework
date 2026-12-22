"""Configure the native DSA and Vibe-Trading model settings from a local console."""

import argparse
from getpass import getpass
import json
import re
import subprocess
import sys
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

MODEL = "deepseek-flash"
DEEPSEEK = "https://api.deepseek.com"
DSA_SETTINGS = "/api/v1/system/config"
VIBE_SETTINGS = "/settings/llm"


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def call(base, path, *, settings=None, key=None):
    # Local calls always bypass proxies. The optional HTTPS probe may use the
    # user's existing network configuration.
    opener = build_opener(ProxyHandler({}), NoRedirect()) if key is None else build_opener(NoRedirect())
    headers = {"Accept": "application/json"}
    if key is not None:
        headers["Authorization"] = f"Bearer {key}"
    if settings is not None:
        headers.update({"Origin": base, "Content-Type": "application/json"})
    payload = json.dumps(settings).encode() if settings is not None else None
    try:
        with opener.open(Request(base + path, data=payload, headers=headers,
                                 method="PUT" if payload is not None else "GET"), timeout=18) as response:
            return json.loads(response.read())
    except HTTPError as err:
        raise RuntimeError(f"{base}{path} 返回 HTTP {err.code}。") from None
    except (URLError, TimeoutError, ValueError, OSError):
        raise RuntimeError(f"{base}{path} 无法连接或响应不是 JSON。") from None


def configure_daily(base, config, key):
    if config["llm_yaml_active"]:
        raise RuntimeError("DSA 正在使用优先级更高的 LITELLM_CONFIG YAML。请在本机审核该文件后切换。")
    entries = {item["key"]: item["value"] for item in config["items"]}
    if entries.get("LLM_CHANNELS", "").strip() or entries.get("DEEPSEEK_API_KEYS", "").strip():
        raise RuntimeError("DSA 已有多渠道或多密钥配置。请在原生设置页先确认优先级。")

    desired = {
        "DEEPSEEK_API_KEY": key,
        "LITELLM_MODEL": f"deepseek/{MODEL}",
        "GENERATION_BACKEND": "litellm",
        "AGENT_MODE": "true",
        "AGENT_GENERATION_BACKEND": "litellm",
        "AGENT_LITELLM_MODEL": f"deepseek/{MODEL}",
    }
    if not entries.get("STOCK_LIST", "").strip():
        desired["STOCK_LIST"] = "GOOGL,META"
    result = call(base, DSA_SETTINGS, settings={
        "config_version": config["config_version"],
        "mask_token": config["mask_token"],
        "reload_now": True,
        "items": [{"key": name, "value": value} for name, value in desired.items()],
    })
    if not result["success"]:
        raise RuntimeError("DSA 未确认已保存。")
    ready = call(base, DSA_SETTINGS + "/setup/status")
    pending = set(ready["required_missing_keys"]) & {"llm_primary", "llm_agent", "stock_list"}
    if pending:
        known = ", ".join(sorted(pending))
        raise RuntimeError(f"已保存，但 DSA 仍报告以下待配置项：{known}。")
    print(f"DSA 已保存 {MODEL}，主模型、问股和自选股通过配置检查。")


def configure_vibe(base, config, key):
    response = call(base, VIBE_SETTINGS, settings={
        "provider": "deepseek",
        "model_name": MODEL,
        "base_url": f"{DEEPSEEK}/v1",
        "api_key": key,
        "temperature": config["temperature"],
        "timeout_seconds": config["timeout_seconds"],
        "max_retries": config["max_retries"],
    })
    if (response["provider"], response["model_name"], response["api_key_configured"]) != ("deepseek", MODEL, True):
        raise RuntimeError("Vibe-Trading 未确认所选模型和密钥状态。")
    print(f"Vibe-Trading 已保存 {MODEL}。")


def windows_tcp_listeners():
    if sys.platform != "win32":
        return None
    # This DSA release keeps model keys in its local configuration. Confirm a
    # service reading them does not also listen on an external address.
    try:
        result = subprocess.run(["netstat.exe", "-an"], capture_output=True,
                                encoding="ascii", errors="replace", timeout=8, check=True)
    except (OSError, subprocess.SubprocessError):
        raise RuntimeError("Windows 的 netstat.exe 未能读取监听端口。请先在本机运行 netstat -an 检查。") from None

    listeners = {}
    for line in result.stdout.splitlines():
        fields = line.split()
        if len(fields) < 4 or fields[0] != "TCP" or fields[2] not in {"0.0.0.0:0", "[::]:0"}:
            continue
        # Listening sockets have a wildcard remote endpoint. This also works
        # when Windows translates the TCP state label.
        address, _, port = fields[1].rpartition(":")
        if port.isascii() and port.isdigit():
            listeners.setdefault(int(port), set()).add(address.strip("[]"))
    return listeners


def check_local_listener(port, listeners):
    if listeners is None:
        return
    addresses = listeners.get(port, set())
    if not addresses:
        raise RuntimeError(f"Xandy 的 {port} 端口没有 TCP 服务监听。请先启动对应应用。")
    if "127.0.0.1" not in addresses or addresses - {"127.0.0.1", "::1"}:
        raise RuntimeError(f"端口 {port} 的监听地址为 {', '.join(sorted(addresses))}。请通过原启动脚本绑定 127.0.0.1。")


def main():
    parser = argparse.ArgumentParser(description="在本机配置 DSA 和 Vibe-Trading 的 DeepSeek 模型")
    parser.add_argument("--app", choices=("both", "dsa", "vibe"), default="both")
    parser.add_argument("--daily-port", type=int, metavar="PORT", default=8781)
    parser.add_argument("--vibe-port", type=int, metavar="PORT", default=8899)
    parser.add_argument("--check", action="store_true", help="只检查本机服务与设置接口")
    parser.add_argument("--verify-online", action="store_true", help="保存前通过 DeepSeek /v1/models 验证密钥和模型")
    args = parser.parse_args()
    if not all(1 <= port <= 65535 for port in (args.daily_port, args.vibe_port)):
        parser.error("端口必须在 1 到 65535 之间。")
    try:
        listeners = windows_tcp_listeners()
    except RuntimeError as err:
        print(str(err), file=sys.stderr)
        return 1
    services = {
        "dsa": (args.daily_port, DSA_SETTINGS + "?include_schema=false", configure_daily),
        "vibe": (args.vibe_port, VIBE_SETTINGS, configure_vibe),
    }
    active = []
    errors = 0
    for name, (port, path, configure) in services.items():
        if args.app in ("both", name):
            try:
                check_local_listener(port, listeners)
                url = f"http://127.0.0.1:{port}"
                active.append((name, url, call(url, path), configure))
                print(f"{name}：{url} 设置接口已响应。", flush=True)
            except RuntimeError as err:
                print(f"{name}：{err}", file=sys.stderr)
                errors += 1
    if args.check:
        return int(errors != 0)
    if not active:
        return 1
    if not sys.stdin.isatty():
        print("请在 Xandy 本机交互式 PowerShell 窗口运行，由你输入密钥。", file=sys.stderr)
        return 1
    key = getpass("DeepSeek API Key（输入不显示）: ").strip()
    if not re.fullmatch(r"sk-[a-zA-Z0-9_-]{12,256}", key):
        print("密钥格式不符合 DeepSeek 官方 API Key 格式。", file=sys.stderr)
        return 1
    if args.verify_online:
        try:
            models = call(DEEPSEEK, "/v1/models", key=key)
            if not any(row["id"] == MODEL for row in models["data"]):
                raise RuntimeError(f"DeepSeek 未在该账户的模型列表返回 {MODEL}。")
            print(f"DeepSeek 密钥通过模型列表校验，{MODEL} 可用。")
        except (RuntimeError, KeyError, TypeError) as err:
            print(str(err), file=sys.stderr)
            return 1
    for name, url, config, configure in active:
        try:
            configure(url, config, key)
        except RuntimeError as err:
            print(f"{name}：{err}", file=sys.stderr)
            errors += 1
        except (KeyError, TypeError, ValueError):
            print(f"{name}：API 响应与支持版本的格式不一致，请使用原生设置页。", file=sys.stderr)
            errors += 1
    return int(errors != 0)


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (KeyboardInterrupt, EOFError):
        raise SystemExit(1)
