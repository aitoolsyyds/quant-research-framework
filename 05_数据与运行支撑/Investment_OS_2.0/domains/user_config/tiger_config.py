"""Local Tiger profile form. Applying a profile only changes which local profile is active."""

from base64 import b64decode
from binascii import Error as Base64Error
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import re
import stat
from tempfile import NamedTemporaryFile
from uuid import uuid4

from domains.historical_performance.page import shell, time_text

from .page import BASE, escaping, hidden, panel
from .store import PolicyError, check


PAGE = BASE + "tiger-config"
FIELDS = {"tiger_id", "account", "license", "private_key"}
NOTICES = {"saved": "Tiger 配置草稿已保存。", "applied": "Tiger 配置已应用到本机。等待你完成接入。"}
ERRORS = {
    "INVALID_TIGER_IDENTITY": "请填写 Tiger ID 和目标账户号。账户地区代码为选填。",
    "INVALID_TIGER_KEY": "请粘贴 Tiger OpenAPI 的 RSA 私钥，支持 PEM 或单行 Base64。",
    "STALE_TIGER_CONFIG": "配置已在另一页面更新。请核对当前状态，再重新操作。",
    "TIGER_CONFIG_UNAVAILABLE": "Tiger 本机配置暂时无法读写。请核对本机状态目录权限。",
}


def validated_fields(form):
    values = {field: form[field].strip() for field in FIELDS}
    for field in ("tiger_id", "account"):
        check(re.fullmatch(r"[A-Za-z0-9_-]{1,64}", values[field]), "INVALID_TIGER_IDENTITY")
    check(re.fullmatch(r"[A-Za-z0-9_-]{0,24}", values["license"]), "INVALID_TIGER_IDENTITY")
    key = values["private_key"]
    if key.startswith("-----"):
        match = re.fullmatch(r"-----BEGIN ((?:RSA )?PRIVATE KEY)-----\s*(.*?)\s*-----END \1-----", key, re.S)
        check(match is not None, "INVALID_TIGER_KEY")
        key = match[2]
    key = "".join(key.split())
    check(key.isascii(), "INVALID_TIGER_KEY")
    try:
        decoded = b64decode(key, validate=True)
    except Base64Error:
        raise PolicyError("INVALID_TIGER_KEY") from None
    check(decoded.startswith(b"\x30") and 256 <= len(decoded) <= 6144, "INVALID_TIGER_KEY")
    values["private_key"] = key
    return values


def private_file(path, flags=os.O_RDONLY):
    fd = os.open(path, flags | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o600:
            raise PermissionError("Tiger configuration file must be owned by the current user and have mode 0600.")
        return os.fdopen(fd, "r", encoding="utf-8")
    except BaseException:
        os.close(fd)
        raise


def profile_path(state_dir):
    directory = state_dir / "tiger"
    try:
        info = directory.lstat()
    except FileNotFoundError:
        return directory / "profiles.json"
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or stat.S_IMODE(info.st_mode) != 0o700:
        raise PermissionError("Tiger configuration directory must be owned by the current user and have mode 0700.")
    return directory / "profiles.json"


def read_state(path):
    try:
        with private_file(path) as file:
            return json.load(file)
    except FileNotFoundError:
        return {"revision": "", "draft": None, "active": None}


def write_state(path, state):
    temporary = None
    try:
        with NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False) as file:
            temporary = Path(file.name)
            json.dump(state, file, ensure_ascii=False)
            file.flush()
            os.fsync(file.fileno())
        os.replace(temporary, path)
    finally:
        if temporary:
            temporary.unlink(missing_ok=True)


def mutate(state_dir, form):
    action = form.get("action")
    fields = {"action", "revision"}
    if action == "save":
        fields |= FIELDS
    elif action != "apply":
        raise PolicyError("UNKNOWN_ACTION", 400)
    check(set(form) == fields, "INVALID_OPERATION_FIELDS", 400)
    values = validated_fields(form) if action == "save" else None

    path = profile_path(state_dir)
    path.parent.mkdir(mode=0o700, exist_ok=True)
    path = profile_path(state_dir)
    with private_file(path.parent / ".lock", os.O_RDWR | os.O_CREAT) as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        state = read_state(path)
        check(state["revision"] == form["revision"], "STALE_TIGER_CONFIG", 409)
        moment = datetime.now(timezone.utc).isoformat()
        state["revision"] = uuid4().hex
        if action == "save":
            state["draft"] = {"settings": values, "saved_at": moment}
        else:
            check(state["draft"] is not None, "STALE_TIGER_CONFIG", 409)
            state["active"] = {**state["draft"], "applied_at": moment}
            state["draft"] = None
        write_state(path, state)
    return state["revision"]


def profile_summary(profile, timestamp, label):
    account = profile["settings"]["account"]
    account_text = f'账户尾号 <strong>{escaping(account[-4:])}</strong>' if len(account) > 4 else "已填写账户号"
    return f'{account_text} · {label} {time_text(profile[timestamp])}。'


def render(index, state, csrf, *, notice=None, error=None):
    template = shell(index, section="personal", title="Tiger 券商配置", badge="本机配置",
                     footer="Tiger 接入由你操作", stylesheet="user-config.css")
    common = hidden(csrf=csrf, revision=state["revision"])
    content = ('<section class="page-heading"><div><h1>Tiger 券商配置</h1>'
               '<p class="subtitle">保存后确认应用。应用只指定本机配置，账户接入由你操作。</p></div>'
               f'<a class="button" href="{BASE}#personal">返回个人投资</a></section>')
    if notice:
        content += f'<p class="config-message" role="status">{NOTICES[notice]}</p>'
    if error:
        message = ERRORS.get(error.code, "请求未完成，请刷新页面后重试。")
        content += f'<p class="config-message config-error" role="alert">{message}</p>'
    active = state["active"]
    details = profile_summary(active, "applied_at", "应用于") if active else "尚无已应用配置。"
    content += panel("当前已应用配置", f"<p>{details}</p><p>连接状态：等待你完成接入。</p>", "tiger-active")
    form = (
        f'<form method="post" action="{PAGE}" autocomplete="off">{common}{hidden(action="save")}'
        '<div class="config-fields">'
        '<label>Tiger ID<input name="tiger_id" maxlength="64" required></label>'
        '<label>目标账户号<input name="account" maxlength="64" required></label>'
        '<label>账户地区代码（选填）<input name="license" maxlength="24"></label>'
        '</div><div class="config-fields tiger-key">'
        '<label>OpenAPI RSA 私钥<textarea name="private_key" rows="4" maxlength="11000" '
        'spellcheck="false" autocapitalize="none" required></textarea></label>'
        '</div><button class="button primary" type="submit">保存 Tiger 草稿</button></form>'
    )
    draft = state["draft"]
    if draft:
        form += ('<div class="config-review"><h3>待应用草稿</h3>'
                 f'<p>{profile_summary(draft, "saved_at", "保存于")}</p>'
                 f'<form method="post" action="{PAGE}">{common}{hidden(action="apply")}'
                 '<button class="button primary" type="submit">应用 Tiger 配置</button></form></div>')
    content += panel("填写 Tiger OpenAPI 配置", form, "tiger-draft")
    return template.replace('<main id="content"></main>', f'<main id="content" class="config-page">{content}</main>')
