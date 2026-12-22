"""Open one local review service, with no business initialization or scheduling."""
from pathlib import Path
from functools import partial
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
import json
import subprocess
import sys

BASE = Path(__file__).resolve().parent
sys.path.insert(0, str(BASE))
from serve import StudyPreview
from domains.control.storage import guard

PORT = 8765
URL = f"http://127.0.0.1:{PORT}/apps/web/selection"
CHROME = '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome'


def browser_profile():
    home = Path.home() / 'Library/Application Support/Google/Chrome'
    account = 'contact.invalid'
    profiles = json.loads((home / 'Local State').read_bytes())['profile']['info_cache']
    matches = [key for key, info in profiles.items() if info.get('user_name') == account]
    if len(matches) == 1 and Path(matches[0]).name == matches[0]:
        info = json.loads((home / matches[0] / 'Preferences').read_bytes())
        if info.get('account_info', [{}])[0].get('email') == account:
            return matches[0]
    raise SystemExit('无法核对指定 Chrome 账号，未打开网页。')


def launch(open_browser=True):
    guard.require_external_output(guard.ROOT)
    profile = browser_profile() if open_browser else None
    def show():
        if profile:
            subprocess.Popen([CHROME, '--profile-directory=' + profile, URL],
                             stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        server = ThreadingHTTPServer(('127.0.0.1', PORT), partial(StudyPreview, directory=str(BASE)))
    except OSError:
        connection = HTTPConnection('127.0.0.1', PORT, timeout=4)
        try:
            connection.request('GET', '/api/portal/status')
            response = connection.getresponse()
            if response.status == 200 and json.loads(response.read(1024)) == dict(
                    service='lanchuan-portal', preview=True, external=True):
                print('已启动', URL)
                show()
                return
        finally:
            connection.close()
        raise SystemExit('端口已占用，未打开其他服务。')
    with server:
        print('澜川 · 选股预览', URL, '管理页', URL.removesuffix('selection') + 'admin', '关闭当前终端或按 Control-C 结束预览。', flush=True)
        show()
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == '__main__':
    if sys.argv[1:] not in ([], ['--no-browser']):
        raise SystemExit('仅支持 --no-browser')
    launch(not sys.argv[1:])
