"""Read the same opportunity version history from HTML and JSON routes."""
import re
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import parse_qs

from .citi_intake import append as append_verified_citi
from .macys_revision import append as append_verified_macys_revision
from .nvda_intake import append as append_verified_nvda
from .page import detail, listing, shell
from .store import load_demo, read_opportunities, require


PAGE = "/apps/web/opportunities"
API = "/api/opportunities"


def matches(path):
    return any(path == prefix or path.startswith(prefix + "/") for prefix in (PAGE, API))


def initialize(path):
    if not path.exists():
        with TemporaryDirectory(dir=path.parent) as scratch:
            candidate = Path(scratch) / path.name
            load_demo(candidate)
            append_verified_macys_revision(candidate)
            append_verified_nvda(candidate)
            append_verified_citi(candidate)
            candidate.replace(path)
    else:
        append_verified_macys_revision(path)
        append_verified_nvda(path)
        append_verified_citi(path)
    read_opportunities(path, scope="historical")


def get(handler, url, db, index):
    is_api = url.path == API or url.path.startswith(API + "/")
    prefix = API if is_api else PAGE
    tail = url.path[len(prefix):].removesuffix("/").removeprefix("/")
    if tail and not re.fullmatch(r"[a-z0-9_-]+", tail):
        return handler.send_json(404, {"error": "ROUTE_UNKNOWN"})
    try:
        query = parse_qs(url.query, keep_blank_values=True, strict_parsing=True, max_num_fields=3)
        require(set(query) <= {"scope", "as_of", "known_as_of"}
                and all(len(values) == 1 for values in query.values()), "INVALID_QUERY_PARAMETERS")
        options = {key: values[0] for key, values in query.items()}
        result = read_opportunities(db, key=tail or None, **{"scope": "historical", **options})
        if tail and not result["items"]:
            if is_api:
                return handler.send_json(404, {**result, "error": "OPPORTUNITY_NOT_VISIBLE"})
            page = shell(index, f'<h1>此时点暂无该机会</h1><p><a href="{PAGE}">返回机会列表</a></p>',
                         result["scope"])
            return handler.send_body(404, "text/html", page.encode())
        if is_api:
            return handler.send_json(200, result)
        page = detail(index, result, result["items"][0]) if tail else listing(index, result)
        handler.send_body(200, "text/html", page.encode())
    except (OSError, sqlite3.Error):
        handler.send_json(503, {"error": "OPPORTUNITY_STORE_UNAVAILABLE"})
    except ValueError as error:
        status = 409 if str(error) == "OPPORTUNITY_INTEGRITY_MISMATCH" else 400
        handler.send_json(status, {"error": str(error)})
