"""In-memory cache of finished GET responses. The database is read-only, so an answer never changes while running.

shortcut: no expiry; restart the server after replacing complaints.db or data/.
"""
import asyncio
import gzip
from collections import OrderedDict
from urllib.parse import parse_qsl, urlencode

from starlette.concurrency import run_in_threadpool
from starlette.requests import Request
from starlette.responses import Response

MAX_BYTES = 48 * 1024 * 1024  # fits beside the app on a 512 MB host

_cache: OrderedDict[str, tuple[bytes, str, bool]] = OrderedDict()  # key -> (body, content type, gzipped)
_size = 0
# pyplot draws on one shared global canvas, so charts must be made one at a time
_chart_lock = asyncio.Lock()


def _key(request: Request) -> str:
    # "_t" is the dashboard's browser cache-buster; it does not affect the answer
    params = sorted(p for p in parse_qsl(request.url.query, keep_blank_values=True) if p[0] != "_t")
    return f"{request.url.path}?{urlencode(params)}"


def _store(key: str, entry: tuple[bytes, str, bool]):
    global _size
    if key in _cache:
        _size -= len(key) + len(_cache.pop(key)[0])
    _cache[key] = entry
    _size += len(key) + len(entry[0])
    while _size > MAX_BYTES:
        old_key, old = _cache.popitem(last=False)
        _size -= len(old_key) + len(old[0])


async def _reply(request: Request, entry: tuple[bytes, str, bool]) -> Response:
    body, content_type, gzipped = entry
    headers = {"content-type": content_type}
    if gzipped:
        headers["vary"] = "Accept-Encoding"
        if "gzip" in request.headers.get("accept-encoding", ""):
            headers["content-encoding"] = "gzip"
        else:
            body = await run_in_threadpool(gzip.decompress, body)
    return Response(body, headers=headers)


async def _build(request: Request, call_next, key: str) -> Response:
    response = await call_next(request)
    if response.status_code != 200:
        return response
    body = b"".join([chunk async for chunk in response.body_iterator])
    content_type = response.headers.get("content-type", "")
    gzipped = len(body) > 1000 and not content_type.startswith("image/")
    if gzipped:
        body = await run_in_threadpool(gzip.compress, body, 6)
    entry = (body, content_type, gzipped)
    _store(key, entry)
    return await _reply(request, entry)


async def cache_responses(request: Request, call_next) -> Response:
    if request.method != "GET":
        return await call_next(request)
    key = _key(request)
    if key not in _cache:
        if not request.url.path.startswith("/research/"):
            return await _build(request, call_next, key)
        async with _chart_lock:
            if key not in _cache:  # another request may have drawn it while we waited
                return await _build(request, call_next, key)
    _cache.move_to_end(key)
    return await _reply(request, _cache[key])
