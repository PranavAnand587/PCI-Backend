"""Run: python test_response_cache.py"""
import asyncio
import gzip

from starlette.requests import Request
from starlette.responses import Response

import response_cache as rc


def request(path, query="", encoding="gzip"):
    return Request({"type": "http", "method": "GET", "path": path, "query_string": query.encode(),
                    "headers": [(b"accept-encoding", encoding.encode())]})


async def main():
    calls, drawing = [], 0

    async def app(req):
        nonlocal drawing
        calls.append(req.url.path)
        drawing += 1
        assert drawing == 1, "two charts drawn at once"
        await asyncio.sleep(0.01)
        drawing -= 1

        async def chunks():
            yield b"x" * 5000
        r = Response(status_code=404 if "missing" in req.url.path else 200, media_type="application/json")
        r.body_iterator = chunks()
        return r

    # Same chart asked for four times at once, plus another: drawn once each, never together
    await asyncio.gather(*(rc.cache_responses(request("/research/a", f"b=1&_t={i}"), app) for i in range(4)),
                         rc.cache_responses(request("/research/a", "b=2"), app))
    assert len(calls) == 2

    zipped = await rc.cache_responses(request("/research/a", "b=1"), app)
    plain = await rc.cache_responses(request("/research/a", "b=1", encoding=""), app)
    assert gzip.decompress(zipped.body) == plain.body == b"x" * 5000

    # Errors are not remembered
    for _ in range(2):
        assert (await rc.cache_responses(request("/missing"), app)).status_code == 404
    assert calls.count("/missing") == 2

    rc.MAX_BYTES = 100
    rc._store("k1", (b"x" * 60, "", False))
    rc._store("k2", (b"y" * 60, "", False))
    assert list(rc._cache) == ["k2"] and rc._size == 62


asyncio.run(main())
print("ok")
