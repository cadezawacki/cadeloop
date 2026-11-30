"""Serve one HTTP request with the installed cadeloop, and say which one.

For checking a wheel -- one built from the sdist in particular -- from
outside the repository, so that `import cadeloop` can only find what was
installed. A request through the engine exercises the compiled extension
and the vendored HTTP parser, which a bare import does not.
"""

import asyncio
import os
import sys

import cadeloop

here = os.path.dirname(os.path.abspath(cadeloop.__file__))
if os.path.exists(os.path.join(os.path.dirname(os.path.dirname(here)), "Cargo.toml")):
    sys.exit(f"cadeloop was imported from the source tree ({here}), not from an installation")


async def app(scope, receive, send):
    await send({"type": "http.response.start", "status": 200, "headers": [(b"content-length", b"2")]})
    await send({"type": "http.response.body", "body": b"ok"})


async def main(loop):
    lid, bound, _fd = loop._core.http_listen("127.0.0.1", 0, app, loop)
    reader, writer = await asyncio.open_connection("127.0.0.1", bound[1])
    writer.write(b"GET /smoke HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n")
    response = await asyncio.wait_for(reader.read(), 10)
    writer.close()
    loop._core.listener_close(lid)
    return response


loop = cadeloop.new_event_loop()
try:
    response = loop.run_until_complete(main(loop))
    backend = loop.stats()["backend"]
finally:
    loop.close()
if not (response.startswith(b"HTTP/1.1 200") and response.endswith(b"ok")):
    sys.exit(f"unexpected response: {response!r}")
print(f"cadeloop {cadeloop.__version__} from {here}: backend {backend}, served a request")
