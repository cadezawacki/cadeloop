"""HTTPS from certificate files, terminated by rustls (ADR-51).

The engine behavior both TLS backends share runs in test_native_tls.py,
against each of them. These are the parts that are rustls's own: how a
configuration is built from files and settings, client certificates,
ALPN, and serve()/the CLI choosing it.
"""

from __future__ import annotations

import asyncio
import os
import socket
import ssl
import subprocess
import sys
import time

import pytest

trustme = pytest.importorskip("trustme")

import cadeloop  # noqa: E402
from cadeloop.config import Config  # noqa: E402
from cadeloop.server import _server_tls  # noqa: E402
from test_native_tls import write_cert_files  # noqa: E402

pytestmark = pytest.mark.skipif(not cadeloop._core.HAS_RUSTLS, reason="built without rustls")


@pytest.fixture(scope="module")
def pki(tmp_path_factory):
    ca = trustme.CA()
    directory = tmp_path_factory.mktemp("pki")
    certfile, keyfile = write_cert_files(ca.issue_cert("localhost", "127.0.0.1"), directory)
    ca_file = directory / "ca.pem"
    ca.cert_pem.write_to_path(str(ca_file))
    return ca, certfile, keyfile, str(ca_file)


async def echo_app(scope, receive, send):
    if scope["type"] != "http":
        return
    await receive()
    body = f"{scope['scheme']} {scope['path']}".encode()
    headers = [(b"content-length", b"%d" % len(body))]
    await send({"type": "http.response.start", "status": 200, "headers": headers})
    await send({"type": "http.response.body", "body": body})


def _get_over(loop, port, client_ctx):
    async def go():
        reader, writer = await asyncio.open_connection(
            "127.0.0.1", port, ssl=client_ctx, server_hostname="localhost"
        )
        writer.write(b"GET /x HTTP/1.1\r\nhost: localhost\r\nconnection: close\r\n\r\n")
        data = await asyncio.wait_for(reader.read(), 5)
        writer.close()
        return data

    return loop.run_until_complete(go())


def _refused(loop, port, client_ctx):
    """No HTTP answer: the handshake failed, or the server's alert (TLS
    1.3 settles client authentication after the client's first flight)
    ended the connection before one."""
    try:
        return _get_over(loop, port, client_ctx) == b""
    except (ssl.SSLError, ConnectionError, asyncio.IncompleteReadError):
        return True


def _serve_in_loop(tls):
    loop = cadeloop.Loop()
    lid, address, _ = loop._core.http_listen("127.0.0.1", 0, echo_app, loop, tls=tls)
    return loop, lid, address[1]


def test_cert_files_select_rustls_and_openssl_on_request(pki):
    _ca, certfile, keyfile, _ = pki
    tls = _server_tls(Config(ssl_certfile=certfile, ssl_keyfile=keyfile))
    assert isinstance(tls, cadeloop._core.RustlsConfig)
    ctx = _server_tls(Config(ssl_certfile=certfile, ssl_keyfile=keyfile, tls_backend="openssl"))
    assert isinstance(ctx, ssl.SSLContext)


def test_a_combined_pem_file_is_enough(pki, tmp_path):
    """uvicorn's ssl_keyfile is optional when the certificate file holds
    the key as well; the same here."""
    _ca, certfile, keyfile, _ = pki
    combined = tmp_path / "combined.pem"
    combined.write_bytes(open(keyfile, "rb").read() + open(certfile, "rb").read())
    assert isinstance(_server_tls(Config(ssl_certfile=str(combined))), cadeloop._core.RustlsConfig)


def test_settings_that_cannot_work_are_refused():
    with pytest.raises(ValueError, match="without ssl_certfile"):
        Config(ssl_keyfile="k.pem")
    with pytest.raises(ValueError, match="ssl_ca_certs"):
        Config(ssl_certfile="c.pem", ssl_cert_reqs=2)
    with pytest.raises(ValueError, match="rustls does not decrypt"):
        Config(ssl_certfile="c.pem", ssl_keyfile_password="secret")
    Config(ssl_certfile="c.pem", ssl_keyfile_password="secret", tls_backend="openssl")
    with pytest.raises(ValueError, match="tls_backend"):
        Config(ssl_certfile="c.pem", tls_backend="boringssl")
    with pytest.raises(ValueError, match="ssl_cert_reqs"):
        Config(ssl_certfile="c.pem", ssl_ca_certs="ca.pem", ssl_cert_reqs=3)


def test_unusable_files_say_which_and_why(pki, tmp_path):
    _ca, certfile, keyfile, _ = pki
    with pytest.raises(OSError, match="ssl_certfile"):
        cadeloop._core.rustls_server_config(str(tmp_path / "missing.pem"), keyfile)
    with pytest.raises(ValueError, match="ssl_keyfile"):
        cadeloop._core.rustls_server_config(certfile, certfile)  # no key in it
    with pytest.raises(ValueError, match="ssl_certfile"):
        cadeloop._core.rustls_server_config(keyfile, keyfile)  # no certificate in it


@pytest.mark.parametrize("client_auth", ["required", "optional"])
def test_client_certificates(pki, client_auth):
    ca, certfile, keyfile, ca_file = pki
    tls = cadeloop._core.rustls_server_config(certfile, keyfile, ca_certs=ca_file, client_auth=client_auth)
    loop, lid, port = _serve_in_loop(tls)
    try:
        with_cert = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ca.configure_trust(with_cert)
        ca.issue_cert("client@example.test").configure_cert(with_cert)
        assert _get_over(loop, port, with_cert).endswith(b"https /x")

        without = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ca.configure_trust(without)
        if client_auth == "optional":
            assert _get_over(loop, port, without).endswith(b"https /x")
        else:
            assert _refused(loop, port, without)

        # A certificate from a CA the server does not trust: refused either way.
        stranger = trustme.CA()
        foreign = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ca.configure_trust(foreign)
        stranger.issue_cert("client@elsewhere.test").configure_cert(foreign)
        assert _refused(loop, port, foreign)
    finally:
        loop._core.listener_close(lid)
        loop.close()


def test_only_http11_is_offered(pki):
    """The engine speaks HTTP/1.1 only: a client that will take h2 and
    nothing else is refused at the handshake, and one that offers both
    gets http/1.1."""
    ca, certfile, keyfile, _ = pki
    loop, lid, port = _serve_in_loop(cadeloop._core.rustls_server_config(certfile, keyfile))
    try:
        h2_only = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ca.configure_trust(h2_only)
        h2_only.set_alpn_protocols(["h2"])
        assert _refused(loop, port, h2_only)

        both = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ca.configure_trust(both)
        both.set_alpn_protocols(["h2", "http/1.1"])

        async def negotiated():
            reader, writer = await asyncio.open_connection(
                "127.0.0.1", port, ssl=both, server_hostname="localhost"
            )
            chosen = writer.get_extra_info("ssl_object").selected_alpn_protocol()
            writer.close()
            return chosen

        assert loop.run_until_complete(negotiated()) == "http/1.1"
    finally:
        loop._core.listener_close(lid)
        loop.close()


def test_tls12_clients_are_served(pki):
    ca, certfile, keyfile, _ = pki
    loop, lid, port = _serve_in_loop(cadeloop._core.rustls_server_config(certfile, keyfile))
    try:
        tls12 = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        ca.configure_trust(tls12)
        tls12.maximum_version = ssl.TLSVersion.TLSv1_2
        assert _get_over(loop, port, tls12).endswith(b"https /x")
    finally:
        loop._core.listener_close(lid)
        loop.close()


def test_the_cli_serves_https_from_certificate_files(pki, tmp_path):
    ca, certfile, keyfile, _ = pki
    (tmp_path / "tlsapp.py").write_text(
        "async def app(scope, receive, send):\n"
        "    if scope['type'] != 'http':\n"
        "        return\n"
        "    await send({'type': 'http.response.start', 'status': 200, 'headers': []})\n"
        "    await send({'type': 'http.response.body', 'body': scope['scheme'].encode()})\n"
    )
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    env = dict(os.environ)
    pkg = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "python"))
    env["PYTHONPATH"] = os.pathsep.join([str(tmp_path), pkg, env.get("PYTHONPATH", "")])
    proc = subprocess.Popen(
        [sys.executable, "-m", "cadeloop", "tlsapp:app", "--port", str(port),
         "--ssl-certfile", certfile, "--ssl-keyfile", keyfile],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    client = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ca.configure_trust(client)
    try:
        deadline = time.monotonic() + 15
        while True:
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=2) as raw:
                    with client.wrap_socket(raw, server_hostname="localhost") as tls:
                        tls.sendall(b"GET / HTTP/1.1\r\nhost: localhost\r\nconnection: close\r\n\r\n")
                        reply = b""
                        while chunk := tls.recv(4096):
                            reply += chunk
                break
            except (OSError, ssl.SSLError):
                if time.monotonic() > deadline or proc.poll() is not None:
                    proc.kill()
                    raise AssertionError(f"no HTTPS server came up: {proc.communicate()[0]}") from None
                time.sleep(0.1)
        assert reply.startswith(b"HTTP/1.1 200") and reply.endswith(b"https"), reply
    finally:
        proc.terminate()
        proc.wait(10)


def test_https_crosses_the_spawn_worker_boundary(pki, tmp_path):
    """An SSLContext cannot be sent to a spawned worker (the Windows
    multi-worker model), so serve(ssl=...) refused workers > 1 there.
    Certificate files can: each worker loads them itself."""
    ca, certfile, keyfile, _ = pki
    (tmp_path / "spawnapp.py").write_text(
        "import os\n"
        "async def app(scope, receive, send):\n"
        "    if scope['type'] != 'http':\n"
        "        return\n"
        "    await send({'type': 'http.response.start', 'status': 200, 'headers': []})\n"
        "    await send({'type': 'http.response.body', 'body': str(os.getpid()).encode()})\n"
    )
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    env = dict(os.environ)
    pkg = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "python"))
    env["PYTHONPATH"] = os.pathsep.join([str(tmp_path), pkg, env.get("PYTHONPATH", "")])
    driver = (
        "from cadeloop.server import _serve_multi_spawn\n"
        "from cadeloop.config import Config\n"
        f"_serve_multi_spawn('spawnapp:app', '127.0.0.1', {port}, "
        f"Config(workers=2, grace=2.0, ssl_certfile={certfile!r}, ssl_keyfile={keyfile!r}), 2)\n"
    )
    proc = subprocess.Popen([sys.executable, "-c", driver], env=env)
    client = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    ca.configure_trust(client)

    def get():
        with socket.create_connection(("127.0.0.1", port), timeout=2) as raw:
            with client.wrap_socket(raw, server_hostname="localhost") as tls:
                tls.sendall(b"GET / HTTP/1.1\r\nhost: localhost\r\nconnection: close\r\n\r\n")
                reply = b""
                while chunk := tls.recv(4096):
                    reply += chunk
        return reply.split(b"\r\n\r\n", 1)[1]

    try:
        deadline = time.monotonic() + 15
        pids = set()
        while not pids:
            try:
                pids.add(get())
            except (OSError, ssl.SSLError):
                if time.monotonic() > deadline or proc.poll() is not None:
                    raise AssertionError("the spawn pool never served HTTPS") from None
                time.sleep(0.2)
        for _ in range(7):
            pids.add(get())
        assert len(pids) == 2, pids  # both workers terminated TLS
    finally:
        proc.terminate()
        proc.wait(15)
