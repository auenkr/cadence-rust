"""Check native compact Frontend JWKS fetching against a local HTTPS fixture."""

import contextlib
import hashlib
import http.server
import os
import select
from pathlib import Path
import shutil
import socket
import ssl
import subprocess
import sys
import threading
import time


def openssl(*args, cwd):
    subprocess.run(
        ["openssl", *args], cwd=cwd, check=True, capture_output=True, timeout=15
    )


def make_certificates(work):
    openssl(
        "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
        "-subj", "/CN=Cadence CI JWKS CA", "-keyout", "ca.key", "-out", "ca.crt",
        "-addext", "basicConstraints=critical,CA:TRUE", cwd=work,
    )
    openssl(
        "req", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=localhost",
        "-keyout", "server.key", "-out", "server.csr", cwd=work,
    )
    (work / "server.ext").write_text(
        "basicConstraints=critical,CA:FALSE\n"
        "subjectAltName=DNS:localhost\n"
        "extendedKeyUsage=serverAuth\n"
    )
    openssl(
        "x509", "-req", "-days", "1", "-in", "server.csr",
        "-CA", "ca.crt", "-CAkey", "ca.key", "-CAcreateserial",
        "-extfile", "server.ext", "-out", "server.crt", cwd=work,
    )


class JwksHandler(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path != "/keys":
            self.send_error(404)
            return
        body = b'{"keys":[]}'
        self.server.requests.append(self.connection.version())
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class JwksProxy(http.server.BaseHTTPRequestHandler):
    def do_CONNECT(self):
        target = f"localhost:{self.server.jwks_port}"
        if self.path != target:
            self.send_error(403)
            return
        self.server.tunnels.append(self.path)
        with socket.create_connection(("127.0.0.1", self.server.jwks_port), timeout=5) as upstream:
            self.send_response_only(200)
            self.end_headers()
            connections = {self.connection: upstream, upstream: self.connection}
            while True:
                readable, _, _ = select.select(list(connections), [], [], 5)
                if not readable:
                    return
                for stream in readable:
                    try:
                        data = stream.recv(65536)
                        if not data:
                            return
                        connections[stream].sendall(data)
                    except (ConnectionError, TimeoutError):
                        return


@contextlib.contextmanager
def serve_fixture(server):
    with server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield server
        finally:
            server.shutdown()
            thread.join(timeout=10)


def tls_server(key_dir, version):
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.minimum_version = ctx.maximum_version = version
    ctx.load_cert_chain(key_dir / "server.crt", key_dir / "server.key")
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), JwksHandler)
    server.requests = []
    server.socket = ctx.wrap_socket(server.socket, server_side=True)
    return server


@contextlib.contextmanager
def run_role(binary, role, work, environment, log_path):
    with log_path.open("wb") as log:
        process = subprocess.Popen(
            [str(binary), "--root", str(work), "--env", "development", "--zone",
             "sqlite", "start", "--services", role],
            cwd=work, env=environment, stdout=log, stderr=subprocess.STDOUT,
        )
        try:
            yield process
        finally:
            if process.poll() is None:
                process.kill()
            process.wait(timeout=10)


def wait_listening(process, port, log):
    for _ in range(120):
        if process.poll() is not None:
            raise RuntimeError(f"role exited during startup; see {log.name}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.25)
    raise TimeoutError(f"role did not listen on port {port}; see {log.name}")


def check_package(root, temporary, evidence, arm, tls12, tls13, proxy, ca):
    work = temporary / f"jwks-{arm}"
    work.mkdir()
    shutil.copytree(root / "go/config", work / "config")
    schema_tool = temporary / "cadence-sql-tool"
    with (evidence / f"{arm}-schema.log").open("wb") as log:
        for suffix, schema in (("", "cadence"), ("_visibility", "visibility")):
            command = [str(schema_tool), "-pl", "sqlite", "--db", f"cadence{suffix}.db"]
            schema_dir = root / "go/schema/sqlite" / schema / "versioned"
            for args in (["setup", "-v", "0.0"], ["update-schema", "-d", str(schema_dir)]):
                subprocess.run(command + args, cwd=work, stdout=log, stderr=log,
                               check=True, timeout=30)

    environment = os.environ.copy()
    for key in ("SSL_CERT_FILE", "SSL_CERT_DIR", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY",
                "http_proxy", "https_proxy", "all_proxy", "NO_PROXY", "no_proxy"):
        environment.pop(key, None)
    config = work / "config/development_sqlite.yaml"
    original_yaml = config.read_text()
    binary = temporary / arm / "cadence-server-real"
    history_log = evidence / f"{arm}-history.log"
    matching_log = evidence / f"{arm}-matching.log"
    with run_role(temporary / arm / "cadence-history", "history", work, environment, history_log) as history:
        wait_listening(history, 7934, history_log)
        with run_role(binary, "matching", work, environment, matching_log) as matching:
            wait_listening(matching, 7935, matching_log)
            for case, host, server, trusted, proxy_mode, positive in (
                ("untrusted-ca", "localhost", tls13, False, None, False),
                ("wrong-host", "127.0.0.1", tls13, True, None, False),
                ("trusted-tls13", "localhost", tls13, True, None, True),
                ("trusted-tls12", "localhost", tls12, True, None, True),
                ("trusted-via-proxy", "localhost", tls12, True, "connect", True),
                ("trusted-proxy-bypass", "localhost", tls12, True, "bypass", True),
                ("untrusted-via-proxy", "localhost", tls12, False, "connect", False),
            ):
                config.write_text(
                    original_yaml.rstrip() + "\nauthorization:\n  oauthAuthorizer:\n"
                    "    enable: true\n    maxJwtTTL: 3600\n    provider:\n"
                    f"      jwksURL: https://{host}:{server.server_port}/keys\n"
                )
                case_env = environment.copy()
                if trusted:
                    case_env["SSL_CERT_FILE"] = str(ca)
                if proxy_mode:
                    case_env["HTTPS_PROXY"] = f"http://127.0.0.1:{proxy.server_port}"
                    if proxy_mode == "bypass":
                        case_env["NO_PROXY"] = "localhost"
                log = evidence / f"{arm}-{case}.log"
                before = len(server.requests)
                tunnels_before = len(proxy.tunnels)
                with run_role(binary, "frontend", work, case_env, log) as frontend:
                    if positive:
                        wait_listening(frontend, 7833, log)
                        digest = hashlib.sha256(
                            Path(f"/proc/{frontend.pid}/exe").read_bytes()
                        ).hexdigest()
                        assert digest == hashlib.sha256(binary.read_bytes()).hexdigest()
                        tls = "TLSv1.2" if server is tls12 else "TLSv1.3"
                        assert server.requests[before:] == [tls], (arm, case, server.requests[before:])
                        print(arm, case, tls, digest, flush=True)
                    else:
                        assert frontend.wait(timeout=45) != 0
                        assert "creating JWKS from resource:" in log.read_text()
                        assert len(server.requests) == before
                        print(arm, case, "rejected before HTTP", flush=True)
                tunnels = proxy.tunnels[tunnels_before:]
                if proxy_mode == "connect":
                    assert tunnels == [f"localhost:{tls12.server_port}"], (arm, case, tunnels)
                else:
                    assert not tunnels, (arm, case, tunnels)



def main():
    temporary, evidence = (Path(arg).resolve() for arg in sys.argv[1:])
    root = Path.cwd()
    key_dir = temporary / "jwks-ca"
    key_dir.mkdir()
    make_certificates(key_dir)
    with (
        serve_fixture(tls_server(key_dir, ssl.TLSVersion.TLSv1_2)) as tls12,
        serve_fixture(tls_server(key_dir, ssl.TLSVersion.TLSv1_3)) as tls13,
        serve_fixture(http.server.ThreadingHTTPServer(("127.0.0.1", 0), JwksProxy)) as proxy,
    ):
        proxy.jwks_port = tls12.server_port
        proxy.tunnels = []
        for arm in ("control", "candidate"):
            check_package(root, temporary, evidence, arm, tls12, tls13, proxy, key_dir / "ca.crt")


if __name__ == "__main__":
    main()
