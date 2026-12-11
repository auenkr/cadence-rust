"""Check native compact Frontend JWKS fetching against a local HTTPS fixture."""

import contextlib
import hashlib
import http.server
import os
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


def check_package(root, temporary, evidence, arm, endpoint, server, ca):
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
                "http_proxy", "https_proxy", "all_proxy"):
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
            for case, host, trusted in (
                ("untrusted-ca", "localhost", False),
                ("wrong-host", "127.0.0.1", True),
                ("trusted", "localhost", True),
            ):
                config.write_text(
                    original_yaml.rstrip() + "\nauthorization:\n  oauthAuthorizer:\n"
                    "    enable: true\n    maxJwtTTL: 3600\n    provider:\n"
                    f"      jwksURL: https://{host}:{endpoint}/keys\n"
                )
                case_env = environment.copy()
                if trusted:
                    case_env["SSL_CERT_FILE"] = str(ca)
                log = evidence / f"{arm}-{case}.log"
                before = len(server.requests)
                with run_role(binary, "frontend", work, case_env, log) as frontend:
                    if case == "trusted":
                        wait_listening(frontend, 7833, log)
                        digest = hashlib.sha256(
                            Path(f"/proc/{frontend.pid}/exe").read_bytes()
                        ).hexdigest()
                        assert digest == hashlib.sha256(binary.read_bytes()).hexdigest()
                        assert len(server.requests) == before + 1
                        print(arm, case, server.requests[-1], digest, flush=True)
                    else:
                        assert frontend.wait(timeout=45) != 0
                        assert "creating JWKS from resource:" in log.read_text()
                        assert len(server.requests) == before
                        print(arm, case, "rejected before HTTP", flush=True)


def main():
    temporary, evidence = (Path(arg).resolve() for arg in sys.argv[1:])
    root = Path.cwd()
    key_dir = temporary / "jwks-ca"
    key_dir.mkdir()
    make_certificates(key_dir)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(key_dir / "server.crt", key_dir / "server.key")
    with http.server.ThreadingHTTPServer(("127.0.0.1", 0), JwksHandler) as server:
        server.requests = []
        server.socket = ctx.wrap_socket(server.socket, server_side=True)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            for arm in ("control", "candidate"):
                check_package(root, temporary, evidence, arm, server.server_port,
                              server, key_dir / "ca.crt")
        finally:
            server.shutdown()
            thread.join(timeout=10)


if __name__ == "__main__":
    main()
