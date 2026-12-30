"""An unapproved or corrupted native package must never run or leave a key."""

import base64
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer


class Fixture(BaseHTTPRequestHandler):
    code = secrets.token_hex(6).upper()
    pending = None
    served = False

    def log_message(self, *_):
        pass

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        assert self.path == "/worker/pair"
        assert request["native"] is True
        assert len(base64.b64decode(request["public_key"], validate=True)) == 270
        if Fixture.pending is None:
            Fixture.pending = request
            reply = {"code": self.code}
        else:
            assert request == Fixture.pending
            reply = dict.fromkeys(("token", "control", "ca", "certificate", "name"), "test")
            reply["package"] = base64.b64encode(b"unexpected archive").decode()
            Fixture.served = True
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps(reply).encode())


def check(shell, package):
    erl = shutil.which("erl")
    assert erl
    with tempfile.TemporaryDirectory() as temp, HTTPServer(("127.0.0.1", 0), Fixture) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            root = Path(temp, "native worker")
            args = [shell, "-NoProfile", "-NonInteractive", "-File",
                    "packaging/windows/install-native.ps1", "-Server",
                    f"http://localhost:{server.server_port}", "-WorkerHash",
                    hashlib.sha256(package.read_bytes()).hexdigest(),
                    "-ErlPath", erl, "-InstallDir", str(root), "-Foreground"]
            failed = subprocess.run(args, capture_output=True, timeout=75)
            assert Fixture.served and failed.returncode and b"checksum mismatch" in failed.stderr
            assert not root.exists()
            root.mkdir()
            (root / "keep").touch()
            refused = subprocess.run(args, capture_output=True, timeout=20)
            assert refused.returncode and (root / "keep").exists()
        finally:
            server.shutdown()
            thread.join()


if __name__ == "__main__":
    check("powershell.exe" if os.name == "nt" else "pwsh", Path(sys.argv[1]))
