"""Exercise the generated release without installing a service."""

import base64
from contextlib import closing, contextmanager, ExitStack
import hashlib
import http.client
import http.server
import threading
import json
import os
from pathlib import Path
import secrets
import shutil
import socket
import ssl
import subprocess
import sys
import tempfile
import time


def check_dump_destination(command):
    # A disposable VM exits through the actual crash handler. Direct its
    # bounded output to a pipe and discard it without logging any contents.
    if not hasattr(os, "mkfifo"):
        return
    core, = Path(command).parents[1].glob("lib/edl_core-*/ebin")
    with tempfile.TemporaryDirectory() as work:
        log = Path(work, "logs")
        log.mkdir()
        pipe = log / "erl_crash.dump"
        os.mkfifo(pipe, 0o600)
        fd = os.open(pipe, os.O_RDWR | os.O_NONBLOCK)
        try:
            env = {k: v for k, v in os.environ.items() if k in ("PATH", "HOME", "TMPDIR")}
            env.update(ERL_CRASH_DUMP_BYTES="512", EDL_LOG_DIR=str(log))
            expr = ('ok = edl_config:apply(), ok = edl_config:configure_logging(), '
                    'erlang:halt("isolated-check").')
            probe = subprocess.run(["erl", "-noshell", "-pa", str(core), "-eval", expr],
                                   cwd=work, env=env, timeout=20,
                                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            if not probe.returncode or not os.read(fd, 512):
                raise RuntimeError("release dump destination failed")
        except BlockingIOError:
            raise RuntimeError("release dump destination failed") from None
        finally:
            os.close(fd)
    print("release dump destination passed", flush=True)


def check_console(command, env):
    # Feed one expression, then EOF. A pipe avoids terminal control
    # sequences and keeps the shell banner out of the test log.
    expression = b'io:format("edl_console_~p~n",[is_pid(whereis(edl_api_http))]).\n'
    shell = subprocess.run(
        [command, "remote_console"], env={**env, "TERM": "dumb"},
        input=expression, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        timeout=25,
    )
    if b"edl_console_true" not in shell.stdout:
        raise RuntimeError("release remote console failed")


def check_logging(command, work, options):
    # Exercise the actual configured threshold. Sync each batch to avoid
    # relying on overload dropping or on a particular formatter line cap.
    expression = (
        'true = group_leader(whereis(user),self()), '
        'warning = maps:get(level,logger:get_primary_config()), '
        '{ok,#{config := #{max_no_bytes := Bytes}}} = logger:get_handler_config(edl_file), '
        # Keep the production wrap threshold. Disable burst suppression on
        # this isolated handler while filling a log in a few seconds.
        'ok = logger:update_handler_config(edl_file,config,#{burst_limit_enable => false}), '
        'Line = lists:duplicate(800,97), '
        'lists:foreach(fun(_) -> '
        'lists:foreach(fun(_) -> logger:warning("~s",[Line]) end,lists:seq(1,32)), '
        'ok = logger_disk_log_h:filesync(edl_file), timer:sleep(2) end,lists:seq(1,Bytes div 16000+1)), '
        'timer:sleep(200), logger:info("edl_level_ignored"), logger:warning("edl_level_visible"), '
        'ok = logger_disk_log_h:filesync(edl_file), log_test_complete.'
    )
    result = subprocess.run([command, "eval", expression], timeout=60,
                            **{**options, "stdout": subprocess.PIPE})
    if result.returncode or b"log_test_complete" not in result.stdout:
        raise RuntimeError("release logging check failed")
    logs = [p for p in Path(work).glob("edl.log.*") if p.suffix[1:].isdigit()]
    data = b"".join(p.read_bytes() for p in logs)
    if not logs:
        raise RuntimeError("release log files missing")
    if b"edl_level_visible" not in data:
        raise RuntimeError("release warning missing")
    if b"edl_level_ignored" in data:
        raise RuntimeError("release filtered message present")
    if len(logs) < 2:
        raise RuntimeError("release log rotation failed")


def ftp_origin(listener, host, ftp_data, transfers=None, strict_tls=None):
    conn, _ = listener.accept()
    with conn:
        conn.settimeout(10)
        conn.sendall(b"220 ready\r\n")
        if strict_tls is None:
            return ftp_session(conn, host, ftp_data, transfers)
        with conn.makefile("rb") as stream:
            if stream.readline(128) != b"AUTH TLS\r\n":
                raise RuntimeError("release FTPS upgrade missing")
        conn.sendall(b"234 proceed\r\n")
        with strict_tls.wrap_socket(conn, server_side=True) as control:
            ftp_session(control, host, ftp_data, transfers, strict_tls)


def ftp_session(conn, host, ftp_data, transfers, strict_tls=None):
    with conn.makefile("rb") as commands, socket.socket() as raw:
        raw.bind((host, 0))
        raw.listen()
        raw.settimeout(10)
        replies = {b"PBSZ": "200 ok", b"PROT": "200 ok", b"USER": "230 ok", b"TYPE": "200 ok", b"CWD": "250 ok",
                   b"SIZE": f"213 {len(ftp_data)}",
                   b"EPSV": f"229 (|||{raw.getsockname()[1]}|)"}
        for line in commands:
            op = line.split()[0]
            if op == b"RETR":
                if transfers is not None:
                    transfers.append(op)
                conn.sendall(b"150 ok\r\n")
                stream, _ = raw.accept()
                with stream:
                    if strict_tls is None:
                        stream.sendall(ftp_data)
                    else:
                        stream.settimeout(10)
                        with strict_tls.wrap_socket(stream, server_side=True) as secure:
                            if not secure.session_reused:
                                raise RuntimeError("release FTPS control session was not resumed")
                            if conn.version() == "TLSv1.2" and (
                                    not conn.session.id or secure.session.id != conn.session.id):
                                raise RuntimeError("release FTPS control session ID mismatch")
                            secure.sendall(ftp_data)
                            # Send close_notify without waiting for the peer
                            # to close before it receives the 226 reply.
                            secure.setblocking(False)
                            try:
                                secure.unwrap().close()
                            except ssl.SSLWantReadError:
                                pass
                conn.sendall(b"226 done\r\n")
                break
            conn.sendall((replies.get(op, "500 invalid") + "\r\n").encode())


def check_fleet(command, work, host, tls, options, enrollment_only=False):
    # Use two independent releases and a real origin. Keep all test
    # credentials, generated TLS state and downloaded bytes ephemeral.
    def free_port():
        with socket.socket() as listener:
            listener.bind((host, 0))
            return listener.getsockname()[1]

    control, member, mesh = free_port(), free_port(), free_port()
    token = secrets.token_hex(32)
    join = Path(tls, "initial.token").read_text(encoding="ascii")
    processes = []
    bundle = str(Path(tls, "bundle-worker"))
    replay = Path(work, "replay.key")
    replay.write_bytes(os.urandom(32))
    rules = Path(work, "rules.json")
    rules.write_text(json.dumps([{"match": {"host_suffix": "localhost"}, "node": "reader"}]),
                     encoding="utf-8")
    address = f"localhost:{mesh}"

    def launch(name, port, identity, **settings):
        state = Path(work, name)
        fresh = not state.exists()
        state.mkdir(exist_ok=True)
        args = state / "vm.args"
        args.write_text(
            f"-name edl_{name}_{os.getpid()}@{host}\n"
            f"-setcookie {secrets.token_hex(32)}\n"
            "-kernel inet_dist_use_interface {127,0,0,1}\n",
            encoding="ascii",
        )
        role = "control" if name == "control" else "node"
        if role == "control":
            settings["EDL_FLEET_EGRESS_RULES_FILE"] = str(rules)
            if not enrollment_only:
                settings["EDL_FLEET_REPLAY_KEY_FILE"] = str(replay)
        if role == "node":
            settings.update(EDL_FLEET_DATA_ENABLED="true", EDL_FLEET_DATA_PORT=str(free_port()))
        env = dict(options["env"], VMARGS_PATH=str(args), EDL_ROLE=role,
                   EDL_FLEET_ENABLED="true", EDL_FLEET_TLS_DIR=identity,
                   EDL_API_TOKEN=token, EDL_API_PORT=str(port),
                   EDL_STATE_DIR=str(state), EDL_DOWNLOAD_DIR=str(state),
                   EDL_LOG_DIR=str(state), **settings)
        if name == "node" and fresh:
            enroll = [command, "fleet", "join", "--dir", identity,
                      "--name", "worker", "--control", address]
            setup = dict(options, env=dict(env, EDL_FLEET_JOIN_TOKEN=join))
            if subprocess.run(enroll, timeout=40, **setup).returncode:
                raise RuntimeError("release fleet join failed")
        start = [command, "foreground"]
        if enrollment_only:
            # Use the release boot script directly to keep the VM as the
            # child process on Windows. Terminating cmd would orphan it.
            release = Path(command).parent.parent
            versions = release / "releases"
            erts, version = (versions / "start_erl.data").read_text().split()
            boot = versions / version
            erl = release / ("erts-" + erts) / "bin" / ("erl.exe" if os.name == "nt" else "erl")
            start = [str(erl), "-noshell", "-noinput", "-boot", str(boot / "start"),
                     "-boot_var", "SYSTEM_LIB_DIR", str(release / "lib"),
                     "-config", str(boot / "sys.config"), "-args_file", str(args)]
        proc = subprocess.Popen(start, **dict(options, env=env))
        processes.append(proc)
        return proc

    def request(port, path, body=None, method=None, expected=None, proof=None):
        conn = http.client.HTTPConnection(host, port, timeout=6)
        try:
            headers = {"Authorization": "Bearer " + token, "Content-Type": "application/json"}
            if proof is not None:
                headers["X-EDL-File-Check"] = proof
            conn.request(method or ("GET" if body is None else "POST"), "/api/" + path,
                         None if body is None else json.dumps(body), headers)
            response = conn.getresponse()
            if expected is not None:
                if response.status != expected:
                    raise RuntimeError(f"expected {expected}, received {response.status}")
                return
            if response.status == 204:
                return None
            if response.status not in (200, 201):
                action = "add" if body and "torrent" in body else "request"
                raise RuntimeError(f"release fleet API {action} failed with {response.status}")
            return json.load(response)
        finally:
            conn.close()

    def until(check, label):
        for _ in range(120):
            try:
                result = check()
                if result:
                    return result
            except (OSError, http.client.HTTPException):
                pass
            time.sleep(0.2)
        raise RuntimeError("release fleet " + label + " failed")

    data = bytes(range(256)) * 4096
    requests = []
    private_values = [os.urandom(18).hex() for _ in range(2)]
    private_headers = {"authorization": "Bearer " + private_values[0],
                       "cookie": "session=" + private_values[1]}
    observed = []

    class Origin(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def private(self):
            if self.path not in ("/private.bin", "/follow.bin", "/other.bin", "/target.bin"):
                return False
            expected = self.path != "/target.bin"
            correct = all(self.headers.get(k) == (v if expected else None)
                          for k, v in private_headers.items())
            agent = "fixture" if expected else "edl"
            correct = correct and self.headers.get_all("User-Agent") == [agent]
            observed.append((self.path, self.command, correct))
            if not correct:
                self.send_error(403)
            elif self.path in ("/private.bin", "/other.bin"):
                self.send_response(302)
                destination = "/follow.bin" if self.path == "/private.bin" else redirected
                self.send_header("Location", destination)
                self.end_headers()
            elif self.path == "/target.bin":
                if self.command == "HEAD":
                    self.send_error(405)
                else:
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(data)))
                    self.end_headers()
                    self.wfile.write(data)
            elif self.command == "HEAD":
                self.send_response(200)
                self.metadata()
            elif self.headers.get("Range") != f"bytes=0-{len(data)-1}":
                self.send_error(416)
            elif observed.count(("/follow.bin", "GET", True)) == 1:
                self.send_error(503)
            else:
                self.send_response(206)
                self.send_header("Content-Range", f"bytes 0-{len(data)-1}/{len(data)}")
                self.metadata()
                self.wfile.write(data)
            return True

        def do_HEAD(self):
            if self.private():
                return
            if self.path == "/failed.bin":
                self.send_error(404)
                return
            self.send_response(200)
            self.metadata(2 if self.path == "/tunnel.bin" else 1)

        def metadata(self, chunks=1):
            self.send_header("Content-Length", str(chunks * len(data)))
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("ETag", '"fleet"')
            self.end_headers()

        def do_GET(self):
            if self.private():
                return
            requests.append(self.headers.get("Range"))
            if len(requests) != 1:
                self.send_error(503)
                return
            self.send_response(206)
            offset = len(data) if self.path == "/tunnel.bin" else 0
            end = offset + len(data)
            self.send_header("Content-Range", f"bytes {offset}-{end-1}/{end}")
            self.metadata()
            self.wfile.write(data)

    try:
        controller = launch("control", control, tls, EDL_API_TRUSTED_PROXY="true",
               EDL_FLEET_CONTROL_LISTEN=f"{host}:{mesh}")
        until(lambda: request(control, "health"), "control start")
        worker = launch("node", member, bundle, EDL_HTTPS_CA_FILE=str(Path(tls, "ca.pem")))
        nodes = until(lambda: [n for n in request(control, "fleet/nodes")["nodes"]
                               if n["connected"]], "member start")
        if not nodes[0].get("local_queue"):
            raise RuntimeError("release worker queue capability missing")
        node_id = nodes[0]["id"]
        if enrollment_only:
            path = "fleet/nodes/" + node_id
            request(control, path, {"drained": True}, "PATCH")
            worker.terminate()
            worker.wait(timeout=15)
            until(lambda: not request(control, path)["connected"], "member exit")
            launch("node", member, bundle)
            current = until(lambda: [n for n in request(control, "fleet/nodes")["nodes"]
                                     if n["connected"]], "member rejoin")
            if len(current) != 1 or current[0]["id"] != node_id or not current[0]["drained"]:
                raise RuntimeError("member identity or drain state lost")
            print("release fleet enrollment and reconnect passed", flush=True)
            return
        # Each context sees a single control/data pair. TLS 1.2 uses
        # cached session IDs and TLS 1.3 requires a fresh session ticket.
        for version in (ssl.TLSVersion.TLSv1_2, ssl.TLSVersion.TLSv1_3):
            strict = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            strict.minimum_version = strict.maximum_version = version
            if version == ssl.TLSVersion.TLSv1_2:
                strict.options |= ssl.OP_NO_TICKET
            strict.load_cert_chain(Path(tls, "node.pem"), Path(tls, "node-key.pem"))
            with socket.socket() as listener:
                listener.bind((host, 0))
                listener.listen()
                listener.settimeout(15)
                source = f"ftps://localhost:{listener.getsockname()[1]}/strict-{version.name}.bin"
                task = request(member, "downloads", {"url": source, "seed_to_fleet": False})
                target = "downloads/" + task["id"]
                ftp_origin(listener, host, data, strict_tls=strict)
                until(lambda: request(member, target)["state"] == "completed", "FTPS transfer")
                if Path(work, "node", f"strict-{version.name}.bin").read_bytes() != data:
                    raise RuntimeError("release FTPS content mismatch")
                # Once adopted, remove through control so reconciliation
                # distinguishes intentional removal from a lost member task.
                until(lambda: any(d["id"] == task["id"] for d in
                                  request(control, "downloads")["downloads"]), "FTPS adoption")
                request(control, target, method="DELETE")
                until(lambda: not request(control, "downloads")["downloads"], "FTPS removal")
                print(f"release strict FTPS {version.name} session reuse passed", flush=True)
        with http.server.ThreadingHTTPServer((host, 0), Origin) as server:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                url = f"http://{host}:{server.server_port}/sample.bin"
                task = request(control, "downloads", {
                    "node": node_id, "url": url,
                    "checksum": "sha256:" + hashlib.sha256(data).hexdigest(),
                })
                target = "downloads/" + task["id"]
                until(lambda: request(control, target)["state"] == "completed", "transfer")
                if request(member, target)["state"] != "completed":
                    raise RuntimeError("release fleet member task missing")
                if (Path(work, "node", "sample.bin").read_bytes() != data or
                        Path(work, "control", "sample.bin").exists()):
                    raise RuntimeError("release fleet ownership failed")
                issue = [command, "fleet", "issue", "--name", "reader", "--dir", tls]
                if subprocess.run(issue, timeout=45, **options).returncode:
                    raise RuntimeError("release reader issue failed")
                proxy_port = free_port()
                reader = free_port()
                ticket = request(control, "fleet/tokens", {})["token"]
                second = launch("reader", reader, str(Path(tls, "bundle-reader")),
                                EDL_HTTPS_CA_FILE=str(Path(tls, "ca.pem")),
                                EDL_FLEET_NAME="reader", EDL_CONTROL_ADDR=address, EDL_MAX_UPLOAD_RATE="768",
                                EDL_FLEET_DATA_BIND="::1", EDL_FLEET_PROXY_PORTS=str(proxy_port),
                                EDL_FLEET_JOIN_TOKEN=ticket)
                other = until(lambda: [n for n in request(control, "fleet/nodes")["nodes"]
                                        if n["connected"] and n["id"] != node_id], "second member")[0]
                request(reader, "downloads", {"url": url, "seed_to_fleet": False})
                until(lambda: request(reader, target)["state"] == "completed", "managed transfer")
                if len(requests) != 1 or Path(work, "reader", "sample.bin").read_bytes() != data:
                    raise RuntimeError("release managed origin isolation failed")
                request(reader, target, method="DELETE")
                until(lambda: len(request(control, "downloads")["downloads"]) == 1, "withdrawal")
                requests.clear()
                with http.server.ThreadingHTTPServer((host, proxy_port), Origin) as https:
                    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
                    ctx.load_cert_chain(Path(tls, "node.pem"), Path(tls, "node-key.pem"))
                    https.socket = ctx.wrap_socket(https.socket, server_side=True)
                    serving = threading.Thread(target=https.serve_forever, daemon=True)
                    serving.start()
                    try:
                        source = f"https://localhost:{proxy_port}/tunnel.bin"
                        if not other.get("http_headers") or not other.get("torrent_parts"):
                            raise RuntimeError("release worker capabilities failed")
                        with http.server.ThreadingHTTPServer((host, 0), Origin) as cdn:
                            cdn.socket = ctx.wrap_socket(cdn.socket, server_side=True)
                            redirected = f"https://localhost:{cdn.server_port}/target.bin"
                            background = threading.Thread(target=cdn.serve_forever, daemon=True)
                            background.start()
                            try:
                                for name in ("private.bin", "other.bin"):
                                    body = {"node": other["id"], "http_headers": private_headers,
                                            "url": source.replace("tunnel.bin", name)}
                                    body["http_headers"] = {**private_headers, "User-Agent": "fixture"}
                                    if name == "private.bin":
                                        body["remember_credentials"] = True
                                    private_task = request(control, "downloads", body)
                                    path = "downloads/" + private_task["id"]
                                    until(lambda: request(control, path)["state"] in ("completed", "error"),
                                          "authenticated transfer")
                                    result = request(control, path)
                                    if result["state"] != "completed":
                                        raise RuntimeError("release private " + name + " failed")
                                    if result.get("restartable") != (name == "private.bin"):
                                        raise RuntimeError("release credential opt-in failed")
                                    public = json.dumps([private_task, result, request(reader, path)])
                                    if (any(v in public for v in private_values)
                                            or Path(work, "reader", name).read_bytes() != data):
                                        raise RuntimeError("release private response failed")
                                    request(control, path, method="DELETE")
                                if (not all(row[2] for row in observed)
                                        or observed.count(("/follow.bin", "GET", True)) != 2
                                        or ("/target.bin", "GET", True) not in observed):
                                    raise RuntimeError("release HTTP header scope failed")
                                print("release authenticated HTTPS retry and redirects passed", flush=True)
                            finally:
                                cdn.shutdown()
                                background.join()
                        # A valid pre-interruption checkpoint must survive
                        # placement. Only the missing range may reach HTTPS.
                        previous = data[::-1]
                        target_file = Path(work, "node", "tunnel.bin")
                        target_file.write_bytes(previous)
                        checkpoint = target_file.parent / (hashlib.sha1(source.encode()).hexdigest() + ".json")
                        checkpoint.write_text(json.dumps({
                            "v": 2, "chunks": 2, "chunk_size": len(data), "done": [0],
                            "size": 2 * len(data), "validator": '"fleet"', "file": str(target_file),
                            "url_hash": hashlib.sha256(source.encode()).hexdigest(),
                        }), encoding="utf-8")
                        proxied = request(control, "downloads", {
                            "node": node_id, "url": source,
                            "checksum": "sha256:" + hashlib.sha256(previous + data).hexdigest()})
                        if (proxied.get("delegated_to") != other["id"] or
                                proxied.get("delegation_rule", {}).get("index") != 1):
                            raise RuntimeError("release egress rule failed")
                        local = "downloads/" + proxied["id"]
                        until(lambda: request(control, local)["state"] in ("completed", "error"), "HTTPS tunnel")
                        if (request(control, local)["state"] != "completed" or
                                target_file.read_bytes() != previous + data or
                                Path(work, "reader", "tunnel.bin").exists() or
                                requests != [f"bytes={len(data)}-{2*len(data)-1}"]):
                            raise RuntimeError("release HTTPS tunnel storage failed")
                        request(control, local, method="DELETE")
                        blocked = request(control, "downloads", {
                            "node": node_id, "url": f"http://localhost:{server.server_port}/blocked.bin"})
                        denied = "downloads/" + blocked["id"]
                        until(lambda: request(control, denied)["state"] == "error", "port restriction")
                        if len(requests) != 1:
                            raise RuntimeError("release proxy port restriction failed")
                        request(control, denied, method="DELETE")
                        print("release delegated HTTPS resume and port check passed", flush=True)
                    finally:
                        https.shutdown()
                        serving.join()
                def fetch_file(source, name, protocol, content):
                    result = request(control, "downloads", {"node": node_id, "url": source,
                                     "delegate_to": other["id"], "delegate_mode": "transfer"})
                    path = "downloads/" + result["id"]
                    if protocol == "ftp":
                        progress = Path(work, "node", result["id"] + ".json")
                        until(lambda: progress.exists() and json.loads(progress.read_bytes())["done"],
                              "first verified FTP chunk")
                        request(control, path + "/pause", {})
                        until(lambda: request(control, path)["state"] == "paused", "fetch pause")
                        saved = json.loads(progress.read_bytes())
                        if (saved.get("delegated_from") != other["id"] or
                                not 0 < len(saved["done"]) < saved["chunks"] or
                                not saved.get("fleet_key", "").startswith("sha256:")):
                            raise RuntimeError("release invalid fetch checkpoint")
                        request(control, path + "/resume", {})
                    until(lambda: request(control, path)["state"] in ("completed", "error"), protocol + " fetch")
                    status = request(control, path)
                    if (status["state"] != "completed" or status["protocol"] != protocol or
                            Path(work, "node", name).read_bytes() != content or
                            Path(work, "reader", name).read_bytes() != content):
                        raise RuntimeError("release " + protocol + " transfer content failed")
                    request(control, path, method="DELETE")

                requests.clear()
                fetch_file(url.replace("sample.bin", "fetch.bin"), "fetch.bin", "http", data)
                if len(requests) != 1:
                    raise RuntimeError("release fetch-back used origin")
                failed = request(control, "downloads", {
                    "node": node_id, "url": url.replace("sample.bin", "failed.bin"),
                    "delegate_to": other["id"], "delegate_mode": "transfer"})
                failure = "downloads/" + failed["id"]
                until(lambda: request(control, failure).get("error") == "delegate_lost", "failed executor")
                until(lambda: request(member, failure)["state"] == "error", "owner notification")
                request(control, failure, method="DELETE")
                print("release executor task failure passed", flush=True)
                ftp_data = data * 4 + b"last"

                with socket.socket() as listener:
                    listener.bind((host, 0))
                    listener.listen()
                    listener.settimeout(10)
                    ftp = threading.Thread(target=ftp_origin, args=(listener, host, ftp_data), daemon=True)
                    ftp.start()
                    fetch_file(f"ftp://{host}:{listener.getsockname()[1]}/parts.bin",
                               "parts.bin", "ftp", ftp_data)
                    ftp.join(timeout=10)
                print("release HTTP and FTP fetch-back passed", flush=True)
                # The executor has an existing unverified part. Both ends
                # must verify the original ed2k hash and AICH link.
                Path(work, "reader", "ed2k.bin.part").write_bytes(b"abc")
                tree = base64.b32encode(hashlib.sha1(b"abc").digest()).decode()
                link = f"ed2k://|file|ed2k.bin|3|a448017aaf21d8525fc10ae87aa6729d|h={tree}|/"
                fetch_file(link, "ed2k.bin", "ed2k", b"abc")
                print("release ed2k fetch-back passed", flush=True)
                # Public TCP, server discovery and Kad are disabled. A
                # different filename avoids reusing the fetch-back result.
                for src, dst, seed, dest, name in (
                        (member, reader, "node", "reader", "direct.bin"),
                        (reader, member, "reader", "node", "relayed.bin")):
                    plain = {"url": link.replace("ed2k.bin", name)}
                    Path(work, seed, name + ".part").write_bytes(b"abc")
                    item = "downloads/" + request(src, "downloads", plain)["id"]
                    until(lambda: request(src, item)["state"] == "seeding", "ed2k source")
                    request(dst, "downloads", plain)
                    until(lambda: request(dst, item)["state"] == "seeding", "ed2k exchange")
                    owner = other["id"] if dst == reader else node_id
                    # The two exchanges reuse a file hash and reverse owners.
                    # Wait for the controller to adopt this destination's new
                    # task before asking it to route the peer request.
                    until(lambda: any("downloads/" + row["id"] == item and row["node"] == owner
                                      and row["state"] == "seeding" and row["name"] == name
                                      for row in request(control, "downloads")["downloads"]), "ed2k snapshot")
                    view = request(control, item + "/peers?node=" + owner)
                    if view["protocol"] != "ed2k" or not any(row["received"] == 3 for row in view["rows"]):
                        raise RuntimeError("release ed2k peer view failed")
                    details = request(control, item + "/peers?details=true&node=" + owner)
                    if not any(row["units"] == 1 and "client" in row and "ip" in row
                               for row in details["rows"]):
                        raise RuntimeError("release ed2k source details failed")
                    if Path(work, dest, name).read_bytes() != b"abc":
                        raise RuntimeError("release ed2k exchange content failed")
                    request(dst, item, method="DELETE")
                    request(src, item, method="DELETE")
                print("release ed2k direct and relayed exchange passed", flush=True)
                # No tracker, DHT, explicit peers or web seeds. The only
                # source of bytes is the authorized fleet connection.
                payload = secrets.token_bytes(65536)
                pieces = b"".join(hashlib.sha1(payload[i:i+16384]).digest()
                                  for i in range(0, len(payload), 16384))
                # Exercise several complete control frames and a short final part.
                large = (b"d7:comment320000:" + b"x" * 320000 + b"4:infod6:lengthi65536e"
                         b"4:name9:large.bin12:piece lengthi16384e6:pieces80:" + pieces + b"ee")
                Path(work, "node", "large.bin").write_bytes(payload)
                placed = request(control, "downloads", {
                    "torrent": base64.b64encode(large).decode(), "node": node_id})
                item = "downloads/" + placed["id"]
                until(lambda: request(control, item)["state"] == "seeding", "large torrent")
                request(control, item, method="DELETE")
                print("release multipart fleet torrent passed", flush=True)
                for private in (True, False):
                    name = "local.bin" if private else "fleet.bin"
                    info = (b"d6:lengthi65536e4:name9:" + name.encode() +
                            b"12:piece lengthi16384e6:pieces80:" + pieces +
                            (b"7:privatei1ee" if private else b"e"))
                    torrent = {"torrent": base64.b64encode(b"d4:info" + info + b"e").decode()}
                    Path(work, "node", name).write_bytes(payload)
                    bt = "downloads/" + request(member, "downloads", torrent)["id"]
                    until(lambda: request(member, bt)["state"] == "seeding", "BT source")
                    until(lambda: any("downloads/" + item["id"] == bt and item["state"] == "seeding"
                                      for item in request(control, "downloads")["downloads"]), "BT snapshot")
                    request(reader, "downloads", torrent)
                    if private:
                        time.sleep(1)
                        status = request(reader, bt)
                        if status["fleet_peers"] or status["have"]:
                            raise RuntimeError("release private torrent shared")
                        request(reader, bt, method="DELETE")
                        request(member, bt, method="DELETE")
                    else:
                        until(lambda: request(reader, bt)["state"] == "seeding", "BT exchange")
                        if Path(work, "reader", name).read_bytes() != payload:
                            raise RuntimeError("release BT verification failed")
                        until(lambda: request(member, bt)["fleet_peers"] == 1, "BT connection")
                        view = request(control, bt + "/peers?node=" + node_id)
                        if (view["protocol"] != "bittorrent" or view["connected"] != 1 or
                                view["rows"][0]["transport"] != "fleet" or
                                view["rows"][0]["sent"] < len(payload)):
                            raise RuntimeError("release torrent peer view failed")
                        if "ip" in view["rows"][0] or "client" in view["rows"][0]:
                            raise RuntimeError("release anonymous peer view failed")
                        details = request(control, bt + "/peers?details=true&node=" + node_id)
                        for snapshot in (view, details):
                            health = snapshot["discovery"]["health"]
                            if (set(health) != {"dht_queries", "dht_replies", "dht_nodes", "dht_busy",
                                                "tracker_fallbacks", "fallback_failures"} or
                                    health["dht_replies"] > health["dht_queries"] or
                                    health["fallback_failures"] > health["tracker_fallbacks"]):
                                raise RuntimeError("release discovery counters failed")
                        row = details["rows"][0]
                        if row["ip"] is not None or not row["client"] or not row["units"]:
                            raise RuntimeError("release Fleet peer details failed")
                        print("release torrent and ed2k peer views passed", flush=True)
                # The reader advertises its IPv4 control address, while
                # its data listener is IPv6-only. Reverse the direction
                # and force the two independent control relay legs.
                relayed = {"torrent": base64.b64encode(
                    b"d4:info" + info.replace(b"fleet.bin", b"relay.bin") + b"e").decode()}
                Path(work, "reader", "relay.bin").write_bytes(payload)
                via = "downloads/" + request(reader, "downloads", relayed)["id"]
                until(lambda: any("downloads/" + item["id"] == via and item["state"] == "seeding"
                                  for item in request(control, "downloads")["downloads"]), "relay snapshot")
                request(member, "downloads", relayed)
                until(lambda: request(member, via)["state"] == "seeding", "BT relay")
                if Path(work, "node", "relay.bin").read_bytes() != payload:
                    raise RuntimeError("release relayed BT verification failed")
                print("release managed BitTorrent relay passed", flush=True)
                def delegate(filename, fetch):
                    raw = b"d4:info" + info.replace(b"fleet.bin", filename.encode()) + b"e"
                    result = request(control, "downloads", {
                        "torrent": base64.b64encode(raw).decode(), "node": node_id,
                        "delegate_to": other["id"], "fetch_back": fetch})
                    if result.get("delegated_to") != other["id"] or result["node"] != node_id:
                        raise RuntimeError("release delegated identity failed")
                    return "downloads/" + result["id"]

                for filename, fetch in (("saved.bin", False), ("owned.bin", True)):
                    Path(work, "reader", filename).write_bytes(payload)
                    if fetch:
                        Path(work, "node", filename).write_bytes(payload[:16384])
                    delegated = delegate(filename, fetch)
                    until(lambda: request(control, delegated)["state"] == "seeding", "delegation")
                    received = Path(work, "node", filename)
                    if received.exists() != fetch or (fetch and received.read_bytes() != payload):
                        raise RuntimeError("release fetch-back policy failed")
                    request(control, delegated, method="DELETE")
                lost = delegate("empty.bin", True)
                until(lambda: request(control, lost)["state"] == "downloading", "delegated download")
                request(control, "fleet/nodes/" + other["id"], {"revoked": True}, "PATCH")
                until(lambda: request(control, lost).get("error") == "delegate_lost", "delegate loss")
                request(control, lost, method="DELETE")
                until(lambda: all(d["id"] != lost.split("/")[-1] for d in
                                  request(member, "downloads")["downloads"]), "failed owner cleanup")
                print("release managed delegation and fetch-back passed", flush=True)
                until(lambda: request(member, via)["fleet_peers"] == 0, "relay revocation")
                request(member, via, method="DELETE")
                until(lambda: request(member, bt)["fleet_peers"] == 0, "live revocation")
                request(member, bt, method="DELETE")
                print("release managed BitTorrent and revocation passed", flush=True)
                second.terminate()
                second.wait(timeout=15)
                print("release managed peer transfer passed", flush=True)
                requests.clear()
                extra = request(control, "downloads", {
                    "node": node_id, "url": url.replace("sample.bin", "archive.bin"),
                })
                archive = "downloads/" + extra["id"]
                until(lambda: request(control, archive)["state"] == "completed", "archive transfer")
                request(control, archive + "/check_history?node=" + node_id, {}, expected=409)
                cleanup = []
                for filename in ("remove.bin", "missing.bin"):
                    requests.clear()
                    item = request(control, "downloads", {
                        "node": node_id, "url": url.replace("sample.bin", filename),
                    })
                    path = "downloads/" + item["id"]
                    until(lambda: request(control, path)["state"] == "completed", "cleanup fixture")
                    request(control, path + "/delete_history?node=" + node_id, {}, expected=409)
                    cleanup.append((path, Path(work, "node", filename)))
            finally:
                server.shutdown()
                thread.join()
        magnet = "magnet:?xt=urn:btih:" + os.urandom(20).hex()
        active = request(control, "downloads", {"magnet": magnet, "node": node_id})["id"]
        active_path = "downloads/" + active
        removed = request(control, "downloads", {
            "node": node_id, "magnet": "magnet:?xt=urn:btih:" + os.urandom(20).hex(),
        })["id"]
        removed_path = "downloads/" + removed
        original = {"torrent": base64.b64encode(large).decode()}
        interrupted = request(control, "downloads", {**original, "node": node_id})["id"]
        interrupted_path = "downloads/" + interrupted
        until(lambda: request(control, interrupted_path)["state"] == "seeding", "original torrent")
        request(control, interrupted_path + "/pause?node=" + node_id, {})

        def saved(name):
            path = Path(work, name, "fleet-tasks.json")
            if not path.is_file():
                return False
            content = path.read_bytes()
            if any(v.encode() in content for v in private_values):
                raise RuntimeError("release private header persistence failed")
            if b"magnet:" in content or replay.read_bytes() in content:
                raise RuntimeError("release replay checkpoint privacy failed")
            records = json.loads(content)
            if not any(row["id"] == interrupted and row["state"] == "paused" for row in records):
                return False
            if not any(row["id"] == active and row["state"] == "metadata"
                       and "replay" not in row for row in records):
                return False
            if not any(row["id"] == extra["id"] and row["state"] == "completed" for row in records):
                return False
            return any(row["id"] == task["id"] and row["state"] == "completed"
                       and len(row["spec_digest"]) == 64 for row in records)

        until(lambda: request(control, removed_path)["state"] == "metadata", "removal fixture")
        until(lambda: saved("control") and saved("node"), "task checkpoints")
        controller.terminate()
        controller.wait(timeout=15)
        # Only the worker is available. A deliberate removal and a new
        # destination for the same source must survive repeated restarts.
        request(member, removed_path, method="DELETE")
        request(member, active_path, method="DELETE")
        moved = Path(work, "node", "moved")
        moved.mkdir()
        if request(member, "downloads", {"magnet": magnet, "dir": str(moved)})["id"] != active:
            raise RuntimeError("release local magnet identity changed")
        # Bind the origin now but serve it only after the first restart.
        # No credentials or bytes can be supplied by the offline controller.
        with http.server.ThreadingHTTPServer((host, 0), Origin) as offline:
            offline.socket = ctx.wrap_socket(offline.socket, server_side=True)
            private_url = source.replace(f"{proxy_port}/tunnel.bin", f"{offline.server_port}/private.bin")
            observed.clear()
            private_id = request(member, "downloads", {
                "url": private_url, "dir": str(moved),
                "http_headers": {**private_headers, "User-Agent": "fixture"},
                "remember_credentials": True,
            })["id"]
            private_path = "downloads/" + private_id
            worker.terminate()
            worker.wait(timeout=15)
            serving = threading.Thread(target=offline.serve_forever, daemon=True)
            serving.start()
            try:
                for attempt in range(2):
                    if attempt:
                        worker.terminate()
                        worker.wait(timeout=15)
                    worker = launch("node", member, bundle, EDL_HTTPS_CA_FILE=str(Path(tls, "ca.pem")))
                    until(lambda: request(member, active_path)["state"] == "metadata", "offline resume")
                    if request(member, interrupted_path)["state"] != "paused":
                        raise RuntimeError("release offline pause lost")
                    request(member, removed_path, expected=404)
                    until(lambda: request(member, private_path)["state"] == "completed", "offline HTTPS")
                    if (Path(request(member, private_path)["dir"]) != moved
                            or (moved / "private.bin").read_bytes() != data):
                        raise RuntimeError("release offline content mismatch")
                if not all(row[2] for row in observed) or observed.count(("/follow.bin", "GET", True)) != 2:
                    raise RuntimeError("release offline HTTPS header scope or retry failed")
            finally:
                offline.shutdown()
                serving.join()
        print("release offline authenticated HTTPS recovery passed", flush=True)
        controller = launch("control", control, tls, EDL_API_TRUSTED_PROXY="true",
                            EDL_FLEET_CONTROL_LISTEN=f"{host}:{mesh}")
        until(lambda: request(control, "health"), "control restart")
        until(lambda: request(control, target)["state"] == "completed", "reconcile")
        until(lambda: Path(request(control, active_path)["dir"]) == moved, "offline destination")
        until(lambda: any(d["id"] == private_id and d["state"] == "completed"
                          for d in request(control, "downloads")["downloads"]), "offline HTTPS adoption")
        request(control, private_path, method="DELETE")
        if any(Path(work, "node").glob("queue-" + private_id + ".*")):
            raise RuntimeError("release credential removal failed")
        request(control, removed_path, expected=404)
        if request(control, interrupted_path)["state"] != "paused":
            raise RuntimeError("release reconciled pause lost")
        worker.terminate()
        worker.wait(timeout=15)
        # Simulate lost checkpoints without recording deliberate removals.
        # Retain the active job and the per-protocol data for manual recovery.
        entries = list(Path(work, "node").glob("queue-*.bin"))
        if not any(p.stem == "queue-" + interrupted for p in entries):
            raise RuntimeError("paused queue record missing")
        for entry in entries:
            if entry.stem != "queue-" + active:
                entry.unlink()
        until(lambda: request(control, target)["state"] == "node_offline", "offline snapshot")
        controller.terminate()
        controller.wait(timeout=15)
        launch("control", control, tls, EDL_API_TRUSTED_PROXY="true",
               EDL_FLEET_CONTROL_LISTEN=f"{host}:{mesh}")
        until(lambda: request(control, "health"), "offline restart")
        until(lambda: request(control, target)["state"] == "node_offline", "durability")
        launch("node", member, bundle)
        until(lambda: request(control, target).get("error") == "node_task_lost", "missing task")
        until(lambda: request(control, active_path)["state"] == "metadata", "active recovery")
        if request(member, active_path)["state"] != "metadata" or "replay" in request(control, active_path):
            raise RuntimeError("release replay visibility failed")
        owner = "?node=" + node_id
        until(lambda: request(control, interrupted_path).get("error") == "node_task_lost", "lost torrent")
        recover = interrupted_path + "/recover"
        request(control, recover, original, expected=400)
        request(control, recover + owner, {**original, "dir": "other"}, expected=400)
        request(control, recover + owner, {"torrent": "bad"}, expected=400)
        request(control, recover + owner, torrent, expected=400)
        request(member, interrupted_path, expected=404)
        restored = request(control, recover + owner, original)
        if restored != {"id": interrupted, "node": node_id}:
            raise RuntimeError("release torrent recovery changed assignment")
        until(lambda: request(control, interrupted_path)["state"] == "seeding", "torrent recovery")
        request(control, recover + owner, original, expected=409)
        request(control, interrupted_path, method="DELETE")
        print("release missing torrent recovery passed", flush=True)
        request(control, active_path + "/forget" + owner, {}, expected=409)
        request(control, target + "/remove_files" + owner, {}, expected=409)
        request(control, target + "/resume" + owner, {}, expected=409)
        check = archive + "/check_history" + owner
        remove = archive + "/remove_history" + owner
        archived = Path(work, "node", "archive.bin")
        request(control, archive + "/check_history", {}, expected=409)
        preview = request(control, check, {})
        if preview["name"] != archived.name or preview["size"] != len(data):
            raise RuntimeError("release history preview failed")
        request(control, remove, {}, expected=409)
        request(control, remove, {}, expected=409, proof="0" * 64)
        if archived.read_bytes() != data:
            raise RuntimeError("release history refusal failed")
        archived.write_bytes(data + b"x")
        request(control, remove, {}, expected=409, proof=preview["proof"])
        request(control, check, {}, expected=409)
        if archived.read_bytes() != data + b"x":
            raise RuntimeError("release history change detection failed")
        archived.write_bytes(data)
        request(control, remove, {}, expected=200, proof=request(control, check, {})["proof"])
        request(control, archive + owner, expected=404)
        if archived.exists():
            raise RuntimeError("release history deletion failed")
        for path, file in cleanup:
            if file.read_bytes() != data:
                raise RuntimeError("release history fixture mismatch")
            request(control, path + "/delete_history", {}, expected=409)
            if file.name == "missing.bin":
                file.unlink()
            else:
                file.write_bytes(data[:1])
            request(control, path + "/delete_history" + owner, {}, expected=200)
            request(control, path + owner, expected=404)
            if file.exists():
                raise RuntimeError("release worker local file cleanup failed")
        print("release worker history deletion passed", flush=True)
        request(control, target + "/forget" + owner, {}, expected=200)
        request(control, target + owner, expected=404)
        if Path(work, "node", "sample.bin").read_bytes() != data:
            raise RuntimeError("forget changed the worker file")
        if request(member, active_path)["state"] != "metadata":
            raise RuntimeError("forget affected a recovered download")
        request(control, active_path, method="DELETE")
        print("release missing task cleanup passed", flush=True)
        print("release fleet autonomous recovery and offline removal passed", flush=True)
        print("release fleet placement and isolation passed", flush=True)
        print("release fleet restart and reconciliation passed", flush=True)
    finally:
        for proc in reversed(processes):
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait(timeout=5)


def check_static(command, work, host, options):
    # The origin continues to answer HEAD but refuses GET after the first
    # download. The second release must obtain the payload from the first.
    data = bytes(range(256)) * 4096
    requests = []

    class Origin(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_HEAD(self):
            self.send_response(200)
            self.metadata()

        def metadata(self):
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("ETag", '"fleet"')
            self.end_headers()

        def do_GET(self):
            requests.append(self.headers.get("Range"))
            if len(requests) != 1:
                self.send_error(503)
                return
            self.send_response(206)
            self.send_header("Content-Range", f"bytes 0-{len(data)-1}/{len(data)}")
            self.metadata()
            self.wfile.write(data)

    def release_ports():
        ports = set()
        while len(ports) < 4:
            with socket.socket() as listener:
                listener.bind((host, 0))
                ports.add(listener.getsockname()[1])
        return list(ports)

    def call(port, path, body=None, method="GET"):
        conn = http.client.HTTPConnection(host, port, timeout=5)
        try:
            conn.request(method, "/api/" + path, None if body is None else json.dumps(body),
                         {"Content-Type": "application/json"})
            result = conn.getresponse()
            if result.status == 204:
                return None
            if result.status not in (200, 201):
                raise RuntimeError("release static API failed")
            return json.load(result)
        finally:
            conn.close()

    def download(port, url, seed):
        body = {"url": url, "checksum": "sha256:" + hashlib.sha256(data).hexdigest(),
                "seed_to_fleet": seed}
        task = call(port, "downloads", body, "POST")["id"]
        for _ in range(120):
            state = call(port, "downloads/" + task)["state"]
            if state == "completed":
                return task
            if state == "error":
                break
            time.sleep(0.15)
        raise RuntimeError("release static transfer failed")

    processes, configs, pins = [], [], []
    with http.server.ThreadingHTTPServer((host, 0), Origin) as server:
        ports = release_ports()
        url = f"http://{host}:{server.server_port}/shared.bin"
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            for i in range(2):
                state = Path(work, f"static-{i}")
                state.mkdir()
                tls = state / "identity"
                result = subprocess.run(
                    [command, "fleet", "identity", "--dir", str(tls), "--state", str(state)],
                    **dict(options, stdout=subprocess.PIPE), timeout=45)
                pin = result.stdout.strip().split(b"@")[-1]
                if result.returncode or not pin.startswith(b"sha256:") or len(pin) != 71:
                    raise RuntimeError("release static identity failed")
                pins.append(pin.decode("ascii"))
                args = state / "vm.args"
                args.write_text(f"-name edl_static_{i}_{os.getpid()}@{host}\n"
                                "-kernel inet_dist_use_interface {127,0,0,1}\n", encoding="ascii")
                configs.append(dict(options["env"], VMARGS_PATH=str(args),
                                    EDL_FLEET_ENABLED="true", EDL_FLEET_TLS_DIR=str(tls),
                                    EDL_API_PORT=str(ports[i]), EDL_FLEET_DATA_PORT=str(ports[i+2]),
                                    EDL_STATE_DIR=str(state), EDL_DOWNLOAD_DIR=str(state), EDL_LOG_DIR=str(state)))
            for i in range(2):
                env = configs[i]
                env["EDL_FLEET_PEERS"] = f"{host}:{ports[3-i]}@{pins[1-i]}"
                proc = subprocess.Popen([command, "foreground"], **dict(options, env=env))
                processes.append(proc)
                for _ in range(100):
                    if proc.poll() is not None:
                        raise RuntimeError("release static startup failed")
                    try:
                        if call(ports[i], "health"):
                            break
                    except (OSError, http.client.HTTPException):
                        time.sleep(0.2)
                else:
                    raise RuntimeError("release static readiness failed")
                task = download(ports[i], url, i == 0)
                root = Path(env["EDL_DOWNLOAD_DIR"])
                if (root / "shared.bin").read_bytes() != data:
                    raise RuntimeError("release static content failed")
                if (root / (task + ".manifest")).exists() != (i == 0):
                    raise RuntimeError("release static sharing policy failed")
            if requests != [f"bytes=0-{len(data)-1}"]:
                raise RuntimeError("release static origin isolation failed")
            # Both peers authenticate to the origin for SIZE, only
            # the first should need a data connection. Resume mid-chunk.
            transfers = []
            with socket.socket() as listener:
                listener.bind((host, 0))
                listener.listen()
                listener.settimeout(10)
                source = f"ftp://{host}:{listener.getsockname()[1]}/shared-ftp.bin"
                for i in range(2):
                    ftp = threading.Thread(target=ftp_origin,
                                           args=(listener, host, data, transfers), daemon=True)
                    ftp.start()
                    state = Path(configs[i]["EDL_DOWNLOAD_DIR"])
                    target = state / "shared-ftp.bin"
                    if i:
                        target.write_bytes(data[:111])
                    ftp_id = download(ports[i], source, i == 0)
                    ftp.join(timeout=10)
                    if (target.read_bytes() != data or ftp.is_alive()
                            or (state / (ftp_id + ".manifest")).exists() != (i == 0)):
                        raise RuntimeError("release static FTP sharing policy failed")
            if transfers != [b"RETR"]:
                raise RuntimeError("release static FTP origin isolation failed")
            print("release static FTP resume and verification passed", flush=True)
            # Simulate an interrupted task with a saved strong validator.
            # The origin is now closed, including HEAD requests.
            call(ports[1], "downloads/" + task, method="DELETE")
            server.shutdown()
            server.server_close()
            target = root / "shared.bin"
            target.write_bytes(b"")
            checkpoint = {"v": 2, "url_hash": hashlib.sha256(url.encode()).hexdigest(),
                          "file": str(target), "validator": '"fleet"', "size": len(data),
                          "chunks": 1, "chunk_size": len(data), "downloaded": 0, "done": []}
            (root / (task + ".json")).write_text(json.dumps(checkpoint), encoding="utf-8")
            if download(ports[1], url, False) != task or target.read_bytes() != data:
                raise RuntimeError("release static offline recovery failed")
            print("release static offline resume passed", flush=True)
            call(ports[0], "downloads/" + task, method="DELETE")
            if Path(configs[0]["EDL_DOWNLOAD_DIR"], task + ".manifest").exists():
                raise RuntimeError("release static withdrawal failed")
            print("release static peer transfer and opt-out passed", flush=True)
        finally:
            server.shutdown()
            thread.join()
            for proc in reversed(processes):
                if proc.poll() is None:
                    proc.terminate()
                    try:
                        proc.wait(timeout=15)
                    except subprocess.TimeoutExpired:
                        proc.kill()
                        proc.wait(timeout=5)


def check_hybrid_discovery(command, work, host, port, options):
    """Use libtorrent as a DHT node and independently decode tracker requests."""
    try:
        import libtorrent as lt
    except ModuleNotFoundError:
        return
    if not hasattr(lt.create_torrent, "v2_only"):
        return
    from urllib.parse import unquote_to_bytes, urlsplit
    session = lt.session({
        "listen_interfaces": f"{host}:0", "outgoing_interfaces": host,
        "enable_lsd": False, "enable_upnp": False, "enable_natpmp": False,
        "enable_dht": True, "dht_bootstrap_nodes": "",
        "alert_mask": int(lt.alert.category_t.dht_notification),
    })
    for _ in range(100):
        if session.listen_port() and session.is_dht_running():
            break
        time.sleep(0.1)
    else:
        raise RuntimeError("release independent DHT did not start")

    announced = []

    class Tracker(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            params = dict(item.split("=", 1) for item in urlsplit(self.path).query.split("&"))
            announced.append((unquote_to_bytes(params["info_hash"]), params.get("event")))
            body = lt.bencode({b"interval": 120, b"peers": b""})
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    directory = Path(work, "discovery")
    directory.mkdir()
    (directory / "discovery.bin").write_bytes(secrets.token_bytes(33333))
    files = lt.file_storage()
    files.add_file("discovery.bin", 33333)
    builder = lt.create_torrent(files, 16384)
    with http.server.ThreadingHTTPServer((host, 0), Tracker) as tracker:
        builder.add_tracker(f"http://{host}:{tracker.server_port}/announce")
        lt.set_piece_hashes(builder, str(directory))
        meta = lt.bencode(builder.generate())
        hashes = lt.torrent_info(meta).info_hashes()
        first = bytes.fromhex(str(hashes.v1))
        second = bytes.fromhex(str(hashes.v2))[:20]
        env = dict(options["env"], EDL_DHT_ENABLED="true", EDL_DHT_IPV6="false",
                   EDL_DHT_PORT="0", EDL_DHT_BOOTSTRAP=f"{host}:{session.listen_port()}",
                   EDL_STATE_DIR=str(directory))
        serving = threading.Thread(target=tracker.serve_forever, daemon=True)
        serving.start()
        daemon = subprocess.Popen([command, "foreground"], **dict(options, env=env))
        try:
            for _ in range(100):
                conn = http.client.HTTPConnection(host, port, timeout=3)
                try:
                    conn.request("GET", "/api/health")
                    if conn.getresponse().status == 200:
                        break
                except OSError:
                    pass
                finally:
                    conn.close()
                time.sleep(0.2)
            else:
                raise RuntimeError("release discovery startup failed")
            conn = http.client.HTTPConnection(host, port, timeout=5)
            try:
                conn.request("POST", "/api/downloads",
                             json.dumps({"torrent": base64.b64encode(meta).decode()}),
                             {"Content-Type": "application/json"})
                resp = conn.getresponse()
                if resp.status != 201 or json.load(resp)["id"] != first.hex():
                    raise RuntimeError("release discovery hybrid add failed")
            finally:
                conn.close()
            received = []
            for _ in range(180):
                for alert in session.pop_alerts():
                    if isinstance(alert, lt.dht_announce_alert):
                        received.append(bytes.fromhex(str(alert.info_hash)))
                if (first in received and second in received and
                        (first, "stopped") in announced and (second, "started") in announced):
                    break
                time.sleep(0.2)
            if (not announced or announced[0] != (first, "started") or
                    (second, "started") not in announced or (first, "stopped") not in announced):
                raise RuntimeError("release hybrid tracker transition failed")
            if not received or received[0] != first or second not in received:
                raise RuntimeError("release libtorrent DHT transition failed")
            print("release hybrid tracker and libtorrent DHT transition passed", flush=True)
        finally:
            tracker.shutdown()
            serving.join()
            if daemon.poll() is None:
                daemon.terminate()
                try:
                    daemon.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    daemon.kill()
                    daemon.wait(timeout=5)


@contextmanager
def local_tracker(host, peer_port):
    peer = socket.inet_aton(host) + peer_port.to_bytes(2, "big")
    body = b"d8:intervali120e5:peers6:" + peer + b"e"

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    with http.server.ThreadingHTTPServer((host, 0), Handler) as tracker:
        thread = threading.Thread(target=tracker.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://{host}:{tracker.server_port}/announce".encode()
        finally:
            tracker.shutdown()
            thread.join()


def check_libtorrent(work, host, port):
    """Optional independent BEP-52 transfer with no external discovery."""
    try:
        import libtorrent as lt
    except ModuleNotFoundError:
        return
    if not hasattr(lt.create_torrent, "v2_only"):
        return
    seed = Path(work, "reference")
    seed.mkdir()
    session = lt.session({
        "listen_interfaces": f"{host}:0", "outgoing_interfaces": host,
        "enable_lsd": False, "enable_dht": False, "enable_upnp": False,
        "enable_natpmp": False, "enable_incoming_utp": False,
        "enable_outgoing_utp": False,
    })
    for name, flags in [("v2", lt.create_torrent.v2_only), ("hybrid", 0),
                        ("magnet", lt.create_torrent.v2_only)]:
        payload = secrets.token_bytes(65539)
        filename = name + ".bin"
        (seed / filename).write_bytes(payload)
        files = lt.file_storage()
        files.add_file(filename, len(payload))
        builder = lt.create_torrent(files, 16384, flags=flags)
        # A private seeder may withhold metadata. The trackerless magnet
        # gets only the explicit loopback peer and discovery is disabled.
        builder.set_priv(name != "magnet")
        lt.set_piece_hashes(builder, str(seed))
        metadata = lt.bencode(builder.generate())
        info = lt.torrent_info(metadata)
        handle = session.add_torrent({"ti": info, "save_path": str(seed)})
        for _ in range(100):
            if handle.status().is_seeding and session.listen_port():
                break
            time.sleep(0.1)
        else:
            raise RuntimeError("release libtorrent seeder unavailable")
        conn = http.client.HTTPConnection(host, port, timeout=5)
        with closing(conn), ExitStack() as cleanup:
            cleanup.callback(session.remove_torrent, handle)
            if name == "magnet":
                body = {"peers": [[host, session.listen_port()]],
                        "magnet": "magnet:?xt=urn:btmh:1220" + str(info.info_hashes().v2)}
            else:
                url = cleanup.enter_context(local_tracker(host, session.listen_port()))
                top = lt.bdecode(metadata)
                top.pop(b"announce-list", None)
                top[b"announce"] = url
                body = {"torrent": base64.b64encode(lt.bencode(top)).decode()}
            conn.request("POST", "/api/downloads", json.dumps(body),
                         {"Content-Type": "application/json"})
            response = conn.getresponse()
            if response.status != 201:
                raise RuntimeError("release libtorrent " + name + " add failed")
            task = json.load(response)["id"]
            expected = info.info_hashes().v2 if name != "hybrid" else info.info_hashes().v1
            if task != str(expected):
                raise RuntimeError("release libtorrent identifier mismatch")
            for _ in range(100):
                conn.request("GET", "/api/downloads/" + task)
                status = json.load(conn.getresponse())
                if status["state"] == "seeding":
                    break
                time.sleep(0.25)
            else:
                raise RuntimeError("release libtorrent " + name + " transfer failed")
            if Path(work, filename).read_bytes() != payload:
                raise RuntimeError("release libtorrent content mismatch")
            print("release libtorrent " + name + " transfer passed", flush=True)


def check_aria2(work, host, port, options):
    # Optional independent wire test. Private torrent, loopback origin
    # and interface, no DHT, peer exchange, external trackers or config.
    executable = shutil.which("aria2c")
    if not executable:
        return
    with socket.socket() as listener:
        listener.bind((host, 0))
        peer_port = listener.getsockname()[1]
    origin = Path(work, "seed")
    origin.mkdir()
    payload = secrets.token_bytes(65536)
    pieces = b"".join(hashlib.sha1(payload[i:i+16384]).digest()
                      for i in range(0, len(payload), 16384))
    info = (b"d6:lengthi65536e4:name9:check.bin12:piece lengthi16384e"
            b"6:pieces80:" + pieces + b"7:privatei1ee")
    url = f"http://{host}:{port}/announce".encode()
    torrent = b"d8:announce%d:" % len(url) + url + b"4:info" + info + b"e"
    (origin / "check.bin").write_bytes(payload)
    metadata = origin / "check.torrent"
    metadata.write_bytes(torrent)
    proc = subprocess.Popen([
        executable, "--no-conf", "--no-netrc=true", "--disable-ipv6=true",
        "--enable-dht=false", "--enable-dht6=false", "--enable-peer-exchange=false",
        "--bt-enable-lpd=false", "--bt-force-encryption=true", "--seed-ratio=0",
        "--bt-seed-unverified=true", "--interface=" + host, "--listen-port=" + str(peer_port),
        "--dir=" + str(origin), str(metadata),
    ], cwd=origin, **options)
    try:
        for _ in range(60):
            if proc.poll() is not None:
                raise RuntimeError("release reference seeder start failed")
            try:
                with socket.create_connection((host, peer_port), timeout=0.2):
                    break
            except OSError:
                time.sleep(0.1)
        else:
            raise RuntimeError("release reference seeder unavailable")
        conn = http.client.HTTPConnection(host, port, timeout=5)
        with local_tracker(host, peer_port) as url, closing(conn):
            tracked = b"d8:announce%d:" % len(url) + url + b"4:info" + info + b"e"
            body = {"torrent": base64.b64encode(tracked).decode()}
            conn.request("POST", "/api/downloads", json.dumps(body), {"Content-Type": "application/json"})
            response = conn.getresponse()
            if response.status != 201:
                raise RuntimeError("release reference add failed")
            task = json.load(response)["id"]
            for _ in range(100):
                conn.request("GET", "/api/downloads/" + task)
                status = json.load(conn.getresponse())
                if status["state"] == "seeding":
                    break
                time.sleep(0.25)
            else:
                raise RuntimeError("release reference encrypted transfer failed")
            if Path(work, "check.bin").read_bytes() != payload:
                raise RuntimeError("release reference transfer content failed")
            print("release aria2 encrypted transfer passed", flush=True)
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)


def run(enrollment_only=False):
    launcher = "edl.cmd" if os.name == "nt" else "edl"
    command = str(Path("_build/default/rel/edl/bin", launcher).resolve())
    if not enrollment_only:
        check_dump_destination(command)
    with tempfile.TemporaryDirectory() as work:
        with socket.socket() as listener:
            listener.bind(("localhost", 0))
            host, port = listener.getsockname()
        args = Path(work, "vm.args")
        args.write_text(
            f"-name edl_test_{os.getpid()}@{host}\n"
            f"-setcookie {secrets.token_hex(32)}\n"
            "-kernel inet_dist_use_interface {127,0,0,1}\n",
            encoding="ascii",
        )
        env = {k: v for k, v in os.environ.items() if not k.startswith("EDL_")}
        env.update(
            VMARGS_PATH=str(args),
            EDL_API_IP=host,
            EDL_API_PORT=str(port),
            EDL_LISTEN_PORT="0",
            EDL_ENCRYPTION="required",
            EDL_DHT_ENABLED="false",
            EDL_ED2K_LISTEN_PORT="0",
            EDL_LOG_DIR=work,
            EDL_LOG_LEVEL="warning",
            EDL_DOWNLOAD_DIR=work,
            EDL_STATE_DIR=work,
        )
        env.pop("ERL_CRASH_DUMP", None)
        options = dict(env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        tls = str(Path(work, "certs"))
        init = [command, "fleet", "init", "--dir", tls]
        if subprocess.run(init, timeout=45, **options).returncode:
            raise RuntimeError("release fleet init failed")
        token_file = Path(tls, "initial.token")
        if not token_file.is_file():
            raise RuntimeError("release fleet init did not create an identity")
        initial = token_file.read_bytes()
        repeated = subprocess.run(init, timeout=15, **options)
        if token_file.read_bytes() != initial:
            raise RuntimeError("release overwrote a fleet identity")
        if not repeated.returncode:
            raise RuntimeError("release fleet duplicate init returned success")
        issue = [command, "fleet", "issue", "--name", "worker", "--dir", tls]
        if subprocess.run(issue, timeout=45, **options).returncode:
            raise RuntimeError("release fleet issue failed")
        print("release fleet commands passed", flush=True)
        check_fleet(command, work, host, tls, options, enrollment_only)
        if enrollment_only:
            return
        check_static(command, work, host, options)
        check_hybrid_discovery(command, work, host, port, options)
        daemon = subprocess.Popen([command, "foreground"], **options)
        try:
            for _ in range(120):
                if daemon.poll() is not None:
                    raise RuntimeError("release exited during startup")
                connection = http.client.HTTPConnection(host, port, timeout=1)
                try:
                    connection.request("GET", "/api/health")
                    response = connection.getresponse()
                    if response.status == 200 and json.load(response) == {"ok": True, "service": "edl"}:
                        break
                except (OSError, http.client.HTTPException):
                    pass
                finally:
                    connection.close()
                time.sleep(0.25)
            else:
                raise RuntimeError("release did not return a healthy response")
            if subprocess.run([command, "ping"], timeout=30, **options).returncode:
                raise RuntimeError("release ping failed")
            print("release health and ping passed", flush=True)
            check_aria2(work, host, port, options)
            check_libtorrent(work, host, port)
            check_logging(command, work, options)
            print("release logging passed", flush=True)
            check_console(command, env)
            print("release remote console passed", flush=True)
            # The release script polls the foreground PID until it disappears.
            # Reap the child while the stop command is still running.
            stop = subprocess.Popen([command, "stop"], **options)
            try:
                daemon.wait(timeout=30)
                if stop.wait(timeout=10):
                    raise RuntimeError("release stop failed")
            finally:
                if stop.poll() is None:
                    stop.kill()
                    stop.wait()
        finally:
            if daemon.poll() is None:
                daemon.terminate()
                try:
                    daemon.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    daemon.kill()
                    daemon.wait(timeout=5)


if __name__ == "__main__":
    run(enrollment_only=sys.argv[1:] == ["--enrollment-only"])
