"""An unapproved or corrupted native package must never run or leave a key."""

import base64
import hashlib
import json
import os
import re
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import tempfile
import threading
import zipfile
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


def check_retry(shell, work, port):
    """Exercise the shipped helpers against a local fixture and a private cache."""
    source = Path(__file__).with_name("install-native.ps1").read_text()
    helpers = source[source.index("function Install-EdlArchive"):source.index("function Invoke-EdlAction")]
    helpers = helpers.replace("([Environment]::GetFolderPath('LocalApplicationData'))", "$root")
    with zipfile.ZipFile(work / "fixture.zip", "w") as archive:
        archive.writestr("runtime.txt", "sample")
    check = r"""
$root = $env:TEST_DIR
$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName System.IO.Compression.FileSystem
$script:downloads = 0
function Invoke-WebRequest {
    $script:downloads++
    [IO.File]::Copy((Join-Path $root 'fixture.zip'), $zip)
}
$digest = (Get-FileHash -LiteralPath (Join-Path $root 'fixture.zip') -Algorithm SHA256).Hash
Install-EdlArchive 'fixture' $digest (Join-Path $root 'one') 0
Install-EdlArchive 'fixture' $digest (Join-Path $root 'two') 0
if ($script:downloads -ne 1) { throw 'Runtime was downloaded twice.' }
[IO.File]::WriteAllText((Join-Path $root ('edl-worker-cache/' + $digest + '.zip')), 'bad')
Install-EdlArchive 'fixture' $digest (Join-Path $root 'three') 0
if ($script:downloads -ne 2) { throw 'Corrupt cache was trusted.' }
$address = "$([Net.IPAddress]::Loopback):$env:TEST_PORT"
if ((Get-EdlJoinFailure $address) -notlike 'Fleet listener reachable,*') { throw 'Listener test failed.' }
if ((Get-EdlJoinFailure 'bad') -notlike 'Enrollment failed.*') { throw 'Invalid address accepted.' }
"""
    result = subprocess.run([shell, "-NoProfile", "-NonInteractive", "-Command", helpers + check],
                            env=dict(os.environ, TEST_DIR=str(work), TEST_PORT=str(port)),
                            capture_output=True, timeout=30)
    assert result.returncode == 0, "Runtime cache or connection diagnostic failed"


def check_dht(erl, package, work):
    """Check fresh and upgraded native workers without contacting public routers."""
    runtime = work / "discovery"
    with zipfile.ZipFile(package) as archive:
        archive.extractall(runtime)
    probe = """
    {module,edl_windows_worker} = code:ensure_loaded(edl_windows_worker),
    ready = edl_fleet_upgrade:boot("state"),
    ok = application:set_env(edl_fleet,enabled,true),
    ok = application:set_env(edl_fleet,role,node),
    ok = application:set_env(edl_engine,state_dir,<<"state">>),
    ok = application:set_env(edl_engine,listen_port,0),
    ok = application:set_env(edl_dht,bootstrap,[]),
    true = edl_config:native_worker(),
    Start = fun() ->
        {ok,Pid} = edl_engine_sup:start_dht_node(),
        #{port := Port,bootstrap := []} = edl_bt_dht_node:status(Pid),
        true = Port > 0,
        ok = gen_server:stop(Pid)
    end,
    ok = Start(),
    %% Launchers installed before 0.8.7 set this on every restart.
    ok = application:set_env(edl_dht,enabled,false),
    ok = Start(),
    ok = application:set_env(edl_engine,native_dht,false),
    ignore = edl_engine_sup:start_dht_node(),
    ignore = edl_engine_sup:start_dht6_node(),
    ok = application:unset_env(edl_engine,native_dht),
    true = os:putenv("EDL_WORKER_INSTALL_METHOD","docker"),
    false = edl_config:native_worker(),
    ignore = edl_engine_sup:start_dht_node(),
    ok = application:unset_env(edl_dht,enabled),
    ok = Start(),
    halt(0).
    """
    (runtime / "probe").write_text(probe, encoding="ascii")
    env = {k: v for k, v in os.environ.items() if not k.startswith("EDL_")}
    result = subprocess.run(
        [erl, "-noshell", "-pa", "ebin", "-eval", "file:script(atom_to_list(probe)),halt(1)."],
        cwd=runtime, env=env, capture_output=True, timeout=30,
    )
    assert not result.returncode, "Worker DHT defaults or opt-out failed"


def check_volumes(erl, package, work):
    """A second volume must be reachable without a configured shortcut."""
    import ctypes
    import string

    used = ctypes.windll.kernel32.GetLogicalDrives()
    assert used, "Could not enumerate drives"
    letter = next(c for i, c in reversed(list(enumerate(string.ascii_uppercase)))
                  if not (used & (1 << i)))
    volume = letter + ":"
    storage = work / "storage"
    storage.mkdir()
    (storage / "media").mkdir()
    runtime = work / "runtime"
    with zipfile.ZipFile(package) as archive:
        archive.extractall(runtime)
    probe = """
    io:put_chars("bootstrap "),
    {module,edl_windows_worker} = code:ensure_loaded(edl_windows_worker),
    ready = edl_fleet_upgrade:boot("state"),
    ok = application:set_env(edl_fleet,enabled,true),
    ok = application:set_env(edl_fleet,role,node),
    ok = application:set_env(edl_engine,state_dir,<<"state">>),
    Volume = list_to_binary(os:getenv("TEST_VOLUME")),
    io:put_chars("capability "),
    true = edl_fleet_fs:host_enabled(),
    io:put_chars("discovery "),
    {ok,#{roots := Roots}} = edl_fleet_fs:browse(undefined,true),
    io:put_chars("membership "),
    true = lists:member(Volume,Roots),
    io:put_chars("pathcheck "),
    true = edl_path:host_directory(Volume),
    [Volume] = filename:split(Volume),
    io:put_chars("listing "),
    Reply = case edl_fleet_fs:browse(Volume,true) of
        {ok,Data} -> Data;
        {error,invalid_path} -> io:put_chars("invalidpath "),halt(1);
        {error,outside_roots} -> io:put_chars("denied "),halt(1);
        {error,not_found} -> io:put_chars("missing "),halt(1);
        _ -> halt(1)
    end,
    io:put_chars("parent "),
    #{parent := null,entries := Rows} = Reply,
    io:put_chars("validation "),
    {ok,_} = edl_fleet_fs:validate_reply(Volume,json:decode(iolist_to_binary(json:encode(Reply)))),
    io:put_chars("child "),
    true = lists:any(fun(#{name := N}) -> N =:= <<"media">> end,Rows),
    io:put_chars("subfolder "),
    Media = filename:join(Volume,<<"media">>),
    {ok,#{parent := Volume,entries := []}} = edl_fleet_fs:browse(Media,true),
    io:put_chars("creation "),
    {ok,_} = edl_fleet_fs:create(Volume,<<"new">>),
    io:put_chars("restriction "),
    ok = application:set_env(edl_fleet,fs_roots,[filename:absname(<<"downloads">>)]),
    {error,outside_roots} = edl_fleet_fs:browse(Volume,true),
    {error,unsupported} = edl_fleet_fs:create(Volume,<<"blocked">>),
    halt(0).
    """
    env = {k: v for k, v in os.environ.items() if not k.startswith("EDL_")}
    env["TEST_VOLUME"] = volume.lower() + "/"
    result = subprocess.run(["subst", volume, str(storage)], capture_output=True, timeout=10)
    assert not result.returncode, "Could not map test volume"
    try:
        # Pass an Erlang source file so Windows argument quoting cannot
        # change the probe's string literals.
        (runtime / "probe").write_text(probe, encoding="ascii")
        run = "file:script(atom_to_list(probe)),halt(1)."
        result = subprocess.run([erl, "-noshell", "-pa", "ebin", "-eval", run],
                                cwd=runtime, env=env, capture_output=True, timeout=30)
        if result.returncode or not (storage / "new").is_dir():
            stages = re.findall(rb"(?:bootstrap|capability|discovery|membership|pathcheck|listing|invalidpath|denied|missing|parent|validation|child|subfolder|creation|restriction) ", result.stdout)
            step = stages[-1].decode().strip() if stages else "startup"
            raise RuntimeError(f"Volume probe failed during {step}")
        assert not (storage / "blocked").exists()
    finally:
        result = subprocess.run(["subst", volume, "/D"], capture_output=True, timeout=10)
        assert not result.returncode, "Could not detach test volume"


def check(shell, package):
    erl = shutil.which("erl")
    assert erl
    with tempfile.TemporaryDirectory() as temp, HTTPServer(("127.0.0.1", 0), Fixture) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            root = Path(temp, "native worker")
            installer = package.resolve().with_name("install-native.ps1")
            source = installer.read_bytes()
            assert b"-module(edl_windows_worker)." in source and b"%%EDL_BOOTSTRAP%%" not in source
            args = [shell, "-NoProfile", "-NonInteractive", "-File",
                    str(installer), "-Server",
                    f"http://{server.server_address[0]}:{server.server_port}", "-WorkerHash",
                    hashlib.sha256(package.read_bytes()).hexdigest(),
                    "-ErlPath", erl, "-InstallDir", str(root), "-Foreground"]
            failed = subprocess.run(args, capture_output=True, timeout=75)
            # Never publish raw PowerShell errors. They can contain user paths,
            # the pairing code and other details of the test environment.
            message = b" ".join((failed.stderr + failed.stdout).lower().split())
            if not Fixture.served or b"checksum mismatch" not in message:
                compact = re.sub(rb"\s+", b"", message)
                line = re.search(rb"install-native\.ps1:(\d+)", compact)
                labels = (b"execution policy", b"running scripts", b"cannot run the native",
                          b"could not pair", b"access is denied", b"parameter", b"invalid",
                          b"cannot find", b"method invocation", b"not recognized", b"parsererror",
                          b"checksum", b"not digitally signed", b"unauthorizedaccess",
                          b"does not exist", b"task", b"out-file", b"not supported", b"unauthorized",
                          b"positional", b"escript", b"getaccesscontrol", b"setaccesscontrol",
                          b"new-item", b"get-filehash", b"convertto-json", b"add-type",
                          b"commandnotfound", b"categoryinfo", b"powershell")
                reason = next((x.decode() for x in labels if x.replace(b" ", b"") in compact), "unknown")
                location = int(line[1]) if line else 0
                stage = "response" if Fixture.served else "poll" if Fixture.pending else "setup"
                raise RuntimeError(f"Native test failed during {stage} at line {location} ({reason})")
            assert failed.returncode != 0, "Corrupted package accepted"
            assert not root.exists()
            root.mkdir()
            (root / "keep").touch()
            refused = subprocess.run(args, capture_output=True, timeout=20)
            assert refused.returncode and (root / "keep").exists()
            check_retry(shell, Path(temp), server.server_port)
            check_dht(erl, package, Path(temp))
            if os.name == "nt":
                check_volumes(erl, package, Path(temp))
        finally:
            server.shutdown()
            thread.join()


if __name__ == "__main__":
    # Windows PowerShell must discover its own built-in modules. In CI the
    # parent is PowerShell Core, whose module search path targets another CLR.
    if os.name == "nt":
        os.environ.pop("PSModulePath", None)
    check("powershell.exe" if os.name == "nt" else "pwsh", Path(sys.argv[1]))
