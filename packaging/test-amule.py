"""Run only in a disposable container with networking disabled.

The working directory contains the read-only apps tree. Generate both
identities with aMule and discard them with the synthetic shared file.
"""
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import time


def daemon(directory):
    incoming = directory / "Incoming"
    incoming.mkdir()
    (directory / "Temp").mkdir()
    (incoming / "test.bin").write_bytes(bytes(range(256)) * 1024)
    (directory / "amule.conf").write_text(
        f"""[eMule]
Port=4662
ConnectToKad=0
ConnectToED2K=0
FilterLanIPs=0
IncomingDir={incoming}
TempDir={directory / 'Temp'}
[ExternalConnect]
AcceptExternalConnections=1
ECPassword={secrets.token_hex(16)}
""", encoding="utf-8")
    return subprocess.Popen(["amuled", "-c", str(directory)],
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def stop(child):
    child.terminate()
    try:
        child.wait(timeout=12)
    except subprocess.TimeoutExpired:
        child.kill()
        child.wait()


def compile_apps(root, work):
    libs = [root / "base" / "edl_core", root / "ed2k" / "edl_ed2k_core",
            root / "ed2k" / "edl_ed2k"]
    os.environ["ERL_LIBS"] = str(work)
    for lib in libs:
        dest = work / lib.name
        (dest / "ebin").mkdir(parents=True)
        if (lib / "include").exists():
            (dest / "include").symlink_to(lib / "include")
        result = subprocess.run(["erlc", "-I", str(lib / "include"), "-o", str(dest / "ebin"),
                                 *(lib / "src").glob("*.erl")], capture_output=True, timeout=90)
        if result.returncode:
            raise RuntimeError("aMule test compilation failed")


TRANSFER = '''
    logger:set_primary_config(level,emergency),
    application:ensure_all_started(crypto),
    application:set_env(edl_ed2k,secure_ident_file,"signer/cryptkey.dat"),
    {ok,_}=edl_ed2k_ident:start_link(),
    %% Exercise v2-only challenges, including a wrong-address signature.
    {A,[{sec_ident,2,Challenge}]}=edl_ed2k_ident:begin_exchange(2,16#01000001,16#02000001),
    {B,_}=edl_ed2k_ident:begin_exchange(2,16#02000001,16#01000001),
    {B1,[Pub]}=edl_ed2k_ident:receive_packet({sec_ident,2,Challenge},B),
    {_,[Sig]}=edl_ed2k_ident:receive_packet(Pub,B1),
    {A1,[]}=edl_ed2k_ident:receive_packet(Pub,A),
    {A2,[]}=edl_ed2k_ident:receive_packet(Sig,A1),
    <<_:256>>=edl_ed2k_ident:credit(A2,<<1:128>>),
    {failed,[]}=edl_ed2k_ident:receive_packet(Sig,A1#{peer:=16#03000001}),
    {ok,Payload}=file:read_file("Incoming/test.bin"),
    ok=file:make_dir("out"),
    {ok,_}=edl_ed2k_credits:start_link(<<"out">>),
    {ok,D}=edl_ed2k_download:start_link(#{dir => <<"out">>,state_dir => <<"out">>,
        name => <<"test.bin">>,size => byte_size(Payload),hash => edl_md4:hash(Payload),
        peers => [{{127,0,0,1},4662}],my_port => 4663,
        my_hash => crypto:strong_rand_bytes(16),tick_ms => 100}),
    Poll=fun F(0) -> halt(2);
             F(N) ->
                 timer:sleep(250),
                 case edl_ed2k_download:status(D) of
                     #{state := seeding} ->
                         {ok,Payload}=file:read_file("out/test.bin"),
                         case ets:tab2list(edl_ed2k_credits) of
                             [{<<_:256>>,Size,0}] when Size=:=byte_size(Payload) -> halt(0);
                             _ -> F(N-1)
                         end;
                     _ -> F(N-1)
                 end
         end,
    Poll(180).
'''


def main():
    if {name for _, name in socket.if_nameindex()} != {"lo"}:
        raise RuntimeError("requires an isolated network namespace")
    root = Path.cwd()
    with tempfile.TemporaryDirectory() as directory:
        work = Path(directory)
        os.chdir(work)
        os.environ["HOME"] = str(work)
        compile_apps(root, work)
        signer = work / "signer"
        signer.mkdir()
        first = daemon(signer)
        try:
            key = signer / "cryptkey.dat"
            for _ in range(150):
                if key.is_file() and key.stat().st_size:
                    break
                time.sleep(0.1)
            else:
                raise RuntimeError("reference identity initialization failed")
        finally:
            stop(first)
        peer = daemon(work)
        try:
            time.sleep(6)
            if peer.poll() is not None:
                raise RuntimeError("aMule failed to start")
            result = subprocess.run(["erl", "-noshell", "-eval", TRANSFER],
                                    capture_output=True, timeout=60)
            if result.returncode:
                raise RuntimeError("aMule transfer or signed credit check failed")
            print("aMule transfer and signed credits passed")
        finally:
            stop(peer)
            os.chdir(root)


if __name__ == "__main__":
    main()
