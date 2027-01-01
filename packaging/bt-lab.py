"""Offline comparison and endurance tests. Run in the isolated lab container."""
import argparse
import hashlib
import http.server
import os
from pathlib import Path
import secrets
import socket
import statistics
import struct
import subprocess
import tempfile
import threading
import time
from urllib.parse import parse_qs, urlsplit

import libtorrent as lt

# Transmission rejects loopback peers. Comparisons use the container's own
# address on a disposable, internal-only network. Endurance needs no bridge.
HOST = socket.gethostbyname(socket.gethostname() if os.getenv("BT_LAB_BRIDGE") else "localhost")
MIB = 1 << 20
NAME = "payload.bin"
BEAMS = [str(p.resolve()) for p in Path("_build/default/lib").glob("*/ebin")]


def wait_for(condition, seconds, label):
    deadline = time.monotonic() + seconds
    while not condition():
        if time.monotonic() > deadline:
            raise RuntimeError(label)
        time.sleep(0.05)


class Tracker(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        self.server.first = self.server.first or time.monotonic()
        peer = socket.inet_aton(HOST) + struct.pack("!H", self.server.seed_port)
        body = lt.bencode({b"interval": 60, b"peers": peer, b"complete": 1, b"incomplete": 1})
        # Like a real seed also discovering the downloader via its tracker.
        params = parse_qs(urlsplit(self.path).query)
        if "port" in params and params.get("event") not in (["completed"], ["stopped"]):
            port = int(params["port"][0])
            if 0 < port < 65536:
                self.server.client_port = port
                self.server.handle.connect_peer((HOST, port))
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except ConnectionError:
            # A client may exit just after sending its stopped event.
            pass


def launch(client, root):
    env = dict(os.environ, HOME=str(root), ERL_CRASH_DUMP_BYTES="0")
    if client == "edl":
        # Exercise the real session, storage, tracker and peer processes.
        expr = """
        application:set_env(edl_engine,listen_port,0),
        application:set_env(edl_engine,max_download_rate,list_to_integer(os:getenv("LAB_RATE","0"))),
        application:set_env(edl_engine,state_dir,<<"state">>),
        application:set_env(edl_dht,enabled,false),
        {ok,_}=application:ensure_all_started(edl_engine),
        {ok,Raw}=file:read_file("input.torrent"),
        Dir=unicode:characters_to_binary(filename:absname("data")),
        Id = case filelib:is_file("restarting") of
            true ->
                {ok,MI}=edl_bt_metainfo:parse(Raw),
                {ok,Storage}=edl_bt_storage:new(MI,Dir),
                {ok,_,Saved}=edl_bt_resume:load(<<"state">>,Storage,edl_bt_resume:stamps(Storage)),
                true=Saved>0,
                {ok,[#{id:=Restored,state:=paused,dir:=Dir}]}=edl_engine:list(),
                ok=edl_engine:resume(Restored),
                Restored;
            false ->
                {ok,New}=edl_engine:add(Raw,#{dir=>Dir}),
                New
        end,
        Loop = fun F(Last) ->
            #{state:=State,downloaded:=N}=edl_engine:status(Id),
            case State of
                error -> halt(2);
                seeding -> file:write_file("done",<<"ok">>);
                _ -> ok
            end,
            case file:read_file("action") of
                {ok,<<"pause">>} -> ok=edl_engine:pause(Id),file:rename("action","paused");
                {ok,<<"resume">>} -> ok=edl_engine:resume(Id),file:rename("action","resumed");
                _ -> ok
            end,
            case Last =/= N of
                true -> file:write_file("bytes",integer_to_binary(N));
                false -> ok
            end,
            timer:sleep(50),F(N)
        end,Loop(-1).
        """
        args = ["erl", "+S", "2", "-noshell", "-pa", *BEAMS, "-eval", expr]
    elif client == "transmission":
        with socket.socket() as listener:
            listener.bind((HOST, 0))
            port = listener.getsockname()[1]
        args = ["transmission-cli", "-p", str(port), "-M", "-D", "-U", "-g", str(root / "settings"),
                "-w", str(root / "data"), "input.torrent"]
    else:
        config = root / ".config/qBittorrent/qBittorrent.conf"
        config.parent.mkdir(parents=True)
        config.write_text("[LegalNotice]\nAccepted=true\n[Preferences]\n"
                          "Connection\\UPnP=false\nWebUI\\Address=" + HOST + "\n")
        args = ["qbittorrent-nox", "--save-path=" + str(root / "data"),
                str(root / "input.torrent")]
    return subprocess.Popen(args, cwd=root, env=env, stdin=subprocess.DEVNULL,
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def stop(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def transfer(client, base, meta, digest, size, tracker, session, fault=None, hold=0):
    with tempfile.TemporaryDirectory(dir=base) as temp:
        root = Path(temp)
        (root / "data").mkdir()
        (root / "state").mkdir()
        (root / "input.torrent").write_bytes(meta)
        output = root / "data" / NAME
        tracker.first = None
        start = time.monotonic()
        proc = launch(client, root)

        def received():
            try:
                return int((root / "bytes").read_text())
            except (OSError, ValueError):
                return 0

        def done():
            if proc.poll() is not None:
                raise RuntimeError(client + " exited")
            if client == "edl" and not (root / "done").exists():
                return False
            if not fault and tracker.handle.status().total_payload_upload < size:
                return False
            if not output.is_file() or output.stat().st_size != size:
                return False
            with output.open("rb") as stream:
                return hashlib.file_digest(stream, "sha256").digest() == digest

        try:
            if fault:
                wait_for(lambda: 0 < received() < size, 45, "no partial progress")
                if fault == "pause":
                    for action in ("pause", "resume"):
                        (root / "action").write_text(action)
                        wait_for(lambda: not (root / "action").exists(), 10, action)
                elif fault == "restart":
                    (root / "action").write_text("pause")
                    wait_for(lambda: (root / "paused").exists(), 10, "pause before restart")
                    cache = root / "state/bt-resume"
                    wait_for(lambda: any(cache.glob("*.bin")), 10, "checkpoint")
                    stop(proc)
                    (root / "restarting").touch()
                    (root / "bytes").unlink(missing_ok=True)
                    proc = launch(client, root)
                elif fault == "disconnect":
                    session.pause()
                    try:
                        wait_for(lambda: not tracker.handle.get_peer_info(), 12, "peer disconnect")
                        time.sleep(2)
                    finally:
                        session.resume()
                    if getattr(tracker, "client_port", 0):
                        tracker.handle.connect_peer((HOST, tracker.client_port))
            wait_for(done, 150, client + " transfer timeout")
            end = time.monotonic()
            if tracker.first is None:
                raise RuntimeError(client + " did not contact tracker")
            if hold:
                time.sleep(hold)
                if not done():
                    raise RuntimeError("data changed while seeding")
            return end-start, end-tracker.first
        finally:
            stop(proc)


def run(args, base):
    seed = base / "seed"
    seed.mkdir()
    size = args.mib * MIB
    data = secrets.token_bytes(size)
    digest = hashlib.sha256(data).digest()
    (seed / NAME).write_bytes(data)
    del data
    files = lt.file_storage()
    files.add_file(NAME, size)
    builder = lt.create_torrent(files, 262144, flags=lt.create_torrent.v1_only)
    builder.set_priv(True)
    lt.set_piece_hashes(builder, str(seed))
    settings = {
        "listen_interfaces": f"{HOST}:0", "outgoing_interfaces": HOST,
        "enable_dht": False, "enable_lsd": False, "enable_upnp": False,
        "enable_natpmp": False, "enable_incoming_utp": False,
        "enable_outgoing_utp": False, "allow_multiple_connections_per_ip": True,
        "upload_rate_limit": args.limit * MIB,
    }
    info = lt.torrent_info(lt.bencode(builder.generate()))

    def start_seed():
        session = lt.session(settings)
        handle = session.add_torrent({"ti": info, "save_path": str(seed)})
        if args.limit:
            handle.set_upload_limit(args.limit * MIB)
        wait_for(lambda: handle.status().is_seeding and session.listen_port(), 15, "seeder")
        tracker.seed_port = session.listen_port()
        tracker.handle = handle
        return session, handle

    with http.server.HTTPServer((HOST, 0), Tracker) as tracker:
        if args.seconds:
            os.environ["LAB_RATE"] = str(args.limit*1024)
        threading.Thread(target=tracker.serve_forever, daemon=True).start()
        builder.add_tracker(f"http://{HOST}:{tracker.server_port}/track")
        meta = lt.bencode(builder.generate())
        try:
            if args.seconds:
                session, handle = start_seed()
                start = time.monotonic()
                cycles = 0
                while time.monotonic() - start < args.seconds:
                    fault = ("pause", "restart", "disconnect")[cycles % 3]
                    left = args.seconds - (time.monotonic()-start)
                    transfer("edl", base, meta, digest, size, tracker, session,
                             fault, max(0, min(args.hold, left)))
                    cycles += 1
                    print("verified", cycles, fault, "elapsed", round(time.monotonic()-start))

                print("endurance passed", cycles)
            else:
                clients = ["edl", "qbittorrent", "transmission"]
                samples = {c: [] for c in clients}
                for i in range(args.rounds):
                    for c in clients:
                        # Reusing a swarm keeps reconnect backoff across trials.
                        session, handle = start_seed()
                        elapsed, seconds = transfer(c, base, meta, digest, size, tracker, session)
                        session.remove_torrent(handle)
                        tracker.handle = None
                        del session, handle
                        print("verified", c, "wall_s", round(elapsed, 2),
                              "tracker_to_verified_s", round(seconds, 2))
                        samples[c].append(args.mib / seconds)
                    clients.append(clients.pop(0))
                for c, rates in samples.items():
                    print(c, "median_MiB_per_s", round(statistics.median(rates), 2))
        finally:
            tracker.shutdown()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--seconds", type=int, default=0)
    parser.add_argument("--hold", type=int, default=0)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--mib", type=int, default=32)
    parser.add_argument("--limit", type=int, default=0)
    args = parser.parse_args()
    if not 1 <= args.mib <= 256 or not 1 <= args.rounds <= 20 or not 0 <= args.seconds <= 259200:
        parser.error("invalid size, rounds or duration")
    if args.seconds and not 1 <= args.limit <= args.mib // 2:
        parser.error("set a positive seed limit allowing at least two seconds per transfer")
    if not args.seconds and not os.getenv("BT_LAB_BRIDGE"):
        parser.error("run comparison on the isolated lab bridge")
    with tempfile.TemporaryDirectory() as tmp:
        run(args, Path(tmp))
