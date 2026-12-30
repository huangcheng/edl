%% Inbound BitTorrent peer listener. Binds the configured listen port,
%% reads the remote handshake on a short-lived reader process, looks the
%% torrent up by info-hash in the session registry, and hands the socket to
%% an inbound `edl_bt_peer`.
%%
%% The actual bound port (0 means ephemeral) is published via
%% `persistent_term` so tracker announces advertise the real port.
-module(edl_bt_listener).
-behaviour(gen_server).

-export([start_link/0, port/0, reserved/1, accept_fleet/3, fleet_id/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-define(MAX_PENDING, 128).
-define(MAX_PER_IP, 4).
-define(HANDSHAKE_TIMEOUT, 10000).
-define(ACCEPT_RETRY_MS, 200).

start_link() ->
    gen_server:start_link({local, ?MODULE}, ?MODULE, [], []).

-spec port() -> inet:port_number().
port() ->
    persistent_term:get({edl, listen_port},
                        application:get_env(edl_engine, listen_port, 6881)).

%% Reserved bits we advertise, inbound and outbound, for a torrent that
%% may use the DHT: the extension protocol (BEP-10, byte 5 bit 0x10) always;
%% the DHT bit (BEP-5, byte 7 bit 0x01) only for a torrent that will send the
%% port message, so the bit and its fulfilment share one condition.
%% Fast (BEP-6) is negotiated independently.
-spec reserved(boolean()) -> binary().
reserved(Dht) ->
    Bit = case Dht of true -> 1; false -> 0 end,
    <<0:40, 16#10:8, 0:8, (Bit bor 4):8>>.

init([]) ->
    ConfigPort = application:get_env(edl_engine, listen_port, 6881),
    case open_listener(ConfigPort, 10) of
        {ok, Sock, Actual} ->
            start_acceptors(Sock, Actual);
        {error, Reason} when ConfigPort =/= 0 ->
            logger:warning("edl: configured listen port ~p unavailable (~0p); "
                           "falling back to an ephemeral port",
                           [ConfigPort, Reason]),
            case open_listener(0, 1) of
                {ok, Sock, Actual} ->
                    start_acceptors(Sock, Actual);
                {error, Reason2} ->
                    {stop, {listen_error, Reason2}}
            end;
        {error, Reason} ->
            {stop, {listen_error, Reason}}
    end.

open_listener(Port, Attempts) when Attempts > 0 ->
    Opts = [binary, {packet, raw}, {active, false}, {reuseaddr, true},
            {backlog, 256}, {nodelay, true}],
    case gen_tcp:listen(Port, Opts) of
        {ok, Sock} ->
            {ok, Actual} = inet:port(Sock),
            {ok, Sock, Actual};
        {error, Reason} when Port > 0, Port < 65535, Attempts > 1 ->
            logger:warning("edl: cannot listen on port ~p (~0p); trying ~p",
                           [Port, Reason, Port + 1]),
            open_listener(Port + 1, Attempts - 1);
        {error, Reason} ->
            {error, Reason}
    end.

%%-----------------------------------------------------------------------------
%% Accept loop
%%-----------------------------------------------------------------------------

%% Separate v6-only and v4 sockets preserve the address family. Each
%% acceptor waits for admission before accepting again. This keeps the
%% pending limit global and lets the owner drain reader monitors promptly.
start_acceptors(V4, Port) ->
    V6 = case application:get_env(edl_bt, listen_ipv6, true) of
        true ->
            case gen_tcp:listen(Port, [inet6,binary,{ipv6_v6only,true},{active,false},
                                       {reuseaddr,true},{backlog,256},{nodelay,true}]) of
                {ok, Sock} -> [Sock];
                {error, _} -> []
            end;
        _ -> []
    end,
    Owner = self(),
    Sockets = [V4 | V6],
    [spawn_link(fun() -> accept(Owner, Sock) end) || Sock <- Sockets],
    persistent_term:put({edl, listen_port}, Port),
    {ok, #{sockets => Sockets, port => Port, pending => 0, readers => #{}, ip_counts => #{}}}.

accept(Owner, Listen) ->
    case gen_tcp:accept(Listen) of
        {ok,Sock} ->
            case gen_tcp:controlling_process(Sock, Owner) of
                ok -> gen_server:call(Owner, {admit,Sock}, infinity);
                _ -> gen_tcp:close(Sock)
            end,
            accept(Owner, Listen);
        {error, closed} -> ok;
        {error, _} -> timer:sleep(?ACCEPT_RETRY_MS), accept(Owner, Listen)
    end.

handle_info({'DOWN', Ref, process, _Pid, _Reason},
            #{readers := Readers, ip_counts := Counts, pending := Pending} = S) ->
    {Readers2, Counts2} =
        case maps:take(Ref, Readers) of
            {Ip, Readers1} ->
                Counts1 = case maps:find(Ip, Counts) of
                              {ok, 1} -> maps:remove(Ip, Counts);
                              {ok, N} -> maps:put(Ip, N - 1, Counts);
                              error -> Counts
                          end,
                {Readers1, Counts1};
            error ->
                {Readers, Counts}
        end,
    {noreply, S#{pending := erlang:max(0, Pending - 1),
                 readers := Readers2, ip_counts := Counts2}}.

handle_call({admit,Sock}, _From, S) ->
    case edl_bt_socket:peername(Sock) of
        {ok, {Ip,_}} ->
            case allow(Ip,S) of
                true ->
                    {Reader, Ref} = spawn_monitor(fun reader_loop/0),
                    case edl_bt_socket:transfer(Sock, Reader) of
                        ok -> Reader ! {handshake,Sock};
                        _ -> edl_bt_socket:close(Sock), exit(Reader, kill)
                    end,
                    {reply, ok, S#{pending := maps:get(pending,S)+1,
                                   readers := maps:put(Ref,Ip,maps:get(readers,S)),
                                   ip_counts := maps:update_with(Ip,fun(N) -> N+1 end,1,
                                                                 maps:get(ip_counts,S))}};
                false -> edl_bt_socket:close(Sock), {reply,ok,S}
            end;
        _ -> edl_bt_socket:close(Sock), {reply,ok,S}
    end;
handle_call(_Request, _From, S) ->
    {reply, {error, bad_request}, S}.

handle_cast(_Msg, S) ->
    {noreply, S}.

terminate(_Reason, #{sockets := Sockets}) ->
    lists:foreach(fun gen_tcp:close/1, Sockets),
    ok;
terminate(_Reason, _S) ->
    ok.

code_change(_OldVsn, S, _Extra) ->
    {ok, S}.

%%-----------------------------------------------------------------------------
%% Internal
%%-----------------------------------------------------------------------------

allow(Addr, #{pending := Pending, ip_counts := Counts}) ->
    Pending < ?MAX_PENDING andalso maps:get(Addr, Counts, 0) < ?MAX_PER_IP.

reader_loop() ->
    receive
        {handshake, Sock} ->
            handshake(Sock)
    after 15000 ->
        ok
    end.

handshake(Sock) ->
    case edl_bt_obfuscation:accept(Sock,?HANDSHAKE_TIMEOUT) of
        {ok,Data,Cipher} ->
            handle_handshake(Sock,Data,Cipher);
        {error, _Reason} ->
            edl_bt_socket:close(Sock)
    end.

peer_reserved(Sock, Spec) ->
    Bits = maps:get(reserved, Spec, reserved(false)),
    case edl_bt_socket:peername(Sock) of
        {ok, {IP, _}} when tuple_size(IP) =:= 8 ->
            case edl_bt_dht_node:port(inet6) of
                undefined -> reserved(false);
                _ -> Bits
            end;
        _ -> Bits
    end.

handle_handshake(Sock,Data,Cipher) ->
    case edl_bt_wire:decode_handshake(Data) of
        {ok, #{info_hash := InfoHash} = Handshake, Rest} ->
            case lookup_torrent(InfoHash) of
                {ok, TorrentPid} ->
                    case edl_bt_torrent:peer_spec(TorrentPid) of
                        #{info_hash := InfoHash, peer_id := PeerId} = Spec ->
                            Reply = edl_bt_wire:encode_handshake(peer_reserved(Sock,Spec),InfoHash,PeerId),
                            case edl_bt_socket:send(Sock,edl_bt_obfuscation:encode(Cipher,Reply)) of
                                ok ->
                                    case edl_bt_peer:start_inbound(TorrentPid, Spec) of
                                        {ok, Peer} ->
                                            ok = edl_bt_socket:transfer(Sock, Peer),
                                            Peer ! {adopt_socket, Sock, Handshake, Rest,Cipher},
                                            ok;
                                        {error, _Reason} ->
                                            edl_bt_socket:close(Sock)
                                    end;
                                {error, _Reason} ->
                                    edl_bt_socket:close(Sock)
                            end;
                        _ ->
                            edl_bt_socket:close(Sock)
                    end;
                error ->
                    edl_bt_socket:close(Sock)
            end;
        {error, _Reason} ->
            edl_bt_socket:close(Sock)
    end.

lookup_torrent(InfoHash) ->
    case ets:info(edl_downloads) of
        undefined ->
            error;
        _ ->
            case ets:match_object(edl_downloads, {'_', '_', '_', InfoHash}) of
                [{_Id, Pid, _Protocol, _InfoHash} | _] -> {ok, Pid};
                [] -> error
            end
    end.

fleet_id(<<_:8/binary,Random:12/binary>>) -> <<"-EDFL01-",Random/binary>>.

%% Only a membership-checked data session can hand us a fleet socket.
%% Recheck the torrent after reading the wire handshake, including
%% changes to the active hash of a hybrid torrent.
accept_fleet({fleet,_,_} = Socket,Torrent,Hash) ->
    {ok,Bytes} = edl_bt_socket:recv(Socket,68,?HANDSHAKE_TIMEOUT),
    {ok,#{info_hash := Hash,peer_id := <<"-EDFL01-",_:96>>} = Handshake,<<>>} =
        edl_bt_wire:decode_handshake(Bytes),
    #{fleet_allowed := true,info_hash := Hash,peer_id := Id} = Spec = edl_bt_torrent:peer_spec(Torrent),
    Bits = reserved(false),
    ok = edl_bt_socket:send(Socket,edl_bt_wire:encode_handshake(Bits,Hash,fleet_id(Id))),
    {ok,Peer} = edl_bt_peer:start_inbound(Torrent,Spec#{reserved := Bits,transport => fleet}),
    case edl_bt_socket:transfer(Socket,Peer) of
        ok -> Peer ! {adopt_socket,Socket,Handshake,<<>>},{ok,Peer};
        Error -> edl_bt_peer:stop(Peer),Error
    end.
