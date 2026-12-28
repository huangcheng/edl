%% Inbound BitTorrent peer listener. Binds the configured listen port,
%% reads the remote handshake on a short-lived reader process, looks the
%% torrent up by info-hash in the session registry, and hands the socket to
%% an inbound `edl_bt_peer`.
%%
%% The actual bound port (0 means ephemeral) is published via
%% `persistent_term` so tracker announces advertise the real port.
-module(edl_bt_listener).
-behaviour(gen_server).

-export([start_link/0, port/0, reserved/1]).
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
%% port message, so the bit and its fulfilment share one condition. FAST
%% (BEP-6) stays clear until it lands.
-spec reserved(boolean()) -> binary().
reserved(Dht) ->
    Bit = case Dht of true -> 1; false -> 0 end,
    <<0:40, 16#10:8, 0:8, Bit:8>>.

init([]) ->
    ConfigPort = application:get_env(edl_engine, listen_port, 6881),
    case open_listener(ConfigPort, 10) of
        {ok, Sock, Actual} ->
            persistent_term:put({edl, listen_port}, Actual),
            self() ! accept,
            {ok, #{sock => Sock, port => Actual, pending => 0,
                   readers => #{}, ip_counts => #{}}};
        {error, Reason} when ConfigPort =/= 0 ->
            logger:warning("edl: configured listen port ~p unavailable (~0p); "
                           "falling back to an ephemeral port",
                           [ConfigPort, Reason]),
            case open_listener(0, 1) of
                {ok, Sock, Actual} ->
                    persistent_term:put({edl, listen_port}, Actual),
                    self() ! accept,
                    {ok, #{sock => Sock, port => Actual, pending => 0,
                           readers => #{}, ip_counts => #{}}};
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

handle_info(accept, #{sock := Listen} = S) ->
    case gen_tcp:accept(Listen) of
        {ok, Sock} ->
            case inet:peername(Sock) of
                {ok, {Ip, _Port}} ->
                    case allow(Ip, S) of
                        true ->
                            {Reader, Ref} = spawn_monitor(fun() -> reader_loop() end),
                            ok = gen_tcp:controlling_process(Sock, Reader),
                            Reader ! {handshake, Sock},
                            S1 = S#{pending := maps:get(pending, S) + 1,
                                    readers := maps:put(Ref, Ip, maps:get(readers, S)),
                                    ip_counts := maps:update_with(Ip, fun(N) -> N + 1 end, 1,
                                                                   maps:get(ip_counts, S))},
                            self() ! accept,
                            {noreply, S1};
                        false ->
                            gen_tcp:close(Sock),
                            self() ! accept,
                            {noreply, S}
                    end;
                {error, _Reason} ->
                    gen_tcp:close(Sock),
                    self() ! accept,
                    {noreply, S}
            end;
        {error, closed} ->
            {stop, normal, S};
        {error, Reason} when Reason =:= emfile; Reason =:= enfile ->
            %% out of descriptors: accept fails at once, so re-arm with a
            %% delay instead of spinning a scheduler until an fd frees
            logger:warning("edl: listener ran out of file descriptors (~p); retrying in ~pms",
                           [Reason, ?ACCEPT_RETRY_MS]),
            erlang:send_after(?ACCEPT_RETRY_MS, self(), accept),
            {noreply, S};
        {error, _Reason} ->
            self() ! accept,
            {noreply, S}
    end;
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

handle_call(_Request, _From, S) ->
    {reply, {error, bad_request}, S}.

handle_cast(_Msg, S) ->
    {noreply, S}.

terminate(_Reason, #{sock := Sock}) ->
    gen_tcp:close(Sock),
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
    case gen_tcp:recv(Sock, 68, ?HANDSHAKE_TIMEOUT) of
        {ok, Data} ->
            handle_handshake(Sock, Data);
        {error, _Reason} ->
            gen_tcp:close(Sock)
    end.

handle_handshake(Sock, Data) ->
    case edl_bt_wire:decode_handshake(Data) of
        {ok, #{info_hash := InfoHash} = Handshake, Rest} ->
            case lookup_torrent(InfoHash) of
                {ok, TorrentPid} ->
                    case edl_bt_torrent:peer_spec(TorrentPid) of
                        #{info_hash := InfoHash, peer_id := PeerId} = Spec ->
                            case gen_tcp:send(Sock,
                                              edl_bt_wire:encode_handshake(
                                                maps:get(reserved, Spec, reserved(false)), InfoHash, PeerId)) of
                                ok ->
                                    case edl_bt_peer:start_inbound(TorrentPid, Spec) of
                                        {ok, Peer} ->
                                            ok = gen_tcp:controlling_process(Sock, Peer),
                                            Peer ! {adopt_socket, Sock, Handshake, Rest},
                                            ok;
                                        {error, _Reason} ->
                                            gen_tcp:close(Sock)
                                    end;
                                {error, _Reason} ->
                                    gen_tcp:close(Sock)
                            end;
                        _ ->
                            gen_tcp:close(Sock)
                    end;
                error ->
                    gen_tcp:close(Sock)
            end;
        {error, _Reason} ->
            gen_tcp:close(Sock)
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
