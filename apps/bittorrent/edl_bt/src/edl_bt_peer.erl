%% One process per remote peer connection. Owns the TCP socket, performs
%% the handshake, decodes wire messages and forwards them to the torrent
%% process. Started unlinked; the torrent monitors this process.
-module(edl_bt_peer).
-behaviour(gen_server).

-export([start/2, send/2, stop/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-define(CONNECT_TIMEOUT, 5000).
-define(TICK_INTERVAL, 30000).
-define(KEEPALIVE_AFTER, 120000).  %% BEP-3 suggests keep-alives every 2 min
-define(IDLE_TIMEOUT, 300000).

%% Spec: #{addr, port, info_hash, peer_id, reserved, piece_count, have, need_pieces}
start(TorrentPid, Spec) ->
    gen_server:start(?MODULE, [TorrentPid, Spec], []).

send(Pid, Msg) ->
    gen_server:cast(Pid, {send, Msg}).

stop(Pid) ->
    gen_server:cast(Pid, stop).

init([TorrentPid, Spec]) ->
    self() ! connect,
    {ok, #{
        torrent => TorrentPid,
        spec => Spec,
        sock => undefined,
        buf => <<>>,
        stage => connect,
        last_recv => now_ms(),
        tick_timer => erlang:send_after(?TICK_INTERVAL, self(), tick)
    }}.

%%-----------------------------------------------------------------------------
%% Socket events
%%-----------------------------------------------------------------------------

handle_info(connect, #{spec := #{addr := {Ip, Port}} = Spec} = S) ->
    Opts = [binary, {packet, raw}, {active, once}, {nodelay, true},
            {send_timeout, 10000}, {send_timeout_close, true}],
    case gen_tcp:connect(Ip, Port, Opts, ?CONNECT_TIMEOUT) of
        {ok, Sock} ->
            #{info_hash := InfoHash, peer_id := OurPeerId, reserved := Reserved} = Spec,
            ok = gen_tcp:send(Sock, edl_bt_wire:encode_handshake(Reserved, InfoHash, OurPeerId)),
            {noreply, S#{sock := Sock, stage := handshake}};
        {error, Reason} ->
            notify(S, {peer_failed, self(), {connect, Reason}}),
            {stop, normal, S}
    end;
handle_info({tcp, Sock, Data}, #{sock := Sock} = S) ->
    inet:setopts(Sock, [{active, once}]),
    S2 = S#{buf := <<(maps:get(buf, S))/binary, Data/binary>>, last_recv := now_ms()},
    case maps:get(stage, S2) of
        handshake -> handshake_data(S2);
        messages -> messages_data(S2)
    end;
handle_info({tcp_closed, Sock}, #{sock := Sock} = S) ->
    notify(S, {peer_failed, self(), tcp_closed}),
    {stop, normal, S};
handle_info({tcp_error, Sock, Reason}, #{sock := Sock} = S) ->
    notify(S, {peer_failed, self(), {tcp_error, Reason}}),
    {stop, normal, S};
handle_info(tick, #{sock := undefined} = S) ->
    {noreply, S#{tick_timer := erlang:send_after(?TICK_INTERVAL, self(), tick)}};
handle_info(tick, #{sock := Sock, last_recv := LastRecv} = S) ->
    Now = now_ms(),
    case Now - LastRecv >= ?IDLE_TIMEOUT of
        true ->
            notify(S, {peer_failed, self(), idle_timeout}),
            {stop, normal, S};
        false ->
            case Now - LastRecv >= ?KEEPALIVE_AFTER of
                true -> gen_tcp:send(Sock, edl_bt_wire:encode(keep_alive));
                false -> ok
            end,
            {noreply, S#{tick_timer := erlang:send_after(?TICK_INTERVAL, self(), tick)}}
    end;
handle_info(_Other, S) ->
    {noreply, S}.

%%-----------------------------------------------------------------------------
%% Protocol stages
%%-----------------------------------------------------------------------------

handshake_data(#{buf := Buf} = S) ->
    case byte_size(Buf) >= 68 of
        false ->
            {noreply, S};
        true ->
            case edl_bt_wire:decode_handshake(Buf) of
                {ok, #{info_hash := RemoteIH} = Handshake, Rest} ->
                    #{spec := #{info_hash := OurIH}} = S,
                    case RemoteIH =:= OurIH of
                        false ->
                            notify(S, {peer_failed, self(), info_hash_mismatch}),
                            {stop, normal, S};
                        true ->
                            S2 = post_handshake(Handshake, S),
                            messages_data(S2#{stage := messages, buf := Rest})
                    end;
                {error, Reason} ->
                    notify(S, {peer_failed, self(), {handshake, Reason}}),
                    {stop, normal, S}
            end
    end.

post_handshake(Handshake, #{sock := Sock, spec := Spec, torrent := TorrentPid} = S) ->
    #{piece_count := Count, have := Have, need_pieces := NeedPieces} = Spec,
    case Have =/= 0 of
        true ->
            gen_tcp:send(Sock, edl_bt_wire:encode({bitfield, edl_bt_piece:bitfield(Have, Count)}));
        false ->
            ok
    end,
    %% Skeleton policy: no upload limiter yet, so everyone is unchoked.
    gen_tcp:send(Sock, edl_bt_wire:encode(unchoke)),
    case NeedPieces of
        true -> gen_tcp:send(Sock, edl_bt_wire:encode(interested));
        false -> ok
    end,
    TorrentPid ! {peer_ready, self(), Handshake},
    S.

messages_data(#{buf := Buf, torrent := TorrentPid} = S) ->
    case edl_bt_wire:take(Buf) of
        {ok, Msg, Rest} ->
            TorrentPid ! {peer_msg, self(), Msg},
            messages_data(S#{buf := Rest});
        more ->
            {noreply, S};
        {error, Reason} ->
            notify(S, {peer_failed, self(), {protocol, Reason}}),
            {stop, normal, S}
    end.

%%-----------------------------------------------------------------------------
%% Client API
%%-----------------------------------------------------------------------------

handle_cast({send, Msgs}, #{sock := Sock} = S) when is_list(Msgs) ->
    send_data([edl_bt_wire:encode(M) || M <- Msgs], Sock, S);
handle_cast({send, Msg}, #{sock := Sock} = S) ->
    send_data(edl_bt_wire:encode(Msg), Sock, S);
handle_cast(stop, S) ->
    {stop, normal, S};
handle_cast(_Other, S) ->
    {noreply, S}.

handle_call(_Request, _From, S) ->
    {reply, {error, bad_request}, S}.

send_data(Data, Sock, S) ->
    case gen_tcp:send(Sock, Data) of
        ok ->
            {noreply, S};
        {error, Reason} ->
            notify(S, {peer_failed, self(), {send, Reason}}),
            {stop, normal, S}
    end.

terminate(_Reason, #{sock := Sock}) when Sock =/= undefined ->
    gen_tcp:close(Sock),
    ok;
terminate(_Reason, _S) ->
    ok.

code_change(_OldVsn, S, _Extra) ->
    {ok, S}.

notify(#{torrent := TorrentPid}, Msg) ->
    TorrentPid ! Msg,
    ok.

now_ms() ->
    erlang:monotonic_time(millisecond).
