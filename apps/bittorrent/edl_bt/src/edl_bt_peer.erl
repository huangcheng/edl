%% One process per remote peer connection. Owns the byte stream, performs
%% the handshake, decodes wire messages and forwards them to the torrent
%% process. Started unlinked; the torrent monitors this process, and this
%% process monitors the torrent so neither side leaks a socket.
%%
%% Outgoing messages are queued until the handshake completes, so a bitfield
%% is always the first message after the handshake (BEP-3).
-module(edl_bt_peer).
-behaviour(gen_server).

-export([start/2, start_inbound/2, send/2, stop/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-define(CONNECT_TIMEOUT, 5000).
-define(TICK_INTERVAL, 30000).
-define(KEEPALIVE_AFTER, 120000).  %% BEP-3 suggests keep-alives every 2 min
-define(IDLE_TIMEOUT, 300000).
-define(HANDSHAKE_LEN, 68).
-define(MAX_FRAME, 4194304).

%% Outbound: Spec #{addr, info_hash, peer_id, reserved, piece_count, have, need_pieces}
start(TorrentPid, Spec) ->
    gen_server:start(?MODULE, [outbound, TorrentPid, Spec], []).

%% Inbound: the listener has already accepted the socket and read the
%% remote handshake; the peer adopts the socket via `{adopt_socket, ...}`.
start_inbound(TorrentPid, Spec) ->
    gen_server:start(?MODULE, [inbound, TorrentPid, Spec], []).

send(Pid, Msg) ->
    gen_server:cast(Pid, {send, Msg}).

stop(Pid) ->
    gen_server:cast(Pid, stop).

init([outbound, TorrentPid, Spec]) ->
    erlang:monitor(process, TorrentPid),
    self() ! connect,
    {ok, #{
        torrent => TorrentPid,
        spec => Spec,
        sock => undefined,
        buf => [],
        buf_size => 0,
        outbound => true,
        stage => connect,
        last_recv => now_ms(),
        tick_timer => erlang:send_after(?TICK_INTERVAL, self(), tick),
        pending => []
    }};
init([inbound, TorrentPid, Spec]) ->
    erlang:monitor(process, TorrentPid),
    {ok, #{
        torrent => TorrentPid,
        spec => Spec,
        sock => undefined,
        buf => [],
        buf_size => 0,
        stage => awaiting,
        last_recv => now_ms(),
        tick_timer => undefined,
        pending => []
    }}.

%%-----------------------------------------------------------------------------
%% Socket events
%%-----------------------------------------------------------------------------

handle_info(connect, #{spec := Spec} = S) ->
    Mode = edl_bt_obfuscation:mode(),
    Transport = maps:get(transport,Spec,tcp),
    Streams = case Transport of
        fleet -> [{fleet,maps:get(info_hash,Spec)}];
        utp -> [utp,tcp];
        tcp -> [tcp]
    end,
    Methods = case Mode of disabled -> [plain]; enabled -> [mse,plain]; required -> [mse] end,
    %% A managed stream is already mutually authenticated and encrypted.
    %% Never dial a data endpoint via a public peer transport.
    Choices = case Transport of fleet -> [plain]; _ -> Methods end,
    case dial([{T,M} || M <- Choices,T <- Streams],Spec) of
        {ok,Sock,Hello,Cipher} ->
            edl_bt_socket:active(Sock),
            handshake_data(push_buf(Hello,S#{sock := Sock,stage := handshake,cipher => Cipher}));
        {error,Reason} ->
            notify(S,{peer_failed,self(),{connect,Reason}}),
            {stop,normal,S}
    end;
handle_info({adopt_socket,Sock,Handshake,Rest},S) ->
    handle_info({adopt_socket,Sock,Handshake,Rest,plain},S);
handle_info({adopt_socket, Sock, Handshake, Rest,Cipher}, #{stage := awaiting} = S) ->
    ok = case Sock of
        {fleet,_,_} -> edl_bt_socket:active(Sock);
        {utp,_,_} -> edl_bt_socket:active(Sock);
        _ -> inet:setopts(Sock, [binary, {packet, raw}, {active, once}, {nodelay, true},
                                  {send_timeout, 10000}, {send_timeout_close, true}])
    end,
    S1 = S#{sock := Sock,cipher => Cipher,
            stage := messages,
            buf => [Rest],
            buf_size => byte_size(Rest),
            last_recv => now_ms(),
            tick_timer => erlang:send_after(?TICK_INTERVAL, self(), tick)},
    case post_handshake(Handshake, S1) of
        {ok, S2} -> messages_data(S2);
        {stop, S2} -> {stop, normal, S2}
    end;
handle_info({ssl,Sock,Data},#{sock := {fleet,Sock,_} = Stream} = S) ->
    handle_info({tcp,Stream,Data},S);
handle_info({fleet_closed,Sock},#{sock := {fleet,Sock,_} = Stream} = S) ->
    handle_info({tcp_closed,Stream},S);
handle_info({ssl_closed,Sock},#{sock := {fleet,Sock,_} = Stream} = S) ->
    handle_info({tcp_closed,Stream},S);
handle_info({ssl_error,Sock,Reason},#{sock := {fleet,Sock,_} = Stream} = S) ->
    handle_info({tcp_error,Stream,Reason},S);
handle_info({tcp, Sock, Data}, #{sock := Sock} = S) ->
    edl_bt_socket:active(Sock),
    S2 = push_buf(edl_bt_obfuscation:decode(maps:get(cipher,S),Data), S#{last_recv := now_ms()}),
    case maps:get(stage, S2) of
        handshake -> handshake_data(S2);
        messages -> messages_data(S2);
        _ -> {noreply, S2}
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
                true -> send_wire(Sock,edl_bt_wire:encode(keep_alive),S);
                false -> ok
            end,
            {noreply, S#{tick_timer := erlang:send_after(?TICK_INTERVAL, self(), tick)}}
    end;
handle_info({'DOWN', _Ref, process, Pid, _Reason}, #{torrent := Pid} = S) ->
    {stop, normal, S};
handle_info(_Other, S) ->
    {noreply, S}.

%%-----------------------------------------------------------------------------
%% Protocol stages
%%-----------------------------------------------------------------------------

%% A failed negotiation always discards the whole stream. Only enabled
%% permits a new plaintext connection after all MSE attempts fail.
dial([{Transport,Method}|More],#{addr := Addr,info_hash := H,peer_id := Id,reserved := R} = Spec) ->
    case open(Transport,Addr) of
        {ok,Sock} ->
            Hello = edl_bt_wire:encode_handshake(R,H,Id),
            Exchange = case Method of
                mse -> edl_bt_obfuscation:connect(Sock,H,Hello,?CONNECT_TIMEOUT);
                plain ->
                    case edl_bt_socket:send(Sock,Hello) of
                        ok -> {ok,plain};
                        Other -> Other
                    end
            end,
            Result = case Exchange of
                {ok,Cipher} ->
                    case edl_bt_socket:recv(Sock,?HANDSHAKE_LEN,?CONNECT_TIMEOUT) of
                        {ok,Bytes} -> {ok,Sock,edl_bt_obfuscation:decode(Cipher,Bytes),Cipher};
                        Err -> Err
                    end;
                Err -> Err
            end,
            case Result of
                {ok,_,_,_} -> Result;
                {error,Why} ->
                    edl_bt_socket:close(Sock),
                    retry_dial(More,Spec,{handshake,Why})
            end;
        {error,Why} -> retry_dial(More,Spec,Why)
    end.

%% Keep the final cause across transport and encryption fallback. Only
%% the torrent's fixed set of counters can leave the worker.
retry_dial([],_,Reason) -> {error,Reason};
retry_dial(More,Spec,_) -> dial(More,Spec).

open({fleet,Hash},Addr) ->
    try
        Provider = ets:lookup_element(edl_fleet_share,bt_provider,2),
        Provider:dial_bt(Addr,Hash)
    catch _:_ -> {error,fleet_denied} end;
open(utp,Addr) -> edl_bt_utp_owner:connect(edl_bt_utp_owner,Addr,?CONNECT_TIMEOUT);
open(tcp,{Ip,Port}) ->
    Family = case tuple_size(Ip) of 8 -> inet6; _ -> inet end,
    Opts = [Family,binary,{packet,raw},{active,false},{nodelay,true},
            {send_timeout,10000},{send_timeout_close,true}],
    gen_tcp:connect(Ip,Port,Opts,?CONNECT_TIMEOUT).

send_wire(Sock,Data,S) ->
    edl_bt_socket:send(Sock,edl_bt_obfuscation:encode(maps:get(cipher,S),Data)).

handshake_data(#{buf_size := Size} = S) when Size < ?HANDSHAKE_LEN ->
    {noreply, S};
handshake_data(#{buf := Chunks} = S) ->
    Bin = iolist_to_binary(lists:reverse(Chunks)),
    case edl_bt_wire:decode_handshake(Bin) of
        {ok, #{info_hash := RemoteIH} = Handshake, Rest} ->
            #{info_hash := OurIH} = maps:get(spec, S),
            ValidId = case maps:get(transport,maps:get(spec,S),tcp) of
                fleet -> case maps:get(peer_id,Handshake) of <<"-EDFL01-",_:96>> -> true; _ -> false end;
                _ -> true
            end,
            case RemoteIH =:= OurIH andalso ValidId of
                false ->
                    notify(S, {peer_failed, self(), info_hash_mismatch}),
                    {stop, normal, S};
                true ->
                    S2 = set_buf(Rest, S#{stage := messages}),
                    case post_handshake(Handshake, S2) of
                        {ok, S3} -> messages_data(S3);
                        {stop, S3} -> {stop, normal, S3}
                    end
            end;
        {error, Reason} ->
            notify(S, {peer_failed, self(), {handshake, Reason}}),
            {stop, normal, S}
    end.

post_handshake(Handshake, #{sock := Sock, spec := Spec, pending := Pending} = S) ->
    #{piece_count := Count, have := Have} = Spec,
    Fast = edl_bt_wire:fast(maps:get(reserved, Spec, <<>>)) andalso
           edl_bt_wire:fast(maps:get(reserved, Handshake, <<>>)),
    Initial = case Fast of
                  true when Have =:= 0 -> [have_none];
                  true when Have =:= (1 bsl Count) - 1 -> [have_all];
                  _ -> [{bitfield, edl_bt_piece:bitfield(Have, Count)} || Have =/= 0]
              end,
    Outgoing = Initial ++ lists:reverse(Pending),
    case Outgoing of
        [] ->
            finish_handshake(Handshake, S);
        _ ->
            case send_wire(Sock,[edl_bt_wire:encode(M) || M <- Outgoing],S) of
                ok -> finish_handshake(Handshake, S);
                {error, Reason} ->
                    notify(S, {peer_failed, self(), {send, Reason}}),
                    {stop, S}
            end
    end.

finish_handshake(Handshake, #{sock := Sock, torrent := TorrentPid} = S) ->
    case edl_bt_socket:peername(Sock) of
        {ok, Addr} ->
            Transport = case Sock of {utp,_,_} -> utp; {fleet,_,_} -> fleet; _ -> tcp end,
            TorrentPid ! {peer_ready, self(), Handshake#{transport => Transport,
                                                        outbound => maps:get(outbound,S,false)}, Addr},
            {ok, S#{pending := []}};
        {error, Reason} ->
            %% the peer went away between its handshake and now
            notify(S, {peer_failed, self(), {peername, Reason}}),
            {stop, S}
    end.

messages_data(#{buf_size := Size} = S) when Size < 4 ->
    {noreply, S};
messages_data(#{buf := Chunks, buf_size := Size} = S) ->
    case frame_len(Chunks, Size) of
        need_more ->
            {noreply, S};
        {ok, Len} when Len > ?MAX_FRAME ->
            notify(S, {peer_failed, self(), {protocol, {frame_too_large, Len}}}),
            {stop, normal, S};
        {ok, Len} when Size < 4 + Len ->
            {noreply, S};
        {ok, _Len} ->
            Bin = iolist_to_binary(lists:reverse(Chunks)),
            decode_messages(Bin, [], S)
    end.

decode_messages(Bin, Acc, S) ->
    case edl_bt_wire:take(Bin) of
        {ok, keep_alive, Rest} ->
            decode_messages(Rest, Acc, S);
        {ok, Msg, Rest} ->
            decode_messages(Rest, [Msg | Acc], S);
        more ->
            S2 = set_buf(Bin, S),
            flush_msgs(Acc, S2);
        {error, Reason} ->
            notify(S, {peer_failed, self(), {protocol, Reason}}),
            {stop, normal, S}
    end.

flush_msgs([], S) ->
    {noreply, S};
flush_msgs(Acc, #{torrent := TorrentPid} = S) ->
    TorrentPid ! {peer_msgs, self(), lists:reverse(Acc)},
    {noreply, S}.

%%-----------------------------------------------------------------------------
%% Client API
%%-----------------------------------------------------------------------------

handle_cast({send, Msgs}, #{stage := messages} = S) when is_list(Msgs) ->
    send_data([edl_bt_wire:encode(M) || M <- Msgs], S);
handle_cast({send, Msg}, #{stage := messages} = S) ->
    send_data(edl_bt_wire:encode(Msg), S);
handle_cast({send, Msgs}, #{pending := Pending} = S) when is_list(Msgs) ->
    {noreply, S#{pending := lists:reverse(Msgs) ++ Pending}};
handle_cast({send, Msg}, #{pending := Pending} = S) ->
    {noreply, S#{pending := [Msg | Pending]}};
handle_cast(stop, S) ->
    {stop, normal, S};
handle_cast(_Other, S) ->
    {noreply, S}.

handle_call(_Request, _From, S) ->
    {reply, {error, bad_request}, S}.

send_data(Data, #{sock := Sock} = S) ->
    case send_wire(Sock,Data,S) of
        ok ->
            {noreply, S};
        {error, Reason} ->
            notify(S, {peer_failed, self(), {send, Reason}}),
            {stop, normal, S}
    end.

terminate(_Reason, #{sock := Sock}) when Sock =/= undefined ->
    edl_bt_socket:close(Sock),
    ok;
terminate(_Reason, _S) ->
    ok.

code_change(_OldVsn, S, _Extra) ->
    {ok, S}.

notify(#{torrent := TorrentPid}, Msg) ->
    TorrentPid ! Msg,
    ok.

%%-----------------------------------------------------------------------------
%% Buffer helpers
%%-----------------------------------------------------------------------------

%% Chunks are kept newest-first and only flattened once enough bytes for the
%% next frame are present; this avoids quadratic copying on large frames.
push_buf(Data, #{buf := Chunks, buf_size := Size} = S) ->
    S#{buf := [Data | Chunks], buf_size := Size + byte_size(Data)}.

set_buf(<<>>, S) ->
    S#{buf := [], buf_size := 0};
set_buf(Bin, S) ->
    S#{buf := [Bin], buf_size := byte_size(Bin)}.

%% The buffer is newest-first, so only a single-chunk buffer carries the
%% length prefix at its head; with several chunks queued the oldest bytes
%% (the start of the next frame) are at the tail and must be gathered.
frame_len([C], _Size) when byte_size(C) >= 4 ->
    <<Len:32, _/binary>> = C,
    {ok, Len};
frame_len(Chunks, Size) when Size >= 4 ->
    <<Len:32, _/binary>> = prefix_oldest(lists:reverse(Chunks), 4, []),
    {ok, Len};
frame_len(_Chunks, _Size) ->
    need_more.

prefix_oldest([], _Need, Acc) ->
    iolist_to_binary(lists:reverse(Acc));
prefix_oldest([C | Rest], Need, Acc) ->
    case byte_size(C) >= Need of
        true -> iolist_to_binary(lists:reverse([binary:part(C, 0, Need) | Acc]));
        false -> prefix_oldest(Rest, Need - byte_size(C), [C | Acc])
    end.

now_ms() ->
    erlang:monotonic_time(millisecond).
