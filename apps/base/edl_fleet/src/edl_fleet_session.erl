%% Ranch owns admission and the connection cap. Each session is the sole
%% socket owner. The fixed deadline is never extended by a partial frame.
-module(edl_fleet_session).
-behaviour(ranch_protocol).
-export([start_link/4,send/3,receive_frame/2,channel/2]).

start_link(Ref,_,_,Opts) ->
    {ok,spawn_link(fun() -> accept(Ref,Opts) end)}.

accept(Ref,Opts) ->
    case ranch:handshake(Ref) of
        {ok,S} ->
            try
                {ok,Der} = ssl:peercert(S),
                Cert = binary:encode_hex(crypto:hash(sha256,Der),lowercase),
                case receive_frame(S,10000) of
                    {ok,hello,H} -> join(S,H,Cert,Opts);
                    {ok,Type,M} when Type =:= relay_open; Type =:= relay_ready ->
                        edl_fleet_relay:attach(S,Cert,Type,M);
                    _ -> bad_frame(S)
                end
            catch _:_ -> ok
            after ssl:close(S) end;
        _ -> ok
    end.

join(S,H,Cert,#{interval := Interval,timeout := Timeout} = Opts) ->
    Ref = monitor(process,edl_fleet_registry),
    case edl_fleet_registry:call({admit,H,Cert}) of
        {ok,Drained} ->
            Id = maps:get(<<"node_id">>,H),
            {ok,{IP,_}} = ssl:peername(S),
            ok = edl_fleet_registry:call({frame,Id,address,IP}),
            Extra = edl_fleet_handoff:admission(Opts,H),
            Channel = channel(S,H),
            ok = send(S,admitted,Extra#{<<"etf">> => maps:get(<<"etf">>,H,false) =:= true,
                                  <<"session_id">> => binary:encode_hex(crypto:strong_rand_bytes(16)),
                                  <<"local_queue">> => true, <<"web_seed_stats">> => true,
                                  <<"review_files">> => true, <<"update_handoff">> => true, <<"collision">> => true, <<"http_diagnostics">> => true,<<"heartbeat_interval">> => Interval,<<"heartbeat_timeout">> => Timeout}),
            case Drained of true -> ok = send(Channel,drain,empty); false -> ok end,
            ok = ssl:setopts(S,[{active,once}]),
            erlang:send_after(Interval*1000,self(),beat),
            loop(Channel,Id,Ref,Opts,now_ms(),<<>>);
        {error,Reason} -> send(S,rejected,#{<<"reason">> => atom_to_binary(Reason)})
    end.

now_ms() -> erlang:monotonic_time(millisecond).

%% Negotiate per TLS connection. The admission and relay handshakes stay JSON.
channel(Socket,#{<<"etf">> := true}) -> {fleet,Socket,etf};
channel(Socket,_) -> {fleet,Socket,json}.

loop({fleet,Socket,_} = S,Id,Ref,#{interval := I,timeout := T} = Opts,Last,Buf) ->
    receive
        {ssl,Socket,Data} ->
            case frames(S,Id,<<Buf/binary,Data/binary>>,Last) of
                {ok,Rest,Seen} ->
                    ok = ssl:setopts(Socket,[{active,once}]),
                    loop(S,Id,Ref,Opts,Seen,Rest);
                error -> bad_frame(S)
            end;
        beat ->
            case now_ms()-Last < T*1000 of
                true ->
                    ok = send(S,ping,empty),
                    erlang:send_after(I*1000,self(),beat),
                    loop(S,Id,Ref,Opts,Last,Buf);
                false -> ok
            end;
        {request,Type,Msg} ->
            ok = send(S,Type,Msg),
            loop(S,Id,Ref,Opts,Last,Buf);
        Action when Action =:= drain; Action =:= undrain ->
            ok = send(S,Action,empty),
            loop(S,Id,Ref,Opts,Last,Buf);
        {'DOWN',Ref,process,_,_} -> ok;
        revoke -> ok;
        {ssl_closed,Socket} -> ok;
        {ssl_error,Socket,_} -> ok
    after max(0,T*1000-(now_ms()-Last)) -> ok end.

frames({fleet,_,Codec} = S,Id,Buf,Last) ->
    case edl_fleet_wire:decode(Buf,Codec) of
        more -> {ok,Buf,Last};
        {ok,ping,empty,Rest} -> ok = send(S,pong,empty),frames(S,Id,Rest,Last);
        {ok,pong,empty,Rest} ->
            Now = now_ms(),
            case Now-Last >= 500 of
                true -> gen_server:cast(edl_fleet_registry,{seen,Id,self()});
                false -> ok
            end,
            frames(S,Id,Rest,Now);
        {ok,event,#{<<"type">> := Special},_}
          when Special =:= <<"node_revoked">>; Special =:= <<"delegate_lost">> -> error;
        {ok,Type,Msg,Rest} when Type =:= task_list; Type =:= snapshot; Type =:= event;
                                Type =:= op_reply; Type =:= peers; Type =:= authorize ->
            case edl_fleet_registry:call({frame,Id,Type,Msg}) of
                {ok,Reply} when Type =:= peers; Type =:= authorize ->
                    ok = send(S,Type,Reply),
                    frames(S,Id,Rest,Last);
                ok when Type =/= peers, Type =/= authorize -> frames(S,Id,Rest,Last);
                {error,node_unavailable} ->
                    logger:info("Fleet registry unavailable, skipping control frame"),
                    frames(S,Id,Rest,Last);
                _ -> error
            end;
        _ -> error
    end.

bad_frame(S) ->
    send(S,error,#{<<"code">> => <<"invalid_frame">>,<<"message">> => <<"Invalid control frame">>}).

send(S,task_start,#{parts := Data,<<"ref">> := R} = Payload) ->
    ok = send_parts(S,R,Data,0),
    send(S,task_start,maps:remove(parts,Payload));
send({fleet,S,Codec},Type,Payload) ->
    case edl_fleet_wire:encode(Type,Payload,Codec) of
        {ok,B} -> ssl:send(S,B);
        Error -> Error
    end;
send(S,Type,Payload) -> send({fleet,S,json},Type,Payload).

send_parts(_,_,Data,Offset) when Offset =:= byte_size(Data) -> ok;
send_parts(S,R,Data,Offset) ->
    {Next,Part} = edl_fleet_wire:torrent_part(R,Data,Offset),
    ok = send(S,torrent_part,Part),
    send_parts(S,R,Data,Next).

receive_frame(S,Timeout) ->
    End = now_ms()+Timeout,
    case ssl:recv(S,8,Timeout) of
        {ok,<<_:16,0:16,N:32>> = Header} when N =< 65536 ->
            case N of
                0 -> parse(Header);
                _ ->
                    case ssl:recv(S,N,max(0,End-now_ms())) of
                        {ok,Body} -> parse(<<Header/binary,Body/binary>>);
                        Err -> Err
                    end
            end;
        _ -> {error,bad_frame}
    end.

parse(B) ->
    case edl_fleet_wire:decode(B) of
        {ok,Type,Payload,<<>>} -> {ok,Type,Payload};
        _ -> {error,bad_frame}
    end.
