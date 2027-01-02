%% One BEP 29 stream. Only the UDP owner accepts new connection IDs.
%% ST_STATE carries the next sequence number but consumes no sequence
%% space, as in libutp utp_process_incoming (the BEP diagram increments
%% it despite the ST_STATE definition). SYN consumes one sequence number.
-module(edl_bt_utp_stream).
-behaviour(gen_server).
-export([start/5]).
-export([init/1,handle_continue/2,handle_call/3,handle_cast/2,handle_info/2,terminate/2]).

-define(WINDOW,262144).
-define(MAX_SEND,2097152).

start(Owner,Sock,Addr,Id,Mode) ->
    gen_server:start(?MODULE,[Owner,Sock,Addr,Id,Mode],[]).

ms() -> erlang:monotonic_time(millisecond).
stamp() -> erlang:monotonic_time(microsecond) band 16#ffffffff.
add(A,N) -> (A+N) band 65535.

init([Owner,Sock,Addr,Id,Mode]) ->
    monitor(process,Owner),
    erlang:send_after(50,self(),tick),
    Base = #{owner => Owner,sock => Sock,addr => Addr,handle => {utp,self(),Addr},
             peer => undefined,watch => undefined,reader => none,opened => ms(),
             cc => edl_bt_utp:new(),window => ?WINDOW,rx => #{},in => <<>>,out => <<>>,
             flight => [],delay => 0,dups => 0,closing => false,fin => undefined,
             last => ms(),attempts => 0},
    case Mode of
        Peer when is_pid(Peer) ->
            S = Base#{peer := Peer,watch := monitor(process,Peer),phase => connecting,
                      id => add(Id,1),seq => 2,ack => 0,acked => 0},
            {ok,S,{continue,syn}};
        {syn,#{id := Remote,seq := Seq,ts := TS,window := W}} ->
            <<N:16>> = crypto:strong_rand_bytes(2),
            S = Base#{phase => accepting,id => Remote,seq => N,ack => Seq,acked => add(N,-1),
                      delay := (stamp()-TS) band 16#ffffffff,window := W},
            {ok,S,{continue,state}}
    end.

%% Release the UDP owner from gen_server:start before the first socket send.
handle_continue(syn,S) -> {noreply,syn(S)};
handle_continue(state,S) -> {noreply,state(S)}.

handle_call(connected,From,#{phase := connecting} = S) -> {noreply,S#{reader := {connect,From}}};
handle_call(connected,_,#{phase := established} = S) -> {reply,ok,S};
handle_call({transfer,P},_,#{watch := Old} = S) ->
    case Old of undefined -> ok; _ -> demonitor(Old,[flush]) end,
    {reply,ok,S#{peer := P,watch := monitor(process,P)}};
handle_call({recv,N},From,#{reader := none} = S) ->
    {noreply,deliver(S#{reader := {passive,N,From}})};
handle_call({send,B},_,#{out := Q,phase := established,closing := false} = S)
  when byte_size(Q)+byte_size(B) =< ?MAX_SEND ->
    {reply,ok,pump(S#{out := <<Q/binary,B/binary>>})};
handle_call(_,_,S) -> {reply,{error,closed},S}.

handle_cast(active,S) -> {noreply,deliver(S#{reader := active})};
handle_cast(close,S) -> close(S);
handle_cast(_,S) -> {noreply,S}.

handle_info({'DOWN',_,process,P,_},#{owner := P} = S) -> {stop,normal,S};
handle_info({'DOWN',R,process,_,_},#{watch := R} = S) -> close(S);
handle_info({packet,_,#{type := reset}},S) -> {stop,normal,S};
handle_info({packet,Queued,Packet},S) ->
    atomics:sub(Queued,1,1),
    case packet(Packet,S) of
        stop -> {stop,normal,S};
        Next -> {noreply,pump(Next)}
    end;
handle_info(tick,S) ->
    case tick(ms(),S) of
        stop -> {stop,normal,S};
        Next ->
            erlang:send_after(50,self(),tick),
            {noreply,pump(Next)}
    end;
handle_info(_,S) -> {noreply,S}.

packet(#{type := syn,seq := Seq},#{phase := accepting,ack := Seq} = S) -> state(S);
packet(#{type := syn},S) -> S;
packet(#{type := state,seq := Seq,ack := 1} = P,#{phase := connecting,reader := R} = S) ->
    case R of {connect,From} -> gen_server:reply(From,ok); _ -> ok end,
    observe(P,S#{phase := established,ack := add(Seq,-1),acked := 1,reader := none,attempts := 0});
packet(_,#{phase := connecting} = S) -> S;
packet(#{type := data,ack := Ack,seq := Seq} = P,#{phase := accepting,acked := Ack,
                                                   ack := Last,handle := Sock} = S) ->
    case Seq =:= add(Last,1) of
        true ->
            %% Only a peer acknowledging our random SYN response may
            %% reach the normal, capped BitTorrent handshake reader.
            spawn(fun() ->
                case catch gen_server:call(edl_bt_listener,{admit,Sock},2000) of
                    ok -> ok;
                    _ -> edl_bt_socket:close(Sock)
                end
            end),
            packet(P,S#{phase := established});
        false -> state(S)
    end;
packet(_,#{phase := accepting} = S) -> S;
packet(#{type := Type,ack := Ack} = P,#{seq := Next} = S) ->
    case edl_bt_utp:delta(Ack,Next) < 0 of
        false -> S;
        true ->
            Updated = acknowledge(P,observe(P,S)),
            case Type of
                state -> Updated;
                _ -> incoming(P,Updated)
            end
    end.

observe(#{ts := TS,window := W},S) ->
    S#{delay := (stamp()-TS) band 16#ffffffff,window := W,last := ms()}.

incoming(#{seq := Seq,type := T,data := Data},#{rx := Rx,ack := Ack,fin := Fin} = S) ->
    Distance = edl_bt_utp:delta(Seq,Ack),
    case Distance > 0 andalso Distance =< 512 andalso byte_size(Data) =< free(S)
         andalso (Fin =:= undefined orelse edl_bt_utp:delta(Seq,Fin) =< 0) of
        false -> state(S);
        true ->
            Updated = case T of fin -> S#{fin := Seq}; _ -> S end,
            drain(Updated#{rx := Rx#{Seq => {T,Data}}})
    end.

drain(#{ack := Ack,rx := Rx,in := In} = S) ->
    Next = add(Ack,1),
    case maps:take(Next,Rx) of
        error -> state(deliver(S));
        {{fin,_},_} -> state(deliver(S#{ack := Next,rx := #{}})),stop;
        {{data,B},Rest} -> drain(S#{ack := Next,rx := Rest,in := <<In/binary,B/binary>>})
    end.

deliver(#{reader := {passive,N,From},in := In} = S) when byte_size(In)>=N ->
    <<Data:N/binary,Rest/binary>> = In,
    gen_server:reply(From,{ok,Data}),
    S#{reader := none,in := Rest};
deliver(#{reader := active,peer := P,in := In,handle := Sock} = S) when is_pid(P),In =/= <<>> ->
    P ! {tcp,Sock,In},
    Next = S#{reader := none,in := <<>>},
    case free(S)<1200 of true -> state(Next); false -> Next end;
deliver(S) -> S.

free(#{rx := Rx,in := In}) ->
    ?WINDOW-byte_size(In)-lists:sum([byte_size(B) || {_,B} <- maps:values(Rx)]).

acknowledge(#{ack := Ack,sack := Mask,delay := Delay,type := Type},
            #{flight := Flight,acked := Old,cc := CC,dups := D} = S) ->
    Delta = edl_bt_utp:delta(Ack,Old),
    case Delta < 0 of
        true -> S;
        false ->
            {Received,Left} = lists:partition(fun({N,_,_,_}) ->
                Off = edl_bt_utp:delta(N,Ack),
                Off =< 0 orelse edl_bt_utp:selective(Off,Mask)
            end,Flight),
            Now = ms(),
            Updated = lists:foldl(fun({_,B,Sent,Attempts},C) ->
                Sample = case Attempts of 1 -> max(1,Now-Sent); _ -> undefined end,
                edl_bt_utp:ack(C,Now,Delay,byte_size(B),Sample)
            end,CC,Received),
            Dups = case {Delta,Type,Left} of
                {0,state,[_|_]} -> D+max(1,length(Received));
                _ -> 0
            end,
            S1 = S#{cc := Updated,flight := Left,acked := Ack,dups := Dups},
            case Left of
                [{N,_,_,1}|_] ->
                    Past = [I || {I,_,_,_} <- Received,edl_bt_utp:delta(I,N)>0],
                    case Dups>=3 orelse length(Past)>=3 of
                        true -> resend(S1#{cc := edl_bt_utp:loss(Updated),dups := 0});
                        false -> S1
                    end;
                _ -> S1
            end
    end.

pump(#{phase := established,out := Q,flight := Flight,window := W,
       seq := N,cc := #{cwnd := Max}} = S) when Q =/= <<>>,length(Flight)<512 ->
    Sent = lists:sum([byte_size(B) || {_,B,_,_} <- Flight]),
    Len = min(1200,min(byte_size(Q),min(W,Max)-Sent)),
    case Len > 0 of
        false -> S;
        true ->
            <<Chunk:Len/binary,Rest/binary>> = Q,
            send(data,N,Chunk,S),
            pump(S#{seq := add(N,1),out := Rest,flight := Flight++[{N,Chunk,ms(),1}]})
    end;
pump(S) -> S.

resend(#{flight := [{N,B,_,Times}|Tail]} = S) ->
    send(data,N,B,S),
    S#{flight := [{N,B,ms(),Times+1}|Tail]}.

tick(Now,#{phase := Phase,opened := At} = S) when Phase =/= established,Now-At >= 5000 ->
    _ = S, stop;
tick(Now,#{phase := connecting,last := Last,cc := #{rto := R} = C} = S) when Now-Last >= R ->
    syn(S#{cc := edl_bt_utp:timeout(C)});
tick(Now,#{phase := established,peer := undefined,opened := At}) when Now-At > 10000 -> stop;
tick(Now,#{closing := true,opened := At}) when Now-At > 5000 -> stop;
tick(_,#{closing := true,out := <<>>,flight := [],seq := Seq} = S) ->
    send(fin,Seq,<<>>,S),stop;
tick(Now,#{flight := [{_,_,At,N}|_],cc := #{rto := R} = C} = S) when Now-At >= R ->
    case N>=5 of true -> stop; false -> resend(S#{cc := edl_bt_utp:timeout(C)}) end;
tick(Now,#{flight := [],out := Q,cc := #{rto := R} = C,last := Last} = S)
  when Q =/= <<>>,Now-Last>=R ->
    S#{cc := edl_bt_utp:timeout(C),last := Now,window := max(1,maps:get(window,S))};
tick(_,S) -> S.

syn(#{id := Id} = S) ->
    send(syn,1,<<>>,S#{id := add(Id,-1)}),
    S#{last := ms()}.

state(#{seq := N} = S) -> send(state,N,<<>>,S), S.

send(Type,N,Data,#{sock := Sock,addr := {IP,Port},id := Id,ack := Ack,delay := Delay,rx := Rx} = S) ->
    {ok,B} = edl_bt_utp:encode(#{type => Type,id => Id,ts => stamp(),delay => Delay,window => free(S),
                                  seq => N,ack => Ack,data => Data,sack => edl_bt_utp:sack(Ack,maps:keys(Rx))}),
    case gen_udp:send(Sock,IP,Port,B) of ok -> ok; _ -> exit(normal) end.

close(#{phase := established} = S) -> {noreply,S#{closing := true,opened := ms()}};
close(S) -> {stop,normal,S}.

terminate(_,#{peer := P,handle := Sock,reader := Reader}) ->
    case Reader of
        {connect,F} -> gen_server:reply(F,{error,closed});
        {passive,_,F} -> gen_server:reply(F,{error,closed});
        _ -> ok
    end,
    case is_pid(P) of true -> P ! {tcp_closed,Sock}; false -> ok end,
    ok.
