%% Each side opens a fresh mTLS connection to the control listener.
%% The broker retains only socket handles and monitors. The two Ranch
%% owners each forward one TLS record at a time with send backpressure.
-module(edl_fleet_relay).
-behaviour(gen_server).
-export([start_link/0,attach/4,connect/4,answer/2]).
-export([init/1,handle_call/3,handle_cast/2,handle_info/2]).

start_link() -> gen_server:start_link({local,?MODULE},?MODULE,[],[]).

init([]) ->
    Rate = application:get_env(edl_engine,max_upload_rate,0),
    {ok,#{pairs => #{},bucket => edl_rate_limit:paced(Rate*1024,16384)}}.

member(Id) ->
    case ets:lookup(edl_fleet_nodes,Id) of
        [{_,#{connected := true,revoked := false,cert := Cert,pid := Pid}}] -> {Cert,Pid};
        _ -> denied
    end.

capacity(Id,Pairs) ->
    length([ok || #{a := A,b := B} <- maps:values(Pairs), A =:= Id orelse B =:= Id]) < 4.

handle_call({attach,S,Cert,relay_open,#{<<"node">> := A,<<"peer">> := B,<<"ref">> := R,
                                      <<"key">> := K} = M},{P,_},#{pairs := Pairs} = State) ->
    Available = map_size(Pairs) < 64 andalso not maps:is_key(R,Pairs) andalso
                capacity(A,Pairs) andalso capacity(B,Pairs),
    Allowed = case ets:lookup(edl_fleet_meta,{directory,B}) of
        [{_,{_,_,Index}}] -> edl_fleet_directory:permitted(A,B,K,Index);
        _ -> false
    end,
    case {Available andalso Allowed,member(A),member(B)} of
        {true,{Cert,CA},{Pin,CB}} ->
            Timer = erlang:send_after(10000,self(),{expire,R}),
            Entry = #{a => A,b => B,cert => Cert,pin => Pin,first => {P,S},timer => Timer,
                      monitors => [monitor(process,X) || X <- [CA,CB,P]]},
            CB ! {request,relay_open,M},
            {reply,wait,State#{pairs := Pairs#{R => Entry}}};
        _ -> {reply,denied,State}
    end;
handle_call({attach,S,Pin,relay_ready,#{<<"ref">> := R,<<"node">> := B}},{P,_},
            #{pairs := Pairs} = State) ->
    case maps:find(R,Pairs) of
        {ok,#{a := A,b := B,cert := Cert,pin := Pin,first := {Q,T},timer := Timer,
              monitors := Refs} = E} ->
            case {member(A),member(B)} of
                {{Cert,_},{Pin,_}} ->
                    erlang:cancel_timer(Timer),
                    Q ! {pair,R,P,S,B,Pin},
                    P ! {pair,R,Q,T,A,Cert},
                    Live = maps:remove(timer,E#{second => P,monitors := [monitor(process,P)|Refs]}),
                    {reply,wait,State#{pairs := Pairs#{R := Live}}};
                _ -> {reply,denied,State}
            end;
        _ -> {reply,denied,State}
    end;
handle_call({pace,N},_,#{bucket := Bucket} = State) ->
    {Ok,New} = edl_rate_limit:allow(Bucket,N,erlang:monotonic_time(millisecond)),
    Reply = case Ok of true -> ok; false -> {wait,edl_rate_limit:wait_ms(New,N)} end,
    {reply,Reply,State#{bucket := New}};
handle_call(_,_,State) -> {reply,denied,State}.

handle_cast(_,State) -> {noreply,State}.
handle_info({expire,R},#{pairs := Pairs} = State) ->
    case maps:find(R,Pairs) of
        {ok,#{timer := _}} -> {noreply,remove(R,State)};
        _ -> {noreply,State}
    end;
handle_info({'DOWN',Ref,process,_,_},#{pairs := Pairs} = State) ->
    Lost = [R || {R,#{monitors := Refs}} <- maps:to_list(Pairs),lists:member(Ref,Refs)],
    {noreply,lists:foldl(fun remove/2,State,Lost)};
handle_info(_,State) -> {noreply,State}.

remove(R,#{pairs := Pairs} = State) ->
    {#{first := {P,_},monitors := Refs} = E,Rest} = maps:take(R,Pairs),
    [demonitor(Ref,[flush]) || Ref <- Refs],
    P ! relay_closed,
    case E of
        #{second := Other} -> Other ! relay_closed;
        #{timer := Timer} -> erlang:cancel_timer(Timer)
    end,
    State#{pairs := Rest}.

attach(S,Cert,Type,#{<<"ref">> := R} = Msg) ->
    Ref = monitor(process,?MODULE),
    wait = gen_server:call(?MODULE,{attach,S,Cert,Type,Msg}),
    receive
        {pair,R,Pid,Out,Peer,Pin} ->
            ok = edl_fleet_session:send(S,relay_ready,#{<<"ref">> => R,<<"peer">> => Peer,<<"pin">> => Pin}),
            %% Never interleave raw bytes with the other end's ready frame.
            Pid ! {ready,R},
            receive
                {ready,R} -> forward(S,Out,Ref);
                relay_closed -> ok;
                {'DOWN',Ref,process,_,_} -> ok
            after 5000 -> ok end;
        relay_closed -> ok;
        {'DOWN',Ref,process,_,_} -> ok
    after 10000 -> ok end.

forward(S,Out,Ref) ->
    ok = ssl:setopts(S,[{active,once}]),
    receive
        {ssl,S,Bin} when byte_size(Bin) =< 4194304 ->
            pipe(Out,Bin),
            forward(S,Out,Ref);
        {ssl_closed,S} -> ok;
        {ssl_error,S,_} -> ok;
        relay_closed -> ok;
        {'DOWN',Ref,process,_,_} -> ok
    after 300000 -> ok end.

pipe(_,<<>>) -> ok;
pipe(S,Bin) ->
    N = min(byte_size(Bin),16384),
    case gen_server:call(?MODULE,{pace,N}) of
        ok ->
            <<Data:N/binary,Rest/binary>> = Bin,
            ok = ssl:send(S,Data),
            pipe(S,Rest);
        {wait,T} ->
            receive relay_closed -> exit(normal) after T -> pipe(S,Bin) end
    end.

%% Client half. The control attests the other leaf's pin to both sides.
connect(#{id := Id} = Config,Peer,Pin,K) ->
    R = binary:encode_hex(crypto:strong_rand_bytes(16),lowercase),
    M = #{<<"node">> => Id,<<"peer">> => Peer,<<"ref">> => R,<<"key">> => K},
    case client(Config,relay_open,M,Peer) of
        {ok,S,Pin} -> {ok,S};
        {ok,S,_} -> ssl:close(S),{error,fleet_denied};
        Error -> Error
    end.

answer(#{id := Id} = Config,#{<<"node">> := Peer,<<"peer">> := Id,<<"ref">> := R,<<"key">> := K}) ->
    case client(Config,relay_ready,#{<<"node">> => Id,<<"ref">> => R},Peer) of
        {ok,S,Pin} ->
            try edl_fleet_data:relayed(S,Config,Peer,Pin,K)
            catch _:_ -> ok
            after ssl:close(S) end;
        _ -> ok
    end.

client(#{dir := Dir,control := {Host,Port}},Type,#{<<"ref">> := R} = M,Peer) ->
    Opts = [binary,{active,false},{verify,verify_peer},{send_timeout,5000}|edl_fleet:tls(Dir)],
    case ssl:connect(Host,Port,Opts,5000) of
        {ok,S} ->
            try
                ok = edl_fleet_session:send(S,Type,M),
                {ok,relay_ready,#{<<"ref">> := R,<<"peer">> := Peer,<<"pin">> := Pin}} =
                    edl_fleet_session:receive_frame(S,10000),
                {ok,S,Pin}
            catch _:_ -> ssl:close(S),{error,fleet_denied} end;
        Error -> Error
    end.
