%% BEP 29 demultiplexer. The peer TCP and uTP listen ports agree. DHT
%% has its own UDP socket and advertises its own port via BEP 5.
-module(edl_bt_utp_owner).
-behaviour(gen_server).
-export([start_link/0,start_link/1,connect/3,port/1,bind/1,reserve/2,bound_port/1]).
-export([init/1,handle_call/3,handle_cast/2,handle_info/2,terminate/2]).

start_link() ->
    case application:get_env(edl_bt,utp,false) of
        true -> gen_server:start_link({local,?MODULE},?MODULE,listener,[]);
        false -> ignore
    end.

start_link(Port) -> gen_server:start_link(?MODULE,Port,[]).
port(Owner) -> gen_server:call(Owner,port).

connect(Owner,Addr,Timeout) ->
    %% Queueing at the shared owner and waiting for ST_STATE share one budget.
    Deadline = case Timeout of
        infinity -> infinity;
        _ -> erlang:monotonic_time(millisecond)+Timeout
    end,
    try gen_server:call(Owner,{connect,Addr,Deadline},Timeout) of
        {ok,{utp,Pid,_} = Sock} ->
            case edl_bt_socket:call(Pid,connected,remaining(Deadline)) of
                ok -> {ok,Sock};
                Error -> edl_bt_socket:close(Sock), Error
            end;
        Error -> Error
    catch exit:_ -> {error,unavailable} end.

remaining(infinity) -> infinity;
remaining(Deadline) -> max(0,Deadline-erlang:monotonic_time(millisecond)).

%% Only the supervised owner publishes. A dead or replaced publisher must
%% never enable uTP in a torrent, even if terminate/2 didn't run.
bound_port(Family) ->
    case persistent_term:get({edl,utp},undefined) of
        {Pid,Port,Families} ->
            case whereis(?MODULE) =:= Pid andalso lists:member(Family,Families) of
                true -> Port;
                false -> 0
            end;
        undefined -> 0
    end.

init(listener) ->
    {ok,#{port := Port,sockets := Sockets} = S} = init(edl_bt_listener:take_utp()),
    persistent_term:put({edl,utp},{self(),Port,maps:keys(Sockets)}),
    {ok,S};
init(Port) when is_integer(Port) ->
    init({Port,bind(Port)});
init({Port,Sockets}) ->
    Actual = case Sockets of
        #{4 := V4} ->
            {ok,P} = inet:port(V4),
            [ok = inet:setopts(Sock,[{active,once}]) || Sock <- maps:values(Sockets)],
            P;
        #{} ->
            logger:warning("edl: cannot bind UDP port ~p, disabling uTP for this run",[Port]),
            0
    end,
    Max = max(1,min(1024,application:get_env(edl_engine,max_peers_per_torrent,30))),
    {ok,#{sockets => Sockets,port => Actual,max => Max,streams => #{},refs => #{}}}.

%% Reserve passively so no datagrams can reach the TCP listener during
%% handoff. A free IPv4 ephemeral port can already be in use on IPv6.
bind(Port) -> bind(Port,8).

bind(Port,Attempts) ->
    case bind_once(Port,Port,Attempts) of
        retry -> bind(0,Attempts-1);
        Sockets -> Sockets
    end.

%% TCP picked this candidate for an ephemeral request. Only the listener
%% can replace it, so return retry before committing an IPv4-only pair.
reserve(Candidate,Attempts) -> bind_once(Candidate,0,Attempts).

bind_once(Candidate,Requested,Attempts) ->
    Opts = [binary,{active,false},{recbuf,1048576}],
    case gen_udp:open(Candidate,[inet|Opts]) of
        {ok,V4} -> bind_ipv6(V4,Opts,Requested,Attempts);
        {error,Reason} ->
            %% The listener already retries empty reservations on IPv4.
            case bind_decision(inet,Reason,Candidate,Attempts) of
                retry -> retry;
                disable -> #{}
            end
    end.

bind_ipv6(V4,Opts,Port,Attempts) ->
    {ok,Actual} = inet:port(V4),
    case application:get_env(edl_bt,listen_ipv6,true) andalso
         gen_udp:open(Actual,[inet6,{ipv6_v6only,true}|Opts]) of
        false -> #{4 => V4};
        {ok,V6} -> #{4 => V4,8 => V6};
        {error,Reason} ->
            case bind_decision(inet6,Reason,Port,Attempts) of
                retry ->
                    gen_udp:close(V4),
                    retry;
                warn_ipv4_only ->
                    logger:warning("edl: IPv6 UDP port ~p busy, using IPv4-only uTP",[Actual]),
                    #{4 => V4};
                ipv4_only -> #{4 => V4}
            end
    end.

%% Retry the pair only when the IPv6 failure is specific to this port.
bind_decision(inet,_,0,Attempts) when Attempts > 1 -> retry;
bind_decision(inet,_,_,_) -> disable;
bind_decision(inet6,eaddrinuse,0,Attempts) when Attempts > 1 -> retry;
bind_decision(inet6,eaddrinuse,_,_) -> warn_ipv4_only;
bind_decision(inet6,_,_,_) -> ipv4_only.

handle_call(port,_,#{port := P} = S) -> {reply,P,S};
handle_call({connect,_,_},_,#{port := 0} = S) -> {reply,{error,unavailable},S};
handle_call({connect,{IP,_} = Addr,Deadline},{Peer,_},#{streams := M,max := Max,sockets := Socks} = S) ->
    <<Id:16>> = crypto:strong_rand_bytes(2),
    Key = {Addr,Id},
    case remaining(Deadline) =/= 0 andalso map_size(M)<Max andalso
         not maps:is_key(Key,M) andalso maps:is_key(tuple_size(IP),Socks) of
        true ->
            {Pid,New} = open(Key,Peer,S),
            {reply,{ok,{utp,Pid,Addr}},New};
        false -> {reply,{error,unavailable},S}
    end;
handle_call(_,_,S) -> {reply,{error,bad_request},S}.

handle_cast(_,S) -> {noreply,S}.

handle_info({udp,Sock,IP,Port,Bin},S) ->
    New = case byte_size(Bin) =< 2048 andalso edl_bt_utp:decode(Bin) of
        {ok,Packet} -> route({IP,Port},Packet,S);
        _ -> S
    end,
    inet:setopts(Sock,[{active,once}]),
    {noreply,New};
handle_info({'DOWN',R,process,_,_},#{streams := M,refs := Refs} = S) ->
    case maps:take(R,Refs) of
        error -> {noreply,S};
        {Key,Other} -> {noreply,S#{streams := maps:remove(Key,M),refs := Other}}
    end;
handle_info(_,S) -> {noreply,S}.

route({IP,_} = Addr,#{type := syn,id := Id} = P,#{streams := M,max := Max} = S) ->
    Key = {Addr,(Id+1) band 65535},
    case maps:find(Key,M) of
        {ok,Stream} -> deliver(Stream,P), S;
        error when map_size(M)<Max ->
            case length([ok || {{A,_},_} <- maps:keys(M),A =:= IP]) < 4 of
                true -> {_,New} = open(Key,{syn,P},S), New;
                false -> S
            end;
        error -> S
    end;
route(Addr,#{id := Id} = P,#{streams := M} = S) ->
    case maps:find({Addr,Id},M) of
        {ok,Stream} -> deliver(Stream,P);
        _ -> ok
    end,
    S.

%% Only the owner enqueues packets. Count them without waiting for a busy
%% stream to service a process_info request. Overflow relies on retransmission.
deliver({Pid,Queued},P) ->
    case atomics:get(Queued,1) < 256 of
        true -> atomics:add(Queued,1,1), Pid ! {packet,Queued,P};
        false -> ok
    end.

open({{IP,_} = Addr,Id} = Key,Mode,#{streams := M,refs := Refs,sockets := Socks} = S) ->
    {ok,Pid} = edl_bt_utp_stream:start(self(),maps:get(tuple_size(IP),Socks),Addr,Id,Mode),
    Ref = monitor(process,Pid),
    {Pid,S#{streams := M#{Key => {Pid,atomics:new(1,[])}},refs := Refs#{Ref => Key}}}.

terminate(_,#{sockets := S}) -> [gen_udp:close(V) || V <- maps:values(S)],ok.

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

bind_decision_test() ->
    ?assertEqual(retry,bind_decision(inet,eaddrinuse,0,2)),
    ?assertEqual(retry,bind_decision(inet,eaddrnotavail,0,2)),
    ?assertEqual(disable,bind_decision(inet,eaddrinuse,0,1)),
    ?assertEqual(disable,bind_decision(inet,eaddrinuse,6881,8)),
    ?assertEqual(retry,bind_decision(inet6,eaddrinuse,0,2)),
    ?assertEqual(warn_ipv4_only,bind_decision(inet6,eaddrinuse,0,1)),
    ?assertEqual(warn_ipv4_only,bind_decision(inet6,eaddrinuse,6881,8)),
    [begin
        ?assertEqual(ipv4_only,bind_decision(inet6,Reason,0,8)),
        ?assertEqual(ipv4_only,bind_decision(inet6,Reason,0,1)),
        ?assertEqual(ipv4_only,bind_decision(inet6,Reason,6881,8))
     end || Reason <- [eafnosupport,eaddrnotavail,eprotonosupport]].
-endif.
