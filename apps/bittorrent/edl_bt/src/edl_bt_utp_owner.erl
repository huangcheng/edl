%% BEP 29 demultiplexer. The peer TCP and uTP listen ports agree. DHT
%% has its own UDP socket and advertises its own port via BEP 5.
-module(edl_bt_utp_owner).
-behaviour(gen_server).
-export([start_link/0,start_link/1,connect/3,port/1]).
-export([init/1,handle_call/3,handle_cast/2,handle_info/2,terminate/2]).

start_link() ->
    case application:get_env(edl_bt,utp,false) of
        true -> gen_server:start_link({local,?MODULE},?MODULE,edl_bt_listener:port(),[]);
        false -> ignore
    end.

start_link(Port) -> gen_server:start_link(?MODULE,Port,[]).
port(Owner) -> gen_server:call(Owner,port).

connect(Owner,Addr,Timeout) ->
    try gen_server:call(Owner,{connect,Addr},1000) of
        {ok,{utp,Pid,_} = Sock} ->
            case edl_bt_socket:call(Pid,connected,Timeout) of
                ok -> {ok,Sock};
                Error -> edl_bt_socket:close(Sock), Error
            end;
        Error -> Error
    catch exit:_ -> {error,unavailable} end.

init(Port) ->
    Opts = [binary,{active,once},{recbuf,1048576}],
    case gen_udp:open(Port,[inet|Opts]) of
        {ok,V4} ->
            {ok,Actual} = inet:port(V4),
            Sockets = case application:get_env(edl_bt,listen_ipv6,true) andalso
                           gen_udp:open(Actual,[inet6,{ipv6_v6only,true}|Opts]) of
                {ok,V6} -> #{4 => V4,8 => V6};
                _ -> #{4 => V4}
            end,
            Max = max(1,min(1024,application:get_env(edl_engine,max_peers_per_torrent,30))),
            {ok,#{sockets => Sockets,port => Actual,max => Max,streams => #{},refs => #{}}};
        {error,Reason} -> {stop,Reason}
    end.

handle_call(port,_,#{port := P} = S) -> {reply,P,S};
handle_call({connect,{IP,_} = Addr},{Peer,_},#{streams := M,max := Max,sockets := Socks} = S) ->
    <<Id:16>> = crypto:strong_rand_bytes(2),
    Key = {Addr,Id},
    case map_size(M)<Max andalso not maps:is_key(Key,M) andalso maps:is_key(tuple_size(IP),Socks) of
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
        {ok,Pid} -> deliver(Pid,P), S;
        error when map_size(M)<Max ->
            case length([ok || {{A,_},_} <- maps:keys(M),A =:= IP]) < 4 of
                true -> {_,New} = open(Key,{syn,P},S), New;
                false -> S
            end;
        error -> S
    end;
route(Addr,#{id := Id} = P,#{streams := M} = S) ->
    case maps:find({Addr,Id},M) of
        {ok,Pid} -> deliver(Pid,P);
        _ -> ok
    end,
    S.

%% A saturated stream drops datagrams and relies on retransmission.
deliver(Pid,P) ->
    case process_info(Pid,message_queue_len) of
        {_,N} when N<256 -> Pid ! {packet,P};
        _ -> ok
    end.

open({{IP,_} = Addr,Id} = Key,Mode,#{streams := M,refs := Refs,sockets := Socks} = S) ->
    {ok,Pid} = edl_bt_utp_stream:start(self(),maps:get(tuple_size(IP),Socks),Addr,Id,Mode),
    Ref = monitor(process,Pid),
    {Pid,S#{streams := M#{Key => Pid},refs := Refs#{Ref => Key}}}.

terminate(_,#{sockets := S}) -> [gen_udp:close(V) || V <- maps:values(S)],ok.
