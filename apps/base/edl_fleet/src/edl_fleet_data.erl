%% Static peers pin a self-signed leaf. Managed peers also require an
%% online control session and a matching CA-issued certificate and ID.
-module(edl_fleet_data).
-behaviour(ranch_protocol).
-export([announce_ed2k/1,lookup_ed2k/1,dial_ed2k/2]).
-export([offer/4,retrieve/2,open_tunnel/2,relayed/5,announce_bt/2,lookup_bt/1,dial_bt/2]).
-export([prepare/5,verify/5,available/2,withdraw/1,chunk_done/6,children/0,children/1,start_link/4,resolve/2,fetch/3]).

children() -> children(undefined).

configured(Control) ->
    Get = fun(K,Default) -> application:get_env(edl_fleet,K,Default) end,
    Dir = Get(tls_dir,<<"./fleet">>),
    State = application:get_env(edl_engine,state_dir,<<"./state">>),
    Root = application:get_env(edl_engine,download_dir,<<"./downloads">>),
    Managed = edl_fleet:role() =:= node,
    Id = case Managed of
        true -> edl_fleet_node:identity(unicode:characters_to_binary(State),<<"node">>);
        false -> element(1,edl_fleet_tls:identity(Dir,State))
    end,
    Peers = Get(peers,[]),
    true = is_list(Peers) andalso length(Peers) =< 64,
    children(#{dir => Dir,id => Id,control => Control,managed => Managed,state => State,root => Root,
               peers => lists:usort([peer(P) || P <- Peers]),
               bind => Get(data_bind,{127,0,0,1}),port => Get(data_port,37880),
               seed => Get(seed_to_fleet,true),limit => Get(max_fleet_peers,4),
               max => Get(max_transfers_per_node,4),
               upload => application:get_env(edl_engine,max_upload_rate,0)}).

peer(P) ->
    [Address,Pin] = binary:split(iolist_to_binary(P),<<"@">>),
    true = edl_fleet_manifest:valid_key(Pin),
    {Host,Port} = edl_fleet:address(Address),
    true = Port > 0,
    {Host,Port,Pin}.

children(Control) when is_tuple(Control); Control =:= undefined -> configured(Control);
children(#{dir := Dir,bind := IP,port := Port,peers := Peers,max := Max,limit := Limit} = Config)
  when is_integer(Limit),Limit>=1,Limit=<64,is_integer(Max),Max>=1,Max=<64,
       is_integer(Port),Port>=0,Port=<65535 ->
    true = inet:is_ip_address(IP),
    Pins = [P || {_,_,P} <- Peers],
    Family = case tuple_size(IP) of 4 -> inet; 8 -> inet6 end,
    TLS = case maps:get(managed,Config,false) of
        true -> managed_tls(server,Dir);
        false -> edl_fleet_tls:opts(server,Dir,Pins)
    end,
    Transport = #{max_connections => Max+16,num_acceptors => 4,handshake_timeout => 10000,
                  socket_opts => [Family,{ip,IP},{port,Port}|TLS]},
    [#{id => edl_fleet_share,start => {edl_fleet_share,start_link,[Config]}},
     ranch:child_spec(edl_fleet_data,ranch_ssl,Transport,?MODULE,Config#{pins => Pins})].

managed_tls(Role,Dir) ->
    Extra = case Role of
        server -> [{fail_if_no_peer_cert,true}];
        client -> [{server_name_indication,"fleet-data.invalid"}]
    end,
    [binary,{active,false},{send_timeout,5000},{verify,verify_peer},
     {versions,['tlsv1.3']},{log_level,none}|Extra ++ edl_fleet:tls(Dir)].

pin(S) ->
    {ok,Der} = ssl:peercert(S),
    binary:encode_hex(crypto:hash(sha256,Der),lowercase).

start_link(Ref,_,_,Opts) ->
    {ok,spawn_link(fun() ->
        case ranch:handshake(Ref) of
            {ok,S} ->
                try accept(S,Opts) catch _:_ -> ok after ssl:close(S) end;
            _ -> ok
        end
    end)}.

accept(S,#{id := Id,pins := Pins} = Opts) ->
    {ok,{IP,_}} = ssl:peername(S),
    ok = edl_fleet_share:admit(IP),
    {data_hello,#{<<"node_id">> := Peer,<<"key">> := K}} = recv(S,10000),
    Managed = maps:get(managed,Opts,false),
    case Managed of
        true -> ok = edl_fleet_share:watch(Peer,S);
        false -> Peer = edl_fleet_tls:peer(S,Pins)
    end,
    route(S,Id,Peer,pin(S),K,Managed).

relayed(S,#{id := Id},Peer,Pin,K) ->
    {data_hello,#{<<"node_id">> := Peer,<<"key">> := K}} = recv(S,10000),
    ok = edl_fleet_share:watch(Peer,S),
    route(S,Id,Peer,Pin,K,true).

route(S,Id,Peer,Pin,K,Managed) ->
    case K of
        <<"tunnel:",_/binary>> when Managed ->
            ok = edl_fleet_directory:authorize(Peer,Pin,K,K),
            ok = hello(S,Id,K),
            {tunnel_open,#{<<"host">> := Host,<<"port">> := Port} = Target} = recv(S,5000),
            K = edl_fleet_egress:tunnel(Peer,Id,Target),
            true = lists:member(Port,application:get_env(edl_fleet,proxy_ports,[80,443])),
            {ok,Remote} = gen_tcp:connect(binary_to_list(Host),Port,
                [binary,{active,false},{send_timeout,5000},{send_timeout_close,true}],5000),
            try
                ok = send(S,tunnel_ready,#{<<"ok">> => true}),
                edl_fleet_tunnel:pipe(Remote,S)
            after gen_tcp:close(Remote) end;
        <<"tunnel:",_/binary>> -> failure(S,<<"unknown_key">>);
        <<"ed2k:",Hex/binary>> when Managed ->
            [{_,Download,true}] = ets:lookup(edl_fleet_share,{torrent,K}),
            ok = edl_fleet_directory:authorize(Peer,Pin,K,K),
            Hash = binary:decode_hex(Hex),
            {ok,#{owner := Download}} = edl_ed2k_share:lookup(edl_ed2k_share,Hash),
            ok = hello(S,Id,K),
            {ok,P} = edl_ed2k_peer:start_inbound(#{fleet => Hash,server => undefined,
                    my_hash => crypto:strong_rand_bytes(16),share => whereis(edl_ed2k_share)}),
            Ref = monitor(process,P),
            ok = ssl:controlling_process(S,P),
            P ! {edl_ed2k_peer_socket,S},
            receive
                {'DOWN',Ref,process,P,_} -> ok;
                {fleet_closed,S} -> gen_server:cast(P,stop)
            end;
        <<"ed2k:",_/binary>> -> failure(S,<<"unknown_key">>);
        <<"bt:",Hex/binary>> when Managed ->
            case ets:lookup(edl_fleet_share,{torrent,K}) of
                [{_,Torrent,_}] ->
                    ok = edl_fleet_directory:authorize(Peer,Pin,K,K),
                    Hash = binary:decode_hex(Hex),
                    #{fleet_allowed := true,info_hash := Hash,fleet_role := Role} =
                        edl_bt_torrent:peer_spec(Torrent),
                    true = Role =:= undefined orelse Role =:= {executor,Peer} orelse Role =:= {owner,Peer},
                    ok = hello(S,Id,K),
                    {ok,P} = edl_bt_listener:accept_fleet({fleet,S,Peer},Torrent,Hash),
                    %% Ranch retains its connection budget until the peer exits.
                    Ref = monitor(process,P),
                    receive
                        {'DOWN',Ref,process,P,_} -> ok;
                        {fleet_closed,S} -> edl_bt_peer:stop(P)
                    end;
                _ -> failure(S,<<"unknown_key">>)
            end;
        <<"bt:",_/binary>> -> failure(S,<<"unknown_key">>);
        _ ->
            ok = hello(S,Id,K),
            accept_http(S,Peer,Pin,K,Managed)
    end.

accept_http(S,Peer,Pin,K,Managed) ->
    {manifest_request,#{<<"alias">> := Alias}} = recv(S,10000),
    K = edl_fleet_manifest:alias_key(Alias),
    case edl_fleet_share:lookup(Alias) of
        #{key := Key} = Entry ->
            case Managed of
                true -> ok = edl_fleet_directory:authorize(Peer,Pin,K,Key);
                false -> ok
            end,
            Size = case Entry of
                #{owner := Peer,size := N} when Managed -> N;
                #{owner := _} -> error(fleet_denied);
                _ -> maps:get(<<"size">>,Alias)
            end,
            Runs = case Entry of
                #{partial := Have} -> edl_fleet_manifest:runs(Have);
                _ -> [[0,edl_fleet_manifest:count(Size)]]
            end,
            M = #{<<"size">> => Size,<<"key">> => Key,<<"chunk_size">> => 1048576,
                  <<"have">> => Runs},
            ok = send(S,manifest,M),
            serve(S,Entry#{peer => Peer,pin => Pin},Size);
        _ -> failure(S,<<"unknown_key">>)
    end.

serve(S,#{file := File} = E,Size) ->
    %% Keep the descriptor with this session for up to 30s idle. No
    %% descriptor is shared between socket processes or between files.
    {error,einval} = file:read_link(File),
    {ok,Fd} = file:open(File,[read,binary,raw]),
    try requests(S,E,Size,Fd)
    after file:close(Fd) end.

requests(S,E,Size,Fd) ->
    case ssl:recv(S,8,30000) of
        {ok,Header} -> request(S,E,Size,Fd,Header);
        _ -> ok
    end.

request(S,#{alias := Alias,id := Id,key := Key} = E,Size,Fd,Header) ->
    {ok,chunk_request,N} = edl_fleet_data_wire:header(Header),
    {ok,B} = ssl:recv(S,N,10000),
    {ok,#{<<"index">> := I}} = edl_fleet_data_wire:decode(chunk_request,B),
    #{key := Key,id := Id} = Current = edl_fleet_share:lookup(Alias),
    case edl_fleet_share:config() of
        #{managed := true} ->
            ok = edl_fleet_directory:authorize(maps:get(peer,E),maps:get(pin,E),edl_fleet_manifest:alias_key(Alias),Key);
        _ -> ok
    end,
    case expected(Current,I) of
        undefined -> failure(S,<<"unavailable">>);
        Expected ->
            {Offset,Len} = edl_fleet_manifest:range(Size,I),
            case file:pread(Fd,Offset,Len) of
                {ok,Data} when byte_size(Data) =:= Len ->
                    case crypto:hash(sha256,Data) of
                        Expected ->
                            pace(Len),
                            #{key := Key,id := Id} = edl_fleet_share:lookup(Alias),
                            ok = send(S,chunk,#{index => I,sha256 => Expected,data => Data}),
                            requests(S,E,Size,Fd);
                        _ -> corrupt(S,Id,Alias)
                    end;
                _ -> corrupt(S,Id,Alias)
            end
    end.

expected(#{partial := M},I) -> maps:get(I,M,undefined);
expected(#{hashes := H},I) when I*32<byte_size(H) -> binary:part(H,I*32,32);
expected(_,_) -> undefined.

corrupt(S,Id,Alias) ->
    edl_fleet_share:corrupt(Id,Alias),
    failure(S,<<"corrupt_chunk">>).

pace(0) -> ok;
pace(Left) ->
    N = min(16384,Left),
    case edl_fleet_share:grant(N) of
        ok -> pace(Left-N);
        {wait,T} -> timer:sleep(T),pace(Left)
    end.

failure(S,Code) -> send(S,data_error,#{<<"code">> => Code}).
hello(S,Id,K) -> send(S,data_hello,#{<<"proto">> => 1,<<"node_id">> => Id,<<"key">> => K}).
send(S,T,M) ->
    {ok,B} = edl_fleet_data_wire:encode(T,M),
    ssl:send(S,B).
recv(S,T) ->
    End = erlang:monotonic_time(millisecond)+T,
    {ok,H} = ssl:recv(S,8,T),
    {ok,Type,N} = edl_fleet_data_wire:header(H),
    {ok,Payload} = ssl:recv(S,N,max(0,End-erlang:monotonic_time(millisecond))),
    {ok,M} = edl_fleet_data_wire:decode(Type,Payload),
    {Type,M}.

%% A connection belongs to the calling worker. Crashing or cancelling a
%% worker closes it without depending on the download coordinator.
session(#{dir := Dir,id := Id} = Config,{Host,Port,Pin},Alias,Fun) ->
    Family = case Host of V when is_tuple(V),tuple_size(V)=:=8 -> inet6; _ -> inet end,
    try
        Managed = maps:get(managed,Config,false),
        K = edl_fleet_manifest:alias_key(Alias),
        {ok,S} = case Managed of
            true -> dial(Config,Host,Port,Pin,K,2);
            false -> ssl:connect(Host,Port,[Family|edl_fleet_tls:opts(client,Dir,[Pin])],3000)
        end,
        try
            Peer = case Managed of
                true ->
                    {Node,_} = Pin,
                    ok = edl_fleet_share:watch(Node,S),
                    Node;
                false -> edl_fleet_tls:peer(S,[Pin])
            end,
            ok = hello(S,Id,K),
            {data_hello,#{<<"node_id">> := Peer,<<"key">> := K}} = recv(S,5000),
            Request = case Alias of
                #{<<"fetch">> := Id0} -> #{<<"fetch">> => Id0};
                _ -> Alias
            end,
            ok = send(S,manifest_request,#{<<"alias">> => Request}),
            {manifest,#{<<"size">> := Size,<<"key">> := Key,<<"have">> := Runs}} = recv(S,5000),
            Size = maps:get(<<"size">>,Alias,Size),
            Fun(S,Key,Runs,Size)
        after
            case Managed of true -> edl_fleet_share:unwatch(S); false -> ok end,
            ssl:close(S)
        end
    catch _:_ -> {error,fleet_transfer_failed} end.

resolve(#{limit := Limit} = Config,Alias) ->
    {Anchor,Peers} = case maps:get(managed,Config,false) of
        true -> edl_fleet_directory:lookup(edl_fleet_manifest:alias_key(Alias));
        false -> {undefined,maps:get(peers,Config)}
    end,
    lists:foldl(fun(P,{Agreed,Acc} = Old) ->
        case session(Config,P,Alias,fun(_,K,R,_) -> {ok,K,R} end) of
            {ok,K,R} when Agreed =:= undefined; Agreed =:= K ->
                {K,[{fleet,P,K,Alias,R}|Acc]};
            {ok,_,_} ->
                edl_events:notify(#{<<"type">> => <<"fleet_peer_dropped">>}),Old;
            _ -> Old
        end
    end,{Anchor,[]},lists:sublist(Peers,Limit)).

fetch(active,Source,Index) -> fetch(edl_fleet_share:config(),Source,Index);
fetch(Config,{fleet,P,Key,Alias,_},Index) ->
    session(Config,P,Alias,fun(S,K,Runs,_) ->
        Key = K,
        true = edl_fleet_manifest:contains(Runs,Index),
        ok = send(S,chunk_request,#{<<"index">> => Index}),
        {chunk,#{index := Index,data := Data,sha256 := Hash}} = recv(S,60000),
        {_,Len} = edl_fleet_manifest:range(maps:get(<<"size">>,Alias),Index),
        Len = byte_size(Data),
        Hash = crypto:hash(sha256,Data),
        {ok,Data}
    end).

%% HTTP invokes this adapter only when a static registry is running.
%% All of these calls run in monitored probe, stream or integrity workers.
prepare(Id,URL,Size,Validator,Seed) ->
    C = edl_fleet_share:config(),
    true = edl_fleet_wire:hex(Id,40),
    Alias = edl_fleet_manifest:alias(URL,Size,Validator),
    case edl_fleet_manifest:valid_alias(Alias) of
        false -> {undefined,[],undefined};
        true ->
            {Key,Sources} = resolve(C,Alias),
            Share = case Seed andalso maps:get(seed,C) of
                true -> Alias;
                false -> undefined
            end,
            {Key,Sources,Share}
    end.

withdraw(Id) ->
    edl_fleet_share:forget(Id).

chunk_done(Id,File,Alias,Key,I,Size) ->
    {Start,Len} = edl_fleet_manifest:range(Size,I),
    {ok,Fd} = file:open(File,[read,binary,raw]),
    {ok,Bin} = try file:pread(Fd,Start,Len) after file:close(Fd) end,
    Len = byte_size(Bin),
    edl_fleet_share:partial(Id,File,Alias,Key,I,crypto:hash(sha256,Bin)).

available({fleet,_,_,_,Runs},I) -> edl_fleet_manifest:contains(Runs,I).

verify(Id,File,Share,Expected,Hashes) ->
    case Expected =:= undefined orelse Expected =:= edl_fleet_manifest:key(Hashes) of
        false ->
            edl_events:notify(#{<<"type">> => <<"fleet_transfer_failed">>,<<"id">> => Id}),
            error;
        true when Share =:= undefined -> ok;
        true ->
            %% Sharing is optional. A full registry must not make a
            %% verified origin download fail.
            case catch edl_fleet_share:save(edl_fleet_share:config(),Id,File,Share,Hashes) of
                ok -> ok;
                _ -> logger:warning("Fleet manifest registration failed")
            end
    end.

bt_key(Hash) -> <<"bt:",(binary:encode_hex(Hash,lowercase))/binary>>.

announce_bt(Hash,Complete) ->
    Key = case Hash of undefined -> undefined; _ -> bt_key(Hash) end,
    gen_server:cast(edl_fleet_share,{torrent,self(),Key,Complete}).

ed2k_key(Hash) -> <<"ed2k:",(binary:encode_hex(Hash,lowercase))/binary>>.

announce_ed2k(Hash) ->
    Key = case Hash of undefined -> undefined; _ -> ed2k_key(Hash) end,
    gen_server:cast(edl_fleet_share,{torrent,self(),Key,true}).

lookup_ed2k(Hash) -> lookup_swarm(ed2k_key(Hash)).
lookup_bt(Hash) -> lookup_swarm(bt_key(Hash)).

lookup_swarm(K) ->
    case edl_fleet_directory:lookup(K) of
        {K,Nodes} ->
            [{fleet,Node,IP,Port,Pin} || {IP,Port,{Node,Pin}} <- lists:sublist(Nodes,4)];
        _ -> []
    end.

dial_ed2k(Addr,Hash) -> dial_swarm(Addr,ed2k_key(Hash)).
dial_bt(Addr,Hash) -> dial_swarm(Addr,bt_key(Hash)).

dial_swarm({fleet,Node,IP,Port,Pin},K) ->
    try
        #{managed := true,id := Id} = Config = edl_fleet_share:config(),
        {ok,S} = dial(Config,IP,Port,{Node,Pin},K,2),
        try
            ok = edl_fleet_share:watch(Node,S),
            ok = hello(S,Id,K),
            {data_hello,#{<<"node_id">> := Node,<<"key">> := K}} = recv(S,5000),
            {ok,{fleet,S,Node}}
        catch _:_ -> ssl:close(S),{error,fleet_denied} end
    catch _:_ -> {error,fleet_denied} end.

dial(Config,_,_,{Peer,Pin},K,0) ->
    case application:get_env(edl_fleet,relay_enabled,true) of
        true -> edl_fleet_relay:connect(Config,Peer,Pin,K);
        false -> {error,unreachable}
    end;
dial(#{dir := Dir} = Config,IP,Port,{_,Pin} = Identity,K,N) ->
    Family = case tuple_size(IP) of 4 -> inet; 8 -> inet6 end,
    case ssl:connect(IP,Port,[Family|managed_tls(client,Dir)],3000) of
        {ok,S} ->
            case pin(S) of
                Pin -> {ok,S};
                _ -> ssl:close(S),{error,fleet_denied}
            end;
        {error,Reason} when Reason =:= econnrefused; Reason =:= timeout;
                            Reason =:= enetunreach; Reason =:= ehostunreach ->
            dial(Config,IP,Port,Identity,K,N-1);
        _ -> {error,fleet_denied}
    end.

open_tunnel(Exec,Target) ->
    #{id := Id,managed := true} = Config = edl_fleet_share:config(),
    Key = edl_fleet_egress:tunnel(Id,Exec,Target),
    {Key,[{IP,Port,{Exec,_} = Identity}]} = edl_fleet_directory:lookup(Key),
    {ok,S} = dial(Config,IP,Port,Identity,Key,2),
    try
        ok = edl_fleet_share:watch(Exec,S),
        ok = hello(S,Id,Key),
        {data_hello,#{<<"node_id">> := Exec,<<"key">> := Key}} = recv(S,5000),
        ok = send(S,tunnel_open,Target),
        {tunnel_ready,_} = recv(S,6000),
        {ok,S}
    catch _:_ -> ssl:close(S),{error,fleet_denied} end.

%% Delegated files have no public alias, even when the executor normally
%% seeds HTTP content. Recheck ownership on every chunk request.
offer(Id,File,Owner,read_file) ->
    {ok,Fd} = file:open(File,[read,binary,raw]),
    Hashes = try file_hashes(Fd,[],0) after file:close(Fd) end,
    offer(Id,File,Owner,Hashes);
offer(Id,File,Owner,Hashes) ->
    Size = filelib:file_size(File),
    true = Size > 0 andalso Size =< 2199023255552,
    true = byte_size(Hashes) =:= edl_fleet_manifest:count(Size)*32,
    Alias = #{<<"fetch">> => Id},
    E = #{id => Id,alias => Alias,key => edl_fleet_manifest:key(Hashes),
          owner => Owner,size => Size,file => File,hashes => Hashes},
    gen_server:call(edl_fleet_share,{add,live,E}).

retrieve(Id,Exec) ->
    Alias = #{<<"fetch">> => Id},
    case edl_fleet_directory:lookup(edl_fleet_manifest:alias_key(Alias)) of
        {Key,[{_,_,{Exec,_}} = Peer]} ->
            session(edl_fleet_share:config(),Peer,Alias,fun(_,K,Runs,N) ->
                Key = K,
                Source = {fleet,Peer,K,Alias#{<<"size">> => N},Runs},
                {ok,N,K,Source}
            end);
        _ -> waiting
    end.

file_hashes(Fd,Acc,N) ->
    case file:read(Fd,1048576) of
        eof -> iolist_to_binary(lists:reverse(Acc));
        {ok,B} when N < 2097152 -> file_hashes(Fd,[crypto:hash(sha256,B)|Acc],N+1)
    end.
