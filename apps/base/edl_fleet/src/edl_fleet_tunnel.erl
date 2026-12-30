%% A worker-private httpc profile keeps TLS at the download owner. The
%% loopback bridge can connect only to the destination of this one grant.
%% Use a fixed pool of profile names, never create atoms from input.
-module(edl_fleet_tunnel).
-export([with_proxy/3,pipe/2]).

with_proxy(Exec,URL,Fun) ->
    {ok,Target} = edl_fleet_egress:target(URL),
    case slot([edl_proxy_1,edl_proxy_2,edl_proxy_3,edl_proxy_4]) of
        busy -> {error,tunnel_busy};
        Name ->
            try
                {ok,Profile} = inets:start(httpc,[{profile,Name}],stand_alone),
                try proxy(Exec,Target,Profile,Fun)
                after gen_server:stop(Profile) end
            after unregister(Name) end
    end.

slot([]) -> busy;
slot([Name|Rest]) ->
    try register(Name,self()),Name catch error:badarg -> slot(Rest) end.

proxy(Exec,Target,Profile,Fun) ->
    {ok,L} = gen_tcp:listen(0,[binary,{ip,{127,0,0,1}},{active,false},{backlog,1},
                               {send_timeout,5000},{send_timeout_close,true}]),
    {ok,Port} = inet:port(L),
    Proxy = {{"127.0.0.1",Port},[]},
    ok = httpc:set_options([{proxy,Proxy},{https_proxy,Proxy},{max_sessions,1},
                            {max_keep_alive_length,0}],Profile),
    Secret = binary:encode_hex(crypto:strong_rand_bytes(24)),
    Expected = base64:encode(<<"edl:",Secret/binary>>),
    Bridge = spawn_link(fun() -> accept(L,Exec,Target,Expected) end),
    try Fun(Profile,[{proxy_auth,{"edl",binary_to_list(Secret)}},{autoredirect,false}])
    after
        unlink(Bridge),exit(Bridge,shutdown),gen_tcp:close(L)
    end.

accept(L,Exec,Target,Expected) ->
    case gen_tcp:accept(L,30000) of
        {ok,Client} ->
            try
                Headers = headers(Client,<<>>,erlang:monotonic_time(millisecond)+5000),
                [Line|Fields] = binary:split(Headers,<<"\r\n">>,[global]),
                {Auth,Rest} = lists:partition(fun(F) ->
                    case string:lowercase(F) of <<"proxy-authorization:",_/binary>> -> true; _ -> false end
                end,Fields),
                [Header] = Auth,
                [_,Value] = binary:split(Header,<<":">>),
                <<"Basic ",Expected/binary>> = string:trim(Value),
                {ok,Tunnel} = edl_fleet_data:open_tunnel(Exec,Target),
                try
                    case Line of
                        <<"CONNECT ",_/binary>> ->
                            ok = gen_tcp:send(Client,<<"HTTP/1.1 200 Connection Established\r\n\r\n">>);
                        _ ->
                            [Method,URI,Version] = binary:split(Line,<<" ">>,[global]),
                            true = Method =:= <<"HEAD">> orelse Method =:= <<"GET">>,
                            {ok,Target} = edl_fleet_egress:target(URI),
                            Parts = maps:with([path,query],uri_string:parse(URI)),
                            Path = case maps:get(path,Parts,<<>>) of <<>> -> <<"/">>; P -> P end,
                            Resource = uri_string:recompose(Parts#{path => Path}),
                            ok = ssl:send(Tunnel,[Method," ",Resource," ",Version,"\r\n",
                                                  lists:join("\r\n",Rest),"\r\n\r\n"])
                    end,
                    pipe(Client,Tunnel)
                after edl_fleet_share:unwatch(Tunnel),ssl:close(Tunnel) end
            catch _:_ -> ok
            after gen_tcp:close(Client) end,
            accept(L,Exec,Target,Expected);
        _ -> ok
    end.

headers(S,Buffer,End) when byte_size(Buffer) =< 16384 ->
    case binary:split(Buffer,<<"\r\n\r\n">>) of
        [Fields,<<>>] -> Fields;
        [_] ->
            {ok,B} = gen_tcp:recv(S,0,max(0,End-erlang:monotonic_time(millisecond))),
            headers(S,<<Buffer/binary,B/binary>>,End)
    end.

pipe(TCP,TLS) ->
    ok = inet:setopts(TCP,[{active,once}]),
    ok = ssl:setopts(TLS,[{active,once}]),
    pump(TCP,TLS).

pump(TCP,TLS) ->
    receive
        {tcp,TCP,B} ->
            ok = ssl:send(TLS,B),
            ok = inet:setopts(TCP,[{active,once}]),
            pump(TCP,TLS);
        {ssl,TLS,B} ->
            ok = gen_tcp:send(TCP,B),
            ok = ssl:setopts(TLS,[{active,once}]),
            pump(TCP,TLS);
        {tcp_closed,TCP} -> ok;
        {tcp_error,TCP,_} -> ok;
        {ssl_closed,TLS} -> ok;
        {ssl_error,TLS,_} -> ok;
        {fleet_closed,TLS} -> ok
    after 60000 -> ok end.
