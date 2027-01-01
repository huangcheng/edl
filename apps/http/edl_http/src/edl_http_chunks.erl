%% M11.3a. Chunk coordinates do not depend on worker or mirror count.
%% Legacy segment indices are meaningful only with their old layout.
-module(edl_http_chunks).
-export([count/1,range/2,restore/4,options/1,request_headers/2,strong/1,sample/4]).

-define(CHUNK,1048576).

count(Size) -> (Size + ?CHUNK - 1) div ?CHUNK.

range(Size,I) -> {I*?CHUNK,min(?CHUNK,Size-I*?CHUNK)}.

%% RFC 9110 section 13.1.5 forbids weak tags in If-Range.
strong(<<$",Tag/binary>>) when byte_size(Tag)>1,byte_size(Tag)=<4095 ->
    binary:last(Tag) =:= $" andalso
    lists:all(fun(C) -> C =:= 33 orelse (C >= 35 andalso C =/= 127) end,
              binary_to_list(binary:part(Tag,0,byte_size(Tag)-1)));
strong(_) -> false.

%% Custom headers are scoped to one HTTPS origin. Keep framing, routing
%% and range headers under the downloader's control.
request_headers(Url,Headers) when is_map(Headers),map_size(Headers)>0,map_size(Headers)=<7 ->
    try
        true = valid_url(Url),
        {ok,<<"https">>} = edl_url:scheme(Url),
        Pairs = [{string:lowercase(K),V} || {K,V} <- maps:to_list(Headers),
                  is_binary(K),byte_size(K)=<32,is_binary(V),byte_size(V)>0,byte_size(V)=<16384],
        Checked = maps:from_list(Pairs),
        true = map_size(Checked) =:= map_size(Headers),
        true = lists:sum([byte_size(V) || {_,V} <- Pairs]) =< 16384,
        true = lists:all(fun({K,V}) ->
            re:run(V,<<"^[ -~]+$">>,[{capture,none},dollar_endonly]) =:= match
                andalso valid_header(K,V)
        end,Pairs),
        {ok,Checked}
    catch _:_ -> {error,invalid_http_options} end;
request_headers(_,_) -> {error,invalid_http_options}.

valid_header(<<"authorization">>,V) ->
    re:run(V,<<"^Bearer [^ ]+$">>,[caseless,{capture,none}]) =:= match;
valid_header(<<"cookie">>,V) -> binary:match(V,<<"=">>) =/= nomatch;
valid_header(K,_) ->
    lists:member(K,[<<"accept">>,<<"accept-language">>,<<"user-agent">>,<<"referer">>,<<"origin">>]).

options(#{<<"remember_credentials">> := true} = Map) ->
    Url = maps:get(<<"url">>,Map,maps:get(<<"data">>,Map,undefined)),
    case options(maps:remove(<<"remember_credentials">>,Map)) of
        {ok,Base} when not is_map_key(<<"fleet_role">>,Map),not is_map_key(mirrors,Base),
                       not is_map_key(<<"seed_to_fleet">>,Map) orelse map_get(<<"seed_to_fleet">>,Map) =:= false ->
            Opts = Base#{remember_credentials => true,seed_to_fleet => false},
            case is_binary(Url) andalso edl_url:queue_options(Url,Opts) of
                #{remember_credentials := true} -> {ok,Opts};
                _ -> {error,invalid_http_options}
            end;
        _ -> {error,invalid_http_options}
    end;
options(#{<<"remember_credentials">> := false} = Map) ->
    options(maps:remove(<<"remember_credentials">>,Map));
options(#{<<"remember_credentials">> := _}) -> {error,invalid_http_options};
options(#{<<"http_headers">> := H} = Map) ->
    Url = maps:get(<<"url">>,Map,maps:get(<<"data">>,Map,undefined)),
    case request_headers(Url,H) of
        {ok,Headers} when not is_map_key(<<"mirrors">>,Map), not is_map_key(<<"fleet_role">>,Map) ->
            case options(maps:remove(<<"http_headers">>,Map)) of
                {ok,#{seed_to_fleet := true}} -> {error,invalid_http_options};
                {ok,Opts} -> {ok,Opts#{http_headers => Headers,seed_to_fleet => false}};
                Error -> Error
            end;
        _ -> {error,invalid_http_options}
    end;
options(#{<<"connections">> := N} = Map) when is_integer(N), N >= 1, N =< 16 ->
    add_option(connections,N,Map);
options(#{<<"connections">> := _}) -> {error,invalid_http_options};
options(#{<<"max_retries">> := N} = Map) when is_integer(N), N >= 0, N =< 10 ->
    add_option(max_retries,N,Map);
options(#{<<"max_retries">> := _}) -> {error,invalid_http_options};
options(#{<<"seed_to_fleet">> := Seed} = Map) when is_boolean(Seed) ->
    case options(maps:remove(<<"seed_to_fleet">>,Map)) of
        {ok,M} -> {ok,M#{seed_to_fleet => Seed}};
        Err -> Err
    end;
options(#{<<"seed_to_fleet">> := _}) -> {error,invalid_http_options};
options(Map) ->
    try
        Mirrors = case maps:find(<<"mirrors">>,Map) of
            error -> #{};
            {ok,L} when is_list(L),length(L)>0,length(L)=<8 ->
                true = lists:all(fun valid_url/1,L),
                #{mirrors => lists:uniq(L)};
            _ -> throw(bad_mirrors)
        end,
        case maps:find(<<"checksum">>,Map) of
            error -> {ok,Mirrors};
            {ok,<<"sha256:",Hex:64/binary>>} ->
                try {ok,Mirrors#{checksum => binary:decode_hex(Hex)}}
                catch error:_ -> {error,invalid_checksum} end;
            _ -> {error,invalid_checksum}
        end
    catch _:_ -> {error,bad_mirrors} end.

add_option(Key,Value,Map) ->
    case options(maps:remove(atom_to_binary(Key),Map)) of
        {ok,Options} -> {ok,Options#{Key => Value}};
        Error -> Error
    end.

valid_url(U) when is_binary(U),byte_size(U) =< 8192 ->
    case {edl_url:scheme(U),uri_string:parse(U)} of
        {{ok,Scheme},#{host := Host} = Parsed} ->
            byte_size(Host)>0 andalso lists:member(Scheme,[<<"http">>,<<"https">>])
                andalso not maps:is_key(userinfo,Parsed);
        _ -> false
    end;
valid_url(_) -> false.

restore(#{<<"done">> := List} = M,Size,Length,Default) when is_list(List) ->
    Total = count(Size),
    case maps:get(<<"v">>,M,1) of
        2 ->
            #{<<"chunks">> := Total,<<"chunk_size">> := ?CHUNK} = M,
            true = length(List) =< Total,
            Done = maps:from_list([{I,true} || I <- List]),
            true = length(List) =:= map_size(Done),
            Bytes = lists:foldl(fun(I,N) ->
                true = is_integer(I) andalso I >= 0 andalso I < Total,
                {Start,Len} = range(Size,I),
                true = Start+Len =< Length,
                N+Len
            end,0,List),
            {Done,Bytes};
        1 ->
            D = maps:get(<<"downloaded">>,M,0),
            true = is_integer(D) andalso D >= 0 andalso D =< Size andalso D =< Length,
            Connections = maps:get(<<"connections">>,M,Default),
            true = is_integer(Connections) andalso Connections>0 andalso Connections=<16,
            case List of
                [] -> {#{},D};
                _ ->
                    N = max(1,min(Connections,Size div ?CHUNK)),
                    true = Total =< 2097152,
                    true = length(List) =< N,
                    Intervals = [legacy(I,N,Size,Length) || I <- List],
                    Covered = [I || I <- lists:seq(0,Total-1),covered(I,Size,Intervals)],
                    {maps:from_list([{I,true} || I <- Covered]),
                     lists:sum([element(2,range(Size,I)) || I <- Covered])}
            end
    end.

legacy(I,N,Size,Length) when is_integer(I),I>=0,I<N ->
    Start = (Size div N)*I + min(I,Size rem N),
    End = (Size div N)*(I+1) + min(I+1,Size rem N),
    true = End =< Length,
    {Start,End}.

covered(I,Size,Intervals) ->
    {Start,Len} = range(Size,I),
    lists:any(fun({A,B}) -> A =< Start andalso B >= Start+Len end,Intervals).

%% FLEET.md 13.3. The sampling clock and byte counts belong to the
%% coordinator. A quiet source with no assigned work is not measured.
sample(Previous,Bytes,Elapsed,Now) when Elapsed>0 ->
    Weight = 1-math:exp(-Elapsed/30000),
    Rate = fun(Source) ->
        {Old,_,_} = maps:get(Source,Previous,{0,undefined,undefined}),
        case maps:find(Source,Bytes) of
            {ok,N} -> Old+Weight*(N*1000/Elapsed-Old);
            error -> Old
        end
    end,
    Origin = Rate(origin),
    maps:fold(fun(Source,_,Acc) ->
        {_,Since,Until} = maps:get(Source,Previous,{0,undefined,undefined}),
        Current = Rate(Source),
        case Source =/= origin andalso Current < Origin of
            true when is_integer(Since),Now-Since>=30000 ->
                Acc#{Source => {0,undefined,Now+60000}};
            true when Since =:= undefined ->
                Acc#{Source => {Current,Now,Until}};
            true -> Acc#{Source => {Current,Since,Until}};
            false -> Acc#{Source => {Current,undefined,Until}}
        end
    end,Previous,Bytes).
