%% M11.3b keeps a separate decoder so the larger binary payload limit
%% can never apply to JSON frames on the fleet control socket.
-module(edl_fleet_data_wire).
-export([encode/2,header/1,decode/2]).

-define(FRAMES,[{data_hello,18,1024},{tunnel_open,19,1024},{tunnel_ready,20,64},{chunk,21,1048640},{manifest,22,65536},
                {data_error,23,1024},{chunk_request,26,64},{manifest_request,27,1024}]).

encode(Type,Msg) ->
    try
        {Type,Code,Max} = lists:keyfind(Type,1,?FRAMES),
        true = valid(Type,Msg),
        B = payload(Type,Msg),
        Len = byte_size(B),
        true = Len =< Max,
        {ok,<<Code:16,0:16,Len:32,B/binary>>}
    catch _:_ -> {error,invalid_frame} end.

payload(chunk,#{index := I,sha256 := Hash,data := Data}) -> <<I:32,Hash/binary,Data/binary>>;
payload(_,M) -> iolist_to_binary(json:encode(M)).

header(<<Code:16,0:16,Len:32>>) when Len>0 ->
    case lists:keyfind(Code,2,?FRAMES) of
        {Type,_,Max} when Len =< Max -> {ok,Type,Len};
        _ -> {error,bad_header}
    end;
header(_) -> {error,bad_header}.

decode(Type,Bin) ->
    try
        {Type,_,Max} = lists:keyfind(Type,1,?FRAMES),
        true = byte_size(Bin) =< Max,
        Msg = case Type of
            chunk ->
                <<I:32,H:32/binary,D/binary>> = Bin,
                #{index => I,sha256 => H,data => D};
            _ -> json:decode(Bin)
        end,
        true = valid(Type,Msg),
        {ok,Msg}
    catch _:_ -> {error,invalid_frame} end.

valid(tunnel_open,#{<<"id">> := Id,<<"host">> := H,<<"port">> := Port} = M) ->
    map_size(M) =:= 3 andalso edl_fleet_wire:hex(Id,40) andalso is_binary(H)
    andalso byte_size(H)>0 andalso byte_size(H)=<253 andalso
    lists:all(fun(C) -> C>32 andalso C<127 end,binary_to_list(H)) andalso
    is_integer(Port) andalso Port>0 andalso Port=<65535;
valid(tunnel_ready,M) -> M =:= #{<<"ok">> => true};
valid(data_hello,#{<<"proto">> := 1,<<"node_id">> := Id,<<"key">> := K} = M) ->
    map_size(M) =:= 3 andalso edl_fleet_wire:hex(Id,32) andalso edl_fleet_wire:artifact(K);
valid(manifest_request,#{<<"alias">> := #{<<"fetch">> := Id} = A} = M) ->
    map_size(M) =:= 1 andalso map_size(A) =:= 1 andalso (edl_fleet_wire:hex(Id,40) orelse edl_fleet_wire:hex(Id,32));
valid(manifest_request,#{<<"alias">> := A} = M) ->
    map_size(M) =:= 1 andalso edl_fleet_manifest:valid_alias(A);
valid(manifest,#{<<"key">> := Key,<<"size">> := Size,<<"have">> := Runs,
                 <<"chunk_size">> := 1048576} = M) ->
    map_size(M) =:= 4 andalso edl_fleet_manifest:valid_key(Key) andalso
        edl_fleet_manifest:valid_runs(Runs,Size);
valid(chunk_request,#{<<"index">> := I} = M) -> map_size(M) =:= 1 andalso index(I);
valid(chunk,#{index := I,sha256 := H,data := D} = M) ->
    map_size(M) =:= 3 andalso index(I) andalso byte_size(H) =:= 32 andalso
        byte_size(D)>0 andalso byte_size(D) =< 1048576;
valid(data_error,#{<<"code">> := C} = M) ->
    map_size(M) =:= 1 andalso lists:member(C,[<<"unknown_key">>,<<"corrupt_chunk">>,
        <<"unavailable">>,<<"invalid_request">>,<<"unknown_peer">>]);
valid(_,_) -> false.

index(I) -> is_integer(I) andalso I>=0 andalso I<2097152.
