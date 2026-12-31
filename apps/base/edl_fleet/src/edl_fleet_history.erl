%% A receipt can identify an archived HTTP file, but does not prove
%% ownership of an arbitrary file. The registry separately checks the
%% current inventory, and the worker checks the file before confirmation.
-module(edl_fleet_history).
-include_lib("kernel/include/file.hrl").
-export([receipt/1, collect/1, save/2, restore/2]).
-define(LIMIT,256).
-define(MAX_BYTES,8388608).

receipt(#{<<"protocol">> := <<"http">>,<<"id">> := Id,<<"dir">> := Dir,
          <<"name">> := Name,<<"downloaded">> := N,<<"total_size">> := N,
          <<"progress">> := Progress,<<"state">> := State} = D)
  when is_integer(N),N > 0,Progress == 1,is_binary(Dir),byte_size(Dir) > 0,byte_size(Dir) =< 4096,
       not is_map_key(placement,D),not is_map_key(<<"http_issue">>,D),
       not is_map_key(<<"retry_attempt">>,D) ->
    Full = case maps:get(<<"chunks">>,D,0) of
        0 -> true;
        Count -> Count =:= maps:get(<<"done">>,D,undefined)
    end,
    Lost = State =:= <<"error">> andalso maps:get(<<"error">>,D,undefined) =:= <<"node_task_lost">>,
    case Full andalso (State =:= <<"completed">> orelse Lost)
         andalso edl_fleet_wire:hex(Id,40) andalso edl_path:valid_component(Name)
         andalso maps:get(digest,D,undefined) =:= edl_fleet_wire:spec_digest(D) of
        true -> #{<<"id">> => Id,<<"dir">> => Dir,<<"name">> => Name,<<"size">> => N};
        false -> none
    end;
receipt(_) -> none.

collect(Items) ->
    lists:sublist(lists:sort([R#{<<"node">> => Node} ||
        {{Node,_},D} <- Items, R <- [receipt(D)], R =/= none]),?LIMIT).

%% Keep paths out of the ordinary task ledger. The optional history file
%% contains only bounded, authenticated receipts, never URLs or headers.
save(Dir,[]) ->
    case file:delete(filename:join(Dir,<<"fleet-history.bin">>)) of
        {error,enoent} -> ok;
        Other -> Other
    end;
save(Dir,Rows) when is_list(Rows), length(Rows) =< ?LIMIT ->
    Key = key(Dir,true),
    IV = crypto:strong_rand_bytes(12),
    Plain = json:encode(Rows),
    true = iolist_size(Plain)+28 =< ?MAX_BYTES,
    {Data,Tag} = crypto:crypto_one_time_aead(aes_256_gcm,Key,IV,Plain,<<"edl-history-v1">>,16,true),
    File = filename:join(Dir,<<"fleet-history.bin">>),
    Tmp = <<File/binary,".",(edl_hex:encode(crypto:strong_rand_bytes(8)))/binary>>,
    try
        ok = write_private(Tmp,<<IV/binary,Tag/binary,Data/binary>>),
        file:rename(Tmp,File)
    after file:delete(Tmp) end.

write_private(Path,Data) ->
    {ok,F} = file:open(Path,[write,exclusive,raw,binary]),
    try
        ok = file:change_mode(Path,8#600),
        ok = file:write(F,Data),
        file:sync(F)
    after file:close(F) end.

key(Dir,Create) ->
    Path = filename:join(Dir,<<"fleet-history.key">>),
    case file:read_link_info(Path,[raw]) of
        {error,enoent} when Create ->
            K = crypto:strong_rand_bytes(32),
            ok = write_private(Path,K),
            K;
        {ok,#file_info{type=regular,links=1,size=32}} ->
            {ok,<<K:32/binary>>} = file:read_file(Path),
            K
    end.

restore(Dir,Tasks) ->
    try
        Path = filename:join(Dir,<<"fleet-history.bin">>),
        {ok,#file_info{type=regular,links=1,size=Size}} = file:read_link_info(Path,[raw]),
        true = Size =< ?MAX_BYTES,
        {ok,<<IV:12/binary,Tag:16/binary,Data/binary>>} = file:read_file(Path),
        Plain = crypto:crypto_one_time_aead(aes_256_gcm,key(Dir,false),IV,Data,<<"edl-history-v1">>,Tag,false),
        Rows = json:decode(Plain),
        true = length(Rows) =< ?LIMIT,
        Index = maps:from_list([{{N,I},R} || #{<<"node">> := N,<<"id">> := I} = R <- Rows]),
        [{K,restore_row(D,maps:get(K,Index,none))} || {K,D} <- Tasks]
    catch _:_ -> Tasks end.

restore_row(#{<<"downloaded">> := Size} = D,
            #{<<"dir">> := Dir,<<"name">> := Name,<<"size">> := Size}) ->
    Full = D#{<<"name">> => Name,<<"dir">> => Dir,<<"total_size">> => Size,<<"progress">> => 1.0},
    case receipt(Full) of none -> D; _ -> Full end;
restore_row(D,_) -> D.
