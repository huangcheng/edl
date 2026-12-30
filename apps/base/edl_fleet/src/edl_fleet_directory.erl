%% The control derives addresses from authenticated sockets. Never let
%% a snapshot nominate another host, a path or a certificate.
-module(edl_fleet_directory).
-export([update/3,forget/1,reply/3,lookup/1,authorize/4,inventory/0,permitted/4]).

update(Id,Address,Port) when is_tuple(Address) ->
    ets:insert(edl_fleet_meta,{{directory,Id},{Address,Port,#{}}});
update(Id,Rows,Port) ->
    {Address,_,_} = ets:lookup_element(edl_fleet_meta,{directory,Id},2),
    Index = maps:from_list([{A,{K,C}} || #{<<"alias">> := A,<<"key">> := K,<<"complete">> := C} <- Rows]),
    ets:insert(edl_fleet_meta,{{directory,Id},{Address,Port,Index}}).

forget(Id) -> ets:delete(edl_fleet_meta,{directory,Id}).

reply(peers,#{<<"ref">> := Ref,<<"alias">> := Alias},Who) ->
    Entries = candidates(Alias,Who),
    {Key,Peers} = case lists:usort([K || {K,_,_} <- Entries]) of
        [K] ->
            %% Prefer complete copies. A conflict has no trusted winner.
            {K,[N || {_,_,#{<<"node_id">> := Id} = N} <- lists:sort(Entries),Id =/= Who]};
        _ -> {null,[]}
    end,
    #{<<"ref">> => Ref,<<"key">> => Key,<<"nodes">> => lists:sublist(Peers,64)};
reply(authorize,#{<<"ref">> := Ref,<<"peer">> := Peer,<<"pin">> := Pin,
                  <<"alias">> := Alias,<<"key">> := Key,<<"purpose">> := Purpose},Who) ->
    %% Only the server may request authorization for an artifact it
    %% advertises. Fetch-back stays denied without an ownership grant.
    Valid = Who =/= Peer andalso
        case ets:lookup(edl_fleet_nodes,Peer) of
            [{_,#{connected := true,revoked := false,cert := Pin}}] ->
                case {Purpose,is_fetch(Alias)} of
                    {<<"tunnel">>,false} -> Key =:= Alias andalso granted(Peer,Who,Key);
                    {<<"fetch_back">>,true} ->
                        lists:any(fun({K,_,#{<<"node_id">> := Id}}) -> K =:= Key andalso Id =:= Who end,
                                  candidates(Alias,Peer));
                    {<<"share">>,false} ->
                        lists:any(fun({K,_,#{<<"node_id">> := Id}}) -> K =:= Key andalso Id =:= Who end,
                                  entries(Alias));
                    _ -> false
                end;
            _ -> false
        end,
    Result = case Valid of
        true when Purpose =:= <<"fetch_back">> -> <<"owner">>;
        true -> <<"member">>;
        false -> <<"denied">>
    end,
    #{<<"ref">> => Ref,<<"result">> => Result}.

is_fetch(<<"fetch:",_/binary>>) -> true;
is_fetch(_) -> false.

owns(Owner,Exec,Task) ->
    case ets:lookup(edl_fleet_tasks,{Owner,Task}) of
        [{_,#{placement := #{<<"origin">> := Owner,<<"delegated_to">> := Exec,<<"fetch_back">> := true}} = Row}] ->
            not maps:is_key(delegate_lost,Row) andalso not maps:is_key(<<"error">>,Row)
            andalso maps:get(<<"state">>,Row,undefined) =/= <<"error">>;
        _ -> false
    end.

granted(A,B,Key) ->
    case ets:lookup(edl_fleet_meta,{grant,Key}) of
        [{_,A,B,_}] -> true;
        _ -> false
    end.

permitted(A,B,<<"tunnel:",_/binary>> = Key,_) -> granted(A,B,Key);
permitted(A,B,<<"fetch:",Task/binary>> = Key,Index) -> maps:is_key(Key,Index) andalso owns(A,B,Task);
permitted(_,_,Key,Index) -> maps:is_key(Key,Index).

candidates(<<"tunnel:",_/binary>> = Alias,Who) ->
    [{Alias,false,#{<<"node_id">> => Id,<<"address">> => list_to_binary(inet:ntoa(IP)),
                    <<"port">> => Port,<<"pin">> => Pin}} ||
        {_,Owner,Id,_} <- ets:lookup(edl_fleet_meta,{grant,Alias}),Owner =:= Who,
        [{_,#{connected := true,revoked := false,cert := Pin}}] <- [ets:lookup(edl_fleet_nodes,Id)],
        [{_,{IP,Port,_}}] <- [ets:lookup(edl_fleet_meta,{directory,Id})],Port > 0];
candidates(<<"fetch:",Task/binary>> = Alias,Who) ->
    [Entry || {_,_,#{<<"node_id">> := Exec}} = Entry <- entries(Alias),owns(Who,Exec,Task)];
candidates(Alias,_) -> entries(Alias).

entries(Alias) ->
    [{K,not Complete,#{<<"node_id">> => Id,<<"address">> => list_to_binary(inet:ntoa(IP)),
                       <<"port">> => Port,<<"pin">> => Pin}} ||
        {Id,#{connected := true,revoked := false,cert := Pin}} <- ets:tab2list(edl_fleet_nodes),
        [{_,{IP,Port,Index}}] <- [ets:lookup(edl_fleet_meta,{directory,Id})],
        {ok,{K,Complete}} <- [maps:find(Alias,Index)]].

inventory() ->
    case edl_fleet_share:config() of
        #{managed := true} ->
            Rows = ets:select(edl_fleet_share,[{{{advertise,'$1'},'$2','$3'},[],
                                                [{{'$1','$2','$3'}}]}]),
            Items = [#{<<"alias">> => edl_fleet_manifest:alias_key(A),<<"key">> => K,
                       <<"complete">> => Complete} || {A,K,Complete} <- Rows],
            Torrents = ets:select(edl_fleet_share,[{{{torrent,'$1'},'_','$2'},[],[{{'$1','$2'}}]}]),
            BT = [#{<<"alias">> => K,<<"key">> => K,<<"complete">> => C} || {K,C} <- Torrents],
            %% Owner-only results must stay discoverable even with a full catalog.
            {Transfers,Public} = lists:partition(fun(I) -> is_fetch(maps:get(<<"alias">>,I)) end,Items),
            #{<<"data_port">> => ranch:get_port(edl_fleet_data),
              <<"shared">> => lists:sublist(lists:sort(Transfers) ++ lists:sort(BT) ++ lists:sort(Public),256)};
        _ -> undefined
    end.

lookup(Alias) ->
    case call(peers,#{<<"alias">> => Alias}) of
        #{<<"key">> := K,<<"nodes">> := Nodes} when K =/= null,Nodes =/= [] ->
            {K,[{IP,Port,{Id,Pin}} || #{<<"node_id">> := Id,<<"pin">> := Pin,
                  <<"address">> := Host,<<"port">> := Port} <- Nodes,
                  {ok,IP} <- [inet:parse_strict_address(binary_to_list(Host))]]};
        _ -> {undefined,[]}
    end.

authorize(Peer,Pin,Alias,Key) ->
    Purpose = case Alias of
        <<"tunnel:",_/binary>> -> <<"tunnel">>;
        <<"fetch:",_/binary>> -> <<"fetch_back">>;
        _ -> <<"share">>
    end,
    case call(authorize,#{<<"peer">> => Peer,<<"pin">> => Pin,<<"alias">> => Alias,
                          <<"key">> => Key,<<"purpose">> => Purpose}) of
        #{<<"result">> := <<"member">>} when Purpose =/= <<"fetch_back">> -> ok;
        #{<<"result">> := <<"owner">>} when Purpose =:= <<"fetch_back">> -> ok;
        _ -> {error,fleet_denied}
    end.

call(Type,Msg) ->
    Ref = binary:encode_hex(crypto:strong_rand_bytes(16),lowercase),
    try gen_server:call(edl_fleet_channel,{query,Type,Msg#{<<"ref">> => Ref}},5000)
    catch exit:_ -> {error,fleet_denied} end.
