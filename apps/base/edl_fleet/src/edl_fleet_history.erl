%% A receipt can identify an archived HTTP file, but does not prove
%% ownership of an arbitrary file. The registry separately checks the
%% current inventory, and the worker checks the file before confirmation.
-module(edl_fleet_history).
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

%% A torrent destination is only a hint for a user-supplied matching source.
%% It can never authorize a history file operation.
torrent(#{<<"protocol">> := <<"bittorrent">>,<<"id">> := Id,<<"dir">> := Dir,
          <<"name">> := Name,<<"state">> := State,<<"total_size">> := Size} = D)
  when not is_map_key(placement,D),is_binary(Dir),byte_size(Dir)>0,byte_size(Dir)=<4096,
       is_integer(Size),Size>=0 ->
    Lost = State =:= <<"error">> andalso maps:get(<<"error">>,D,none) =:= <<"node_task_lost">>,
    case (Lost orelse State =:= <<"paused">>) andalso edl_path:valid_component(Name)
         andalso maps:get(digest,D,none) =:= edl_fleet_wire:spec_digest(D) of
        true -> #{<<"kind">> => <<"bittorrent">>,<<"id">> => Id,<<"dir">> => Dir,
                  <<"name">> => Name,<<"size">> => Size};
        false -> none
    end;
torrent(_) -> none.

collect(Items) ->
    %% Keep existing HTTP receipts ahead of optional recovery hints.
    lists:sublist(lists:sort(rows(Items,fun receipt/1)) ++ lists:sort(rows(Items,fun torrent/1)),?LIMIT).

rows(Items,Extract) ->
    [R#{<<"node">> => Node} || {{Node,_},D} <- Items, R <- [Extract(D)], R =/= none].

%% Keep paths out of the ordinary task ledger. The optional history file
%% contains only bounded, authenticated receipts, never URLs or headers.
save(Dir,[]) -> edl_fleet_checkpoint:remove(Dir,<<"fleet-history">>);
save(Dir,Rows) when is_list(Rows), length(Rows) =< ?LIMIT ->
    edl_fleet_checkpoint:save(Dir,<<"fleet-history">>,<<"edl-history-v1">>,?MAX_BYTES,Rows).

restore(Dir,Tasks) ->
    try
        Rows = edl_fleet_checkpoint:load(Dir,<<"fleet-history">>,<<"edl-history-v1">>,?MAX_BYTES),
        true = length(Rows) =< ?LIMIT,
        Index = maps:from_list([{{N,I},R} || #{<<"node">> := N,<<"id">> := I} = R <- Rows]),
        [{K,restore_row(D,maps:get(K,Index,none))} || {K,D} <- Tasks]
    catch _:_ -> Tasks end.

restore_row(#{<<"protocol">> := <<"bittorrent">>} = D,
            #{<<"kind">> := <<"bittorrent">>,<<"dir">> := Dir,<<"name">> := Name,<<"size">> := Size}) ->
    Full = D#{<<"name">> => Name,<<"dir">> => Dir,<<"total_size">> => Size},
    case torrent(Full) of none -> D; _ -> Full end;
restore_row(D,#{<<"kind">> := _}) -> D;
restore_row(#{<<"downloaded">> := Size} = D,
            #{<<"dir">> := Dir,<<"name">> := Name,<<"size">> := Size}) ->
    Full = D#{<<"name">> => Name,<<"dir">> => Dir,<<"total_size">> => Size,<<"progress">> => 1.0},
    case receipt(Full) of none -> D; _ -> Full end;
restore_row(D,_) -> D.
