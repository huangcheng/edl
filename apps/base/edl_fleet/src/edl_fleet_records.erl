%% Only the controller may checkpoint optional encrypted starts. The
%% member inventory never carries them, even when replay is enabled.
-module(edl_fleet_records).
-export([start/3,load/2,row/1]).

row(#{<<"id">> := Id, <<"state">> := State} = D) ->
    #{<<"id">> => Id, <<"state">> => State,
      <<"spec_digest">> => digest(D), <<"bytes">> => maps:get(<<"downloaded">>,D,0)}.

digest(#{digest := Hash}) -> Hash;
digest(D) -> edl_fleet_wire:spec_digest(D).

file(Dir) -> filename:join(Dir,<<"fleet-tasks.json">>).

%% One disk owner per role. Sample the bounded ETS tables outside
%% the socket and registry processes. A slow disk cannot queue writes.
start(Dir,Role,Id) ->
    Parent = self(),
    spawn_link(fun() ->
        Ref = monitor(process,Parent),
        watch(Ref,file(Dir),Role,Id,undefined)
    end).

watch(Ref,File,Role,Id,Old) ->
    receive
        {'DOWN',Ref,process,_,_} -> ok
    after 500 ->
        Next = try
            {Rows,History} = Current = rows(Role,Id),
            case Current =:= Old of
                true -> Old;
                false ->
                    Tmp = <<File/binary,".tmp">>,
                    ok = file:write_file(Tmp,json:encode(Rows),[sync]),
                    ok = file:rename(Tmp,File),
                    case {Role,Old} of
                        {node,_} -> ok;
                        {control,{_,History}} -> ok;
                        _ -> ok = edl_fleet_history:save(filename:dirname(File),History)
                    end,
                    Current
            end
        catch _:_ ->
            logger:warning("Fleet task checkpoint failed"),
            Old
        end,
        watch(Ref,File,Role,Id,Next)
    end.

rows(control,_) ->
    Items = ets:tab2list(edl_fleet_tasks),
    {lists:sort([record(Node,D) || {{Node,_},D} <- Items]),edl_fleet_history:collect(Items)};
rows(node,Id) ->
    {lists:sort([record(Id,D) || D <- maps:values(edl_fleet_ops:snapshots())]),[]}.

record(Node,#{<<"protocol">> := P} = D) ->
    Base = (row(D))#{<<"node">> => Node, <<"protocol">> => P,
              <<"lost">> => maps:get(<<"error">>,D,undefined) =:= <<"node_task_lost">>},
    case D of
        #{replay := Box} -> Base#{<<"replay">> => Box};
        #{placement := Plan} -> Base#{<<"placement">> => Plan,
        <<"delegate_lost">> => maps:get(delegate_lost,D,false)};
        _ -> Base
    end.

load(Dir,Nodes) ->
    try
        case file:open(file(Dir),[read,binary,raw]) of
            {error,enoent} -> {ok,[]};
            {ok,F} ->
                Max = 2+length(Nodes)*256*768+256*87500,
                {ok,B} = try file:read(F,Max+1) after file:close(F) end,
                true = byte_size(B) =< Max,
                Data = json:decode(B),
                true = is_list(Data) andalso length(Data) =< length(Nodes)*256,
                Valid = maps:from_keys([maps:get(id,N) || N <- Nodes],true),
                Rows = [restore(R,Valid) || R <- Data],
                true = length([ok || {_,#{replay := _}} <- Rows]) =< 256,
                true = length(Rows) =:= map_size(maps:from_list(Rows)),
                Counts = lists:foldl(fun({{Node,_},_},A) ->
                    maps:update_with(Node,fun(X) -> X+1 end,1,A)
                end,#{},Rows),
                true = lists:all(fun(C) -> C =< 256 end,maps:values(Counts)),
                {ok,edl_fleet_history:restore(Dir,Rows)}
        end
    catch _:_ -> {error,invalid_records} end.

restore(#{<<"node">> := Node,<<"protocol">> := P,<<"id">> := I,<<"state">> := State,
          <<"spec_digest">> := Digest,<<"bytes">> := B,<<"lost">> := Lost} = Record,Nodes) ->
    true = maps:is_key(Node,Nodes) andalso edl_fleet_wire:hex(Digest,64),
    D = #{<<"id">> => I, <<"protocol">> => P, <<"state">> => State, <<"downloaded">> => B},
    true = edl_fleet_wire:summary(D),
    Row = case Lost of
        true when State =:= <<"error">> -> D#{<<"error">> => <<"node_task_lost">>};
        false -> D
    end,
    Full = case Record of
        #{<<"placement">> := Plan} ->
            true = edl_fleet_egress:valid_placement(Plan),
            Owner = maps:get(<<"origin">>,Plan),
            Exec = maps:get(<<"delegated_to">>,Plan),
            true = maps:is_key(Exec,Nodes),
            case Plan of
                #{<<"delegate_mode">> := <<"transfer">>,<<"fetch_back">> := false} -> Exec = Node;
                _ -> Owner = Node
            end,
            case maps:get(<<"delegate_lost">>,Record,false) of
                true when Owner =:= Node -> Row#{placement => Plan,delegate_lost => true};
                false -> Row#{placement => Plan}
            end;
        #{<<"replay">> := Box} when is_binary(Box),byte_size(Box) =< 87500 ->
            true = edl_fleet_replay:active(Row),
            Row#{replay => Box};
        _ -> Row
    end,
    {{Node,I},Full#{digest => Digest}}.
