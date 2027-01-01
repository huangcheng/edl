%% Workers with a local queue stage updates and recover on their own.
%% Keep a controller-side handoff only for the first upgrade of older builds.
-module(edl_fleet_handoff).
-export([eligible/2,run/3,admission/2]).

-define(MAX,131072).

eligible(N,Rows) ->
    lists:all(fun({_,D}) -> supported(N,D) end,Rows).

supported(_,#{<<"collision">> := _}) -> false;
supported(_,#{<<"state">> := S}) when S =:= <<"completed">>; S =:= <<"error">> -> true;
supported(_,#{placement := _}) -> false;
supported(#{paused_torrents := true},#{<<"protocol">> := <<"bittorrent">>}) -> true;
supported(#{update_handoff := true},#{<<"protocol">> := <<"ed2k">>}) -> true;
supported(#{paused_torrents := true},#{<<"protocol">> := <<"ed2k">>,<<"state">> := S,
              <<"name">> := Name,<<"dir">> := Dir,<<"total_size">> := Size}) ->
    S =/= <<"seeding">> andalso Size > 0 andalso byte_size(Dir) =< 4096
        andalso edl_path:valid_component(Name);
supported(#{update_handoff := true},#{<<"restartable">> := true}) -> true;
supported(_,_) -> false.

run(Id,V,Send) ->
    case edl_fleet_registry:call({reserve_update,Id}) of
        {ok,_,#{local_queue := true},_} ->
            try Send()
            after edl_fleet_registry:call({release_update,Id}) end;
        {ok,Dir,N,Rows} ->
            try
                Plan = plan(Dir,Id,V,N,Rows),
                ok = edl_checkpoint:save(Dir,name(Id),aad(Id),?MAX,Plan),
                case transfer(Id,Plan,Send) of
                    {ok,#{<<"status">> := <<"restarting">>}} = Reply -> Reply;
                    Error ->
                        finish(Dir,Id,Plan,false),
                        Error
                end
            catch _:_ -> {error,update_unavailable}
            after edl_fleet_registry:call({release_update,Id}) end;
        Error -> Error
    end.

name(Id) ->
    true = edl_fleet_wire:hex(Id,32),
    <<"update-",Id/binary>>.
aad(Id) -> <<"edl-update-v1:",Id/binary>>.

load(Dir,Id) ->
    Name = name(Id),
    case file:read_link_info(filename:join(Dir,<<Name/binary,".bin">>)) of
        {error,enoent} -> #{};
        _ -> edl_checkpoint:load(Dir,Name,aad(Id),?MAX)
    end.

plan(Dir,Id,V,N,Rows) ->
    Previous = load(Dir,Id),
    Live = [D || #{<<"state">> := S} = D <- Rows,
                 S =/= <<"completed">>, S =/= <<"error">>],
    Resume = maps:from_list([{I,edl_fleet_wire:spec_digest(D)}
                            || #{<<"id">> := I,<<"state">> := S} = D <- Live,S =/= <<"paused">>]),
    Legacy = case maps:get(update_handoff,N,false) of
        true -> [];
        false ->
            Older = maps:get(<<"legacy">>,Previous,[]),
            Current = [maps:with([<<"id">>,<<"name">>,<<"dir">>,<<"total_size">>,
                                  <<"download_limit">>,<<"upload_limit">>,<<"uploaded">>],D)
                      || #{<<"protocol">> := <<"ed2k">>} = D <- Live],
            lists:ukeysort(1,[{maps:get(<<"id">>,D),D} || D <- Current ++ Older])
    end,
    Import = [D || {_,D} <- Legacy],
    Expected = maps:from_list([{I,edl_fleet_wire:spec_digest(D)} || #{<<"id">> := I} = D <- Live]),
    true = length(Import) =< 256 andalso iolist_size(json:encode([Expected,Import])) =< 60000,
    true = Import =:= [] orelse edl_fleet_upgrade:version(V) >= [0,8,13],
    #{<<"expected">> => Expected,<<"resume">> => maps:merge(maps:get(<<"resume">>,Previous,#{}),Resume),
      <<"legacy">> => Import,<<"version">> => V,<<"pause">> => maps:keys(Resume)}.

transfer(Id,#{<<"pause">> := Running},Send) ->
    try
        lists:foreach(fun(Task) ->
            {ok,#{<<"state">> := State}} = edl_fleet_registry:request(Id,pause,#{<<"id">> => Task}),
            true = State =:= <<"paused">> orelse State =:= <<"completed">>
        end,Running),
        Send()
    catch _:_ -> {error,update_unavailable} end.

%% Called after authenticating the device. The previous version has no
%% local ed2k queue, so migrate only its verified file identity and settings.
admission(#{state_dir := Dir},#{<<"node_id">> := Id} = H) ->
    case load(Dir,Id) of
        #{<<"legacy">> := Rows,<<"version">> := Target} = Plan ->
            Session = self(),
            Upgraded = maps:get(<<"update_handoff">>,H,false) andalso
                       maps:get(<<"version">>,H,undefined) =:= Target,
            spawn(fun() ->
                monitor(process,Session),
                reconnect(Session,Dir,Id,Plan,Upgraded,60)
            end),
            case Upgraded of
                true -> #{<<"legacy_ed2k">> => Rows,<<"expected_queue">> => maps:get(<<"expected">>,Plan)};
                false -> #{}
            end;
        _ -> #{}
    end;
admission(_,_) -> #{}.

reconnect(_,_,_,_,_,0) -> ok;
reconnect(Session,Dir,Id,Plan,Upgraded,Left) ->
    %% The native launcher confirms its trial after two seconds.
    receive
        {'DOWN',_,process,Session,_} -> exit(normal)
    after case Left of 60 -> 2500; _ -> 1000 end -> ok
    end,
    case ets:lookup(edl_fleet_nodes,Id) of
        [{_,#{pid := Session,connected := true,update_blocked := Block}}] ->
            case load(Dir,Id) of
                Plan when Block =:= syncing -> reconnect(Session,Dir,Id,Plan,Upgraded,Left-1);
                Plan ->
                    case finish(Dir,Id,Plan,not Upgraded) of
                        {retry,Next} -> reconnect(Session,Dir,Id,Next,Upgraded,Left-1);
                        _ -> ok
                    end;
                _ -> ok
            end;
        _ -> ok
    end.

finish(Dir,Id,#{<<"resume">> := Resume,<<"legacy">> := Legacy} = Plan,Rollback) ->
    Pending = maps:filter(fun(Task,Digest) ->
        case ets:lookup(edl_fleet_tasks,{Id,Task}) of
            [{_,#{digest := Digest,<<"state">> := <<"paused">>}}] ->
                case edl_fleet_registry:request(Id,resume,#{<<"id">> => Task}) of
                    {ok,#{<<"state">> := State}} when State =/= <<"paused">> -> false;
                    _ -> true
                end;
            _ -> false
        end
    end,Resume),
    case {map_size(Pending),Rollback andalso Legacy =/= []} of
        {0,false} -> edl_checkpoint:remove(Dir,name(Id));
        {0,true} ->
            %% A rollback to a pre-queue build cannot import ed2k. Carry
            %% those entries forward to the next attempt on this device.
            Keep = maps:with([I || #{<<"id">> := I} <- Legacy],Resume),
            edl_checkpoint:save(Dir,name(Id),aad(Id),?MAX,Plan#{<<"resume">> := Keep});
        _ ->
            %% A later retry must not override a fresh manual pause on an
            %% assignment that already resumed successfully.
            Next = Plan#{<<"resume">> := Pending},
            ok = edl_checkpoint:save(Dir,name(Id),aad(Id),?MAX,Next),
            {retry,Next}
    end.

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

eligibility_test() ->
    Old = #{paused_torrents => true},
    New = Old#{update_handoff => true},
    Torrent = #{<<"protocol">> => <<"bittorrent">>,<<"state">> => <<"downloading">>},
    ED = #{<<"protocol">> => <<"ed2k">>,<<"state">> => <<"paused">>,<<"name">> => <<"item">>,
           <<"dir">> => <<"folder">>,<<"total_size">> => 50},
    URL = #{<<"protocol">> => <<"http">>,<<"state">> => <<"connecting">>,<<"restartable">> => true},
    ?assert(eligible(Old,[{a,Torrent},{b,ED}])),
    ?assertNot(eligible(Old,[{a,URL}])),
    ?assert(eligible(New,[{a,URL},{b,ED#{<<"state">> => <<"seeding">>}}])),
    ?assertNot(eligible(New,[{a,URL#{<<"restartable">> => false}}])),
    ?assertNot(eligible(New,[{a,Torrent#{placement => #{}}}])),
    ?assertNot(eligible(New,[{a,ED#{<<"collision">> => <<"ask">>}}])).

intent_test() ->
    Id = edl_hex:encode(crypto:strong_rand_bytes(16)),
    Dir = <<"handoff-test-",Id/binary>>,
    A = binary:copy(<<"a">>,32),
    B = binary:copy(<<"b">>,40),
    ED = #{<<"protocol">> => <<"ed2k">>,<<"state">> => <<"paused">>,<<"id">> => A,
           <<"dir">> => <<"folder">>,<<"name">> => <<"item">>,<<"total_size">> => 50},
    BT = #{<<"id">> => B,<<"protocol">> => <<"bittorrent">>,<<"state">> => <<"seeding">>},
    Plan = plan(Dir,Id,<<"0.8.13">>,#{},[ED,BT]),
    ?assertEqual([B],maps:get(<<"pause">>,Plan)),
    ?assertEqual([B],maps:keys(maps:get(<<"resume">>,Plan))),
    ?assertEqual(2,map_size(maps:get(<<"expected">>,Plan))),
    ?assertMatch([#{<<"id">> := A}],maps:get(<<"legacy">>,Plan)),
    ?assertError({badmatch,false},plan(Dir,Id,<<"0.8.12">>,#{},[ED])).
-endif.
