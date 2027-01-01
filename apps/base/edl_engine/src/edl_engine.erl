%% Public engine API (thin facade over edl_engine_session).
-module(edl_engine).

-export([add/2, add_magnet/2, add_url/2, list/0, status/1, pause/1, resume/1, remove/1, remove_files/1,
         history_file/5,peer_network/1,peer_details/1,add_sources/2, get_files/1, set_files/2, set_limits/2, get_config/0, set_config/1, allow_folder/1, allow_folders/1,
         subscribe/0, unsubscribe/0]).

%% Add a torrent from raw .torrent bytes.
%% Opts: #{dir => Dir, seed_peers => [{Addr, Port}], announce => boolean()}
-spec add(binary(), map()) -> {ok, binary()} | {error, term()}.
add(TorrentBin, Opts) ->
    call({add, TorrentBin, Opts}).

%% Start a magnet-only download (BEP-9): the metadata is fetched from
%% peers; `seed_peers` in Opts adds explicit addresses.
-spec add_magnet(binary(), map()) -> {ok, binary()} | {error, term()}.
add_magnet(Magnet, Opts) ->
    call({add_magnet, Magnet, Opts}).

-spec add_url(binary(), map()) -> {ok, binary()} | {error, term()}.
add_url(Url, Opts) ->
    call({add_url, Url, Opts}).

%% Engine unavailability is reported, not disguised as "no downloads".
-spec list() -> {ok, [map()]} | {error, term()}.
list() ->
    case call(list) of
        L when is_list(L) -> {ok, L};
        {error, _} = Err -> Err
    end.

-spec status(binary()) -> map() | {error, term()}.
status(Id) ->
    call({status, Id}).

-spec pause(binary()) -> ok | {error, term()}.
pause(Id) ->
    call({pause, Id}).

-spec resume(binary()) -> ok | {error, term()}.
resume(Id) ->
    call({resume, Id}).

-spec remove(binary()) -> ok | {error, term()}.
remove(Id) ->
    call({remove, Id}).

remove_files(Id) ->
    call({remove_files,Id}).

history_file(Id,Dir,Name,Size,Proof) ->
    call({history_file,Id,Dir,Name,Size,Proof}).

%% The API or Fleet job waits for the owner directly. A busy transfer
%% cannot stall the shared engine session or queue status calls.
peer_network(Id) ->
    case peer_details(Id) of
        {ok,#{rows := Rows} = View} ->
            {ok,View#{rows := [maps:without([ip,client,available,units],Row) || Row <- Rows]}};
        Error -> Error
    end.

peer_details(Id) ->
    try ets:lookup(edl_downloads,Id) of
        [{_,Pid,Protocol,_}] when Protocol =:= bittorrent; Protocol =:= ed2k ->
            try gen_server:call(Pid,peer_network,1500) of
                {ok,#{protocol := Protocol,rows := Rows} = Network} ->
                    Sorted = lists:sort(fun(A,B) -> peer_order(A) =< peer_order(B) end,Rows),
                    View = Network#{rows := lists:sublist(Sorted,100)},
                    case Protocol of
                        ed2k -> {ok,View#{discovery => edl_ed2k_discovery:health()}};
                        _ -> {ok,View}
                    end;
                _ -> {error,unsupported}
            catch
                exit:{noproc,_} -> {error,not_found};
                exit:_ -> {error,node_unavailable}
            end;
        [] -> {error,not_found};
        _ -> {error,unsupported}
    catch error:badarg -> {error,{engine_unavailable,registry}} end.

add_sources(Id,Peers) ->
    try ets:lookup(edl_downloads,Id) of
        [{_,Pid,ed2k,_}] ->
            try edl_engine_queue:commit({sources,Id},gen_server:call(Pid,{manual_sources,Peers},2000))
            catch exit:{noproc,_} -> {error,not_found};
                  exit:_ -> {error,node_unavailable}
            end;
        [] -> {error,not_found};
        _ -> {error,invalid_sources}
    catch error:badarg -> {error,{engine_unavailable,registry}} end.

peer_order(#{state := State,pending := Pending,number := Number}) ->
    Order = case State of
        _ when Pending>0 -> 0;
        accepted -> 1;
        connected -> 1;
        queued -> 2;
        upload -> 3;
        connecting -> 4;
        new -> 5;
        failed -> 6;
        dropped -> 7
    end,
    {Order,Number}.

get_files(Id) ->
    call({get_files, Id}).

set_files(Id, Changes) ->
    call({set_files, Id, Changes}).

set_limits(Id, Limits) ->
    call({set_limits, Id, Limits}).

get_config() ->
    call({get_config}).

set_config(Changes) ->
    call({set_config, Changes}).

%% Local-only grant after approval on the worker. Never expose via PATCH config.
allow_folder(Path) ->
    allow_folders([Path]).

allow_folders(Paths) ->
    call({allow_folders,Paths}).

subscribe() ->
    edl_events:subscribe().

unsubscribe() ->
    edl_events:unsubscribe().

call(Request) ->
    case {edl_config:fleet_role(),Request} of
        {control_only,list} -> [];
        {control_only,{status,_}} -> {error,not_found};
        {control_only,_} -> {error,control_only};
        _ -> session_call(Request)
    end.

session_call(Request) ->
    try
        Result = gen_server:call(edl_engine_session, Request, 60000),
        edl_engine_queue:commit(Request,Result)
    catch
        exit:{Reason, _Stack} ->
            {error, {engine_unavailable, Reason}}
    end.
