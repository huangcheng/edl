%% Public engine API (thin facade over edl_engine_session).
-module(edl_engine).

-export([add/2, list/0, status/1, pause/1, resume/1, remove/1, subscribe/0, unsubscribe/0]).

%% Add a torrent from raw .torrent bytes.
%% Opts: #{dir => Dir, seed_peers => [{Addr, Port}], announce => boolean()}
-spec add(binary(), map()) -> {ok, binary()} | {error, term()}.
add(TorrentBin, Opts) ->
    call({add, TorrentBin, Opts}).

-spec list() -> [map()].
list() ->
    case call(list) of
        L when is_list(L) -> L;
        {error, _} -> []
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

subscribe() ->
    edl_events:subscribe().

unsubscribe() ->
    edl_events:unsubscribe().

call(Request) ->
    try
        gen_server:call(edl_engine_session, Request, 60000)
    catch
        exit:{Reason, _Stack} ->
            {error, {engine_unavailable, Reason}}
    end.
