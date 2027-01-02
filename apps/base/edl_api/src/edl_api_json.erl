%% JSON shaping for the REST API (atom-keyed engine maps -> binary-keyed
%% JSON), the shared error/status mapping, and the body reader every
%% handler uses.
%%
%% Error -> status mapping (AGENTS.md "API rules"): not_found -> 404,
%% already_exists -> 409, engine (or event bus) unavailability -> 503, a
%% sub-resource that does not exist for this download's protocol -> 404,
%% everything else -> 400.
-module(edl_api_json).

%% error/1 builds the JSON error body; it is not erlang:error/1.
-compile({no_auto_import, [error/1]}).

-export([decode_json/1, download/1, error/1, max_body/0, read_body/2, reply/4,
         reply_error/3, status_for/1, utf8/1]).

download(#{protocol := http, chunks := _} = D) ->
    Fields = [chunks,done,mirrors,active_requests,connection_limit,retry_attempt,retry_delay,http_issue],
    maps:fold(fun(K,V,Acc) -> Acc#{atom_to_binary(K) => V} end,
              common_download(D),maps:with(Fields,D));
download(#{protocol := ed2k, parts := Total, parts_have := Have, sources := Sources} = D) ->
    (common_download(D))#{<<"parts">> => Total, <<"parts_have">> => Have,
                          <<"sources">> => Sources,
                          <<"download_rate">> => maps:get(download_rate, D, 0),
                          <<"upload_rate">> => maps:get(upload_rate, D, 0)};
download(#{info_hash_v2 := V2} = D) when is_binary(V2) ->
    (common_download(D))#{<<"info_hash_v2">> => V2, <<"meta_version">> => 2};
download(#{} = D) -> common_download(D);
download(_) -> #{}.

common_download(#{web_seed_count := N} = D) ->
    (common_download(maps:remove(web_seed_count,D)))#{<<"web_seed_count">> => N};
common_download(#{review_files := true} = D) ->
    (common_download(maps:remove(review_files,D)))#{<<"review_files">> => true};
common_download(#{collision := Mode} = D) ->
    (common_download(maps:remove(collision,D)))#{<<"collision">> => Mode};
common_download(D) ->
    #{
        <<"id">> => maps:get(id, D),
        <<"protocol">> => atom_to_binary(maps:get(protocol, D, bittorrent)),
        <<"name">> => utf8(maps:get(name, D, <<>>)),
        <<"dir">> => utf8(maps:get(dir, D, <<>>)),
        <<"info_hash">> => utf8(maps:get(info_hash, D, <<>>)),
        <<"state">> => atom_to_binary(maps:get(state, D)),
        <<"progress">> => maps:get(progress, D, 0.0),
        <<"pieces">> => maps:get(pieces, D, 0),
        <<"have">> => maps:get(have, D, 0),
        <<"downloaded">> => maps:get(downloaded, D, 0),
        <<"uploaded">> => maps:get(uploaded, D, 0),
        <<"left">> => maps:get(left, D, maps:get(total_size, D, 0) - maps:get(downloaded, D, 0)),
        <<"total_size">> => maps:get(total_size, D, 0),
        <<"peers">> => maps:get(peers, D, 0),
        <<"fleet_peers">> => maps:get(fleet_peers,D,0),
        <<"url">> => utf8(maps:get(url, D, <<>>)),
        <<"download_limit">> => maps:get(download_limit, D, 0),
        <<"upload_limit">> => maps:get(upload_limit, D, 0),
        <<"error">> => optional(fun error_text/1, maps:get(error, D, undefined)),
        <<"announce_interval">> => optional(fun(V) -> V end, maps:get(announce_interval, D, undefined)),
        <<"announce_error">> => optional(fun error_text/1, maps:get(announce_error, D, undefined)),
        <<"metadata_size">> => maps:get(metadata_size, D, 0),
        <<"metadata_pieces">> => maps:get(metadata_pieces, D, 0),
        <<"metadata_have">> => maps:get(metadata_have, D, 0)
    }.

optional(_Fun, undefined) -> null;
optional(Fun, V) -> Fun(V).

%% Error reasons are rendered as UTF-8 text so the response can always be
%% encoded: a raw Latin-1 byte from a torrent name would otherwise make
%% json:encode raise and turn a 400 into a bare 500.
error(Reason) when is_binary(Reason) ->
    #{<<"error">> => utf8(Reason)};
error(Reason) ->
    #{<<"error">> => error_text(Reason)}.

error_text(Reason) ->
    utf8(iolist_to_binary(io_lib:format("~0p", [Reason]))).

utf8(Bin) when is_binary(Bin) ->
    case unicode:characters_to_binary(Bin, utf8) of
        Valid when is_binary(Valid) -> Valid;
        _ ->
            %% legacy torrents carry non-UTF-8 names; re-encode losslessly
            %% from Latin-1 so the JSON stays valid
            unicode:characters_to_binary(Bin, latin1)
    end;
utf8(Other) ->
    unicode:characters_to_binary(io_lib:format("~0p", [Other])).

status_for(rate_limited) -> 429;
status_for(outside_roots) -> 403;
status_for(control_only) -> 403;
status_for(fleet_disabled) -> 503;
status_for(node_unavailable) -> 503;
status_for(node_not_found) -> 404;
status_for(ed2k_unavailable) -> 409;
status_for(discovery_failed) -> 409;
status_for(source_limit) -> 409;
status_for(selection_busy) -> 409;
status_for(selection_required) -> 409;
status_for(review_unavailable) -> 409;
status_for(collision_unavailable) -> 409;
status_for(delete_failed) -> 409;
status_for(delete_busy) -> 409;
status_for(delete_unowned) -> 409;
status_for(delete_shared) -> 409;
status_for(delete_changed) -> 409;
status_for(delete_denied) -> 409;
status_for(node_task_lost) -> 409;
status_for(task_changed) -> 409;
status_for(torrent_parts_unavailable) -> 409;
status_for(peer_network_unavailable) -> 409;
status_for(headers_unavailable) -> 409;
status_for(node_drained) -> 409;
status_for(node_offline) -> 409;
status_for(no_node_match) -> 409;
status_for(ambiguous_id) -> 409;
status_for(fleet_full) -> 409;
status_for(too_large) -> 413;
status_for(request_timeout) -> 408;
status_for(not_found) -> 404;
status_for(update_unavailable) -> 409;
status_for(already_exists) -> 409;
status_for(unsupported) -> 404;
status_for({engine_unavailable, _}) -> 503;
status_for({event_bus_unavailable, _}) -> 503;
status_for(supervisor_unavailable) -> 503;
status_for(_) -> 400.

%% Reply from a REST content callback: sends the response and stops.
reply(Req, State, Status, Body) ->
    Req2 = cowboy_req:reply(Status,
                            #{<<"content-type">> => <<"application/json">>},
                            json:encode(Body), Req),
    {stop, Req2, State}.

%% Error reply with the shared status mapping.
reply_error(Req, State, Reason) ->
    reply(Req, State, status_for(Reason), error(Reason)).

-define(DEFAULT_MAX_BODY, 20_000_000).

max_body() ->
    case application:get_env(edl_api, max_body, ?DEFAULT_MAX_BODY) of
        N when is_integer(N), N > 0 -> N;
        _ -> ?DEFAULT_MAX_BODY
    end.

-define(MAX_IDLE_READS, 30).    %% consecutive empty reads (~1 s each) before 408
-define(MAX_BODY_MS, 120000).  %% total time a body may take to arrive

%% Cowboy's read_body/2 returns {more, Data, Req} both when the body exceeds
%% the per-call length and when the read period elapses on a slow link, so
%% keep accumulating until the body is complete or the cap is exceeded
%% (then the caller answers 413). A client that sends nothing, or dribbles
%% one byte at a time, hits the idle or total deadline (408) instead of
%% pinning the handler forever.
-spec read_body(cowboy_req:req(), pos_integer()) ->
    {ok, binary(), cowboy_req:req()} | {error, too_large | request_timeout}.
read_body(Req0, Max) ->
    Deadline = erlang:monotonic_time(millisecond) + ?MAX_BODY_MS,
    read_body(Req0, Max, 0, [], 0, Deadline).

read_body(Req0, Max, Got, Acc, Idle, Deadline) ->
    Remaining = erlang:max(1, Max - Got),
    case cowboy_req:read_body(Req0, #{length => Remaining, period => 1000}) of
        {ok, Data, Req} ->
            Got2 = Got + byte_size(Data),
            case Got2 > Max of
                true -> {error, too_large};
                false -> {ok, iolist_to_binary(lists:reverse([Data | Acc])), Req}
            end;
        {more, <<>>, _Req} when Idle >= ?MAX_IDLE_READS ->
            {error, request_timeout};
        {more, <<>>, Req} ->
            %% a silent client: bounded by the idle count and the deadline
            case erlang:monotonic_time(millisecond) > Deadline of
                true -> {error, request_timeout};
                false -> read_body(Req, Max, Got, Acc, Idle + 1, Deadline)
            end;
        {more, Data, Req} ->
            Got2 = Got + byte_size(Data),
            case Got2 > Max orelse erlang:monotonic_time(millisecond) > Deadline of
                true when Got2 > Max -> {error, too_large};
                true -> {error, request_timeout};
                false -> read_body(Req, Max, Got2, [Data | Acc], 0, Deadline)
            end
    end.

%% A JSON body that is not an object is rejected like invalid JSON.
-spec decode_json(binary()) -> {ok, map()} | error.
decode_json(Body) ->
    try
        case json:decode(Body) of
            Map when is_map(Map) -> {ok, Map};
            _ -> error
        end
    catch
        _:_ -> error
    end.
