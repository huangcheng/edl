%% GET /api/downloads        -> list all downloads
%% POST /api/downloads       -> add a download
%%    JSON:      {"torrent": "<base64 .torrent>", "dir": "...", "peers": [["1.2.3.4", 6881]]}
%%    Raw body:  application/x-bittorrent or application/octet-stream (.torrent bytes)
%%    or        {"url": "http(s)://... | ftp(s)://... | magnet:..."} for URL and
%%              magnet downloads, or {"magnet": "magnet:..."}
-module(edl_api_downloads).
-export([opts_from/1, decode_base64/1]).
-export([sources/1]).
-export([init/2]).
-export([allowed_methods/2, content_types_provided/2, content_types_accepted/2,
         to_json/2, from_json/2, from_torrent/2]).

init(Req, Opts) ->
    {cowboy_rest, Req, Opts}.

allowed_methods(Req, State) ->
    {[<<"GET">>, <<"POST">>], Req, State}.

content_types_provided(Req, State) ->
    {[{{<<"application">>, <<"json">>, '*'}, to_json}], Req, State}.

content_types_accepted(Req, State) ->
    {[{{<<"application">>, <<"json">>, '*'}, from_json},
      {{<<"application">>, <<"x-bittorrent">>, '*'}, from_torrent},
      {{<<"application">>, <<"octet-stream">>, '*'}, from_torrent}], Req, State}.

to_json(Req, State) ->
    case edl_api_tasks:list() of
        {ok, List} ->
            Body = json:encode(#{<<"downloads">> => List}),
            {Body, Req, State};
        {error, Reason} ->
            %% an unavailable engine is reported, never shown as "no downloads"
            edl_api_json:reply_error(Req, State, Reason)
    end.

from_json(Req0, State) ->
    case edl_api_json:read_body(Req0, edl_api_json:max_body()) of
        {ok, Body, Req} ->
            case edl_api_json:decode_json(Body) of
                {ok, #{<<"url">> := <<"magnet:", _/binary>> = Magnet} = Map} ->
                    case opts_from(Map) of
                        {ok, Opts} ->
                            add_magnet(Req, State, Magnet, Opts);
                        {error, Reason} ->
                            edl_api_json:reply_error(Req, State, Reason)
                    end;
                {ok, #{<<"url">> := Url} = Map} when is_binary(Url) ->
                    case opts_from(Map) of
                        {ok, Opts} ->
                            add_url(Req, State, Url, Opts);
                        {error, Reason} ->
                            edl_api_json:reply_error(Req, State, Reason)
                    end;
                {ok, #{<<"magnet">> := Magnet} = Map} when is_binary(Magnet) ->
                    case opts_from(Map) of
                        {ok, Opts} ->
                            add_magnet(Req, State, Magnet, Opts);
                        {error, Reason} ->
                            edl_api_json:reply_error(Req, State, Reason)
                    end;
                {ok, #{<<"torrent">> := B64} = Map} when is_binary(B64) ->
                    case decode_base64(B64) of
                        {ok, TorrentBin} ->
                            case opts_from(Map) of
                                {ok, Opts} ->
                                    add(Req, State, TorrentBin, Opts);
                                {error, Reason} ->
                                    edl_api_json:reply_error(Req, State, Reason)
                            end;
                        error ->
                            edl_api_json:reply(Req, State, 400,
                                               edl_api_json:error(<<"invalid base64 in 'torrent'">>))
                    end;
                {ok, _} ->
                    edl_api_json:reply(Req, State, 400,
                                       edl_api_json:error(<<"expected JSON with a 'torrent' (base64) "
                                                            "or a 'url' key">>));
                error ->
                    edl_api_json:reply(Req, State, 400,
                                       edl_api_json:error(<<"invalid JSON body">>))
            end;
        {error, too_large} ->
            edl_api_json:reply(Req0, State, 413,
                               edl_api_json:error(<<"request body too large">>));
        {error, request_timeout} ->
            edl_api_json:reply(Req0, State, 408, edl_api_json:error(<<"request body did not arrive in time">>))
    end.

from_torrent(Req0, State) ->
    case edl_api_json:read_body(Req0, edl_api_json:max_body()) of
        {ok, Body, Req} ->
            add(Req, State, Body, #{});
        {error, too_large} ->
            edl_api_json:reply(Req0, State, 413,
                               edl_api_json:error(<<"request body too large">>));
        {error, request_timeout} ->
            edl_api_json:reply(Req0, State, 408, edl_api_json:error(<<"request body did not arrive in time">>))
    end.

add(Req, State, TorrentBin, Opts) ->
    case edl_api_tasks:add(<<"torrent">>,TorrentBin,Opts) of
        {ok, Id} ->
            edl_api_json:reply(Req, State, 201, Id);
        {error, Reason} ->
            edl_api_json:reply_error(Req, State, Reason)
    end.

add_url(Req, State, Url, Opts) ->
    case edl_api_tasks:add(<<"url">>,Url,Opts) of
        {ok, Id} ->
            edl_api_json:reply(Req, State, 201, Id);
        {error, Reason} ->
            edl_api_json:reply_error(Req, State, Reason)
    end.

add_magnet(Req, State, Magnet, Opts) ->
    case edl_api_tasks:add(<<"magnet">>,Magnet,Opts) of
        {ok, Id} ->
            edl_api_json:reply(Req, State, 201, Id);
        {error, {invalid_magnet, Reason}} ->
            edl_api_json:reply(Req, State, 400, edl_api_json:error({invalid_magnet, Reason}));
        {error, Reason} ->
            edl_api_json:reply_error(Req, State, Reason)
    end.

decode_base64(B64) ->
    try
        {ok, base64:decode(B64)}
    catch
        _:_ -> error
    end.


%% Never silently execute a remotely targeted download on the local node.
opts_from(#{<<"review_files">> := Review} = Map) ->
    Source = maps:get(<<"url">>,Map,maps:get(<<"magnet">>,Map,undefined)),
    case is_boolean(Review) andalso (maps:is_key(<<"torrent">>,Map) orelse
                                     case Source of <<"magnet:",_/binary>> -> true; _ -> false end) of
        true ->
            case opts_from(maps:remove(<<"review_files">>,Map)) of
                {ok,Opts} when Review -> {ok,Opts#{review_files => true}};
                Result -> Result
            end;
        false -> {error,invalid_request}
    end;
opts_from(Map) when is_map_key(<<"node">>,Map); is_map_key(<<"node_labels">>,Map);
                    is_map_key(<<"delegate_to">>,Map); is_map_key(<<"delegate_labels">>,Map);
                    is_map_key(<<"delegate_mode">>,Map); is_map_key(<<"fetch_back">>,Map) ->
    case edl_fleet:role() of
        standalone -> {error,<<"fleet_disabled">>};
        node -> {error,placement_unavailable};
        control ->
            Target = maps:with([<<"node">>,<<"node_labels">>],Map),
            Delegation = maps:with([<<"delegate_to">>,<<"delegate_labels">>,<<"delegate_mode">>,<<"fetch_back">>],Map),
            case maps:to_list(Target) of
                [] when map_size(Delegation)>0 -> placement(Map,local,Delegation);
                [{<<"node">>,Id}] when is_binary(Id),byte_size(Id)>0 -> placement(Map,Id,Delegation);
                [{<<"node_labels">>,Labels}] ->
                    case edl_fleet_wire:labels(Labels) of
                        true -> placement(Map,Labels,Delegation);
                        false -> {error,invalid_selector}
                    end;
                _ -> {error,invalid_selector}
            end
    end;
opts_from(Map) when is_map_key(<<"remember_credentials">>,Map); is_map_key(<<"http_headers">>,Map); is_map_key(<<"connections">>,Map); is_map_key(<<"max_retries">>,Map);
                    is_map_key(<<"seed_to_fleet">>,Map); is_map_key(<<"mirrors">>,Map); is_map_key(<<"checksum">>,Map) ->
    case edl_url:scheme(maps:get(<<"url">>,Map,undefined)) of
        {ok,Scheme} when Scheme =:= <<"http">>; Scheme =:= <<"https">>;
                          (Scheme =:= <<"ftp">> orelse Scheme =:= <<"ftps">>) andalso
                          not is_map_key(<<"mirrors">>,Map) andalso not is_map_key(<<"connections">>,Map)
                          andalso not is_map_key(<<"max_retries">>,Map) ->
            case edl_http_chunks:options(Map) of
                {ok,HTTP} ->
                    case opts_from(maps:without([<<"remember_credentials">>,<<"http_headers">>,<<"connections">>,<<"max_retries">>,<<"mirrors">>,<<"checksum">>,<<"seed_to_fleet">>],Map)) of
                        {ok,Base} -> {ok,maps:merge(Base,HTTP)};
                        Error -> Error
                    end;
                Error -> Error
            end;
        _ -> {error,invalid_http_options}
    end;
opts_from(#{<<"collision">> := Policy} = Map) ->
    case edl_destination:valid(Policy) of
        false -> {error,invalid_collision};
        true ->
            case opts_from(maps:remove(<<"collision">>,Map)) of
                {ok,Opts} -> {ok,Opts#{collision => Policy}};
                Error -> Error
            end
    end;
opts_from(Map) ->
    DirOpts = case maps:find(<<"dir">>, Map) of
        {ok, Dir} when is_binary(Dir), byte_size(Dir) > 0 -> {ok, #{dir => Dir}};
        {ok, DirOther} -> {error, {invalid_dir, DirOther}};
        error -> {ok, #{}}
    end,
    case DirOpts of
        {ok, Opts} ->
            case maps:find(<<"peers">>, Map) of
                {ok, PeerList} when is_list(PeerList) ->
                    case peers(PeerList, []) of
                        {ok, Peers} -> {ok, Opts#{seed_peers => Peers}};
                        {error, _} = Err -> Err
                    end;
                {ok, PeerOther} ->
                    {error, {bad_peers, PeerOther}};
                error ->
                    {ok, Opts}
            end;
        {error, _} = Err ->
            Err
    end.

placement(Map,Selector,Delegation) ->
    Base = maps:without([<<"node">>,<<"node_labels">>|maps:keys(Delegation)],Map),
    case opts_from(Base) of
        {ok,Opts} -> {ok,Opts#{target => Selector,delegation => Delegation}};
        Error -> Error
    end.

sources([_|_] = List) when length(List) =< 256 ->
    case peers(List,[]) of
        {ok,Peers} -> edl_ed2k:merge_sources([],Peers);
        _ -> {error,invalid_sources}
    end;
sources(_) -> {error,invalid_sources}.

peers([], Acc) ->
    {ok, lists:reverse(Acc)};
peers([P | Rest], Acc) ->
    case peer(P) of
        {ok, AddrPort} -> peers(Rest, [AddrPort | Acc]);
        error -> {error, {bad_peer, P}}
    end.

peer([Host, Port]) when is_binary(Host), is_integer(Port),
                        Port > 0, Port =< 65535 ->
    case host_to_addr(Host) of
        {ok, Addr} -> {ok, {Addr, Port}};
        error -> error
    end;
peer([A, B, C, D, Port]) when is_integer(A),A>=0,A=<255,is_integer(B),B>=0,B=<255,
                              is_integer(C),C>=0,C=<255,is_integer(D),D>=0,D=<255,
                              is_integer(Port), Port > 0, Port =< 65535 ->
    {ok, {{A, B, C, D}, Port}};
peer(#{<<"host">> := Host, <<"port">> := Port}) when is_binary(Host), is_integer(Port) ->
    peer([Host, Port]);
peer(_) ->
    error.

host_to_addr(Host) ->
    case inet:parse_address(binary_to_list(Host)) of
        {ok, Addr} -> {ok, Addr};
        {error, _} -> error
    end.
