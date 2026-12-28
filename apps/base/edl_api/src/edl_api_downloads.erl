%% GET /api/downloads        -> list all downloads
%% POST /api/downloads       -> add a download
%%    JSON:      {"torrent": "<base64 .torrent>", "dir": "...", "peers": [["1.2.3.4", 6881]]}
%%    Raw body:  application/x-bittorrent or application/octet-stream (.torrent bytes)
%%    or        {"url": "http(s)://... | ftp://... | magnet:..."} for URL and
%%              magnet downloads, or {"magnet": "magnet:..."}
-module(edl_api_downloads).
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
    case edl_engine:list() of
        {ok, List} ->
            Body = json:encode(#{<<"downloads">> => [edl_api_json:download(D) || D <- List]}),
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
    case edl_engine:add(TorrentBin, Opts) of
        {ok, Id} ->
            edl_api_json:reply(Req, State, 201, #{<<"id">> => Id});
        {error, Reason} ->
            edl_api_json:reply_error(Req, State, Reason)
    end.

add_url(Req, State, Url, Opts) ->
    case edl_engine:add_url(Url, Opts) of
        {ok, Id} ->
            edl_api_json:reply(Req, State, 201, #{<<"id">> => Id});
        {error, Reason} ->
            edl_api_json:reply_error(Req, State, Reason)
    end.

add_magnet(Req, State, Magnet, Opts) ->
    case edl_engine:add_magnet(Magnet, Opts) of
        {ok, Id} ->
            edl_api_json:reply(Req, State, 201, #{<<"id">> => Id});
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
peer([A, B, C, D, Port]) when is_integer(A), is_integer(B), is_integer(C), is_integer(D),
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
