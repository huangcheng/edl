%% GET /api/downloads        -> list all downloads
%% POST /api/downloads       -> add a download
%%    JSON:      {"torrent": "<base64 .torrent>", "dir": "...", "peers": [["1.2.3.4", 6881]]}
%%    Raw body:  application/x-bittorrent or application/octet-stream (.torrent bytes)
%%    ({"url": "..."} for http/ftp/ed2k links arrives with those protocol handlers.)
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
    Body = json:encode(#{<<"downloads">> => [edl_api_json:download(D) || D <- edl_engine:list()]}),
    {Body, Req, State}.

from_json(Req0, State) ->
    {ok, Body, Req} = cowboy_req:read_body(Req0, #{length => 20_000_000}),
    case decode_json(Body) of
        {ok, #{<<"torrent">> := B64} = Map} when is_binary(B64) ->
            try
                add(Req, State, base64:decode(B64), Map)
            catch
                _:_ ->
                    edl_api_json:reply(Req, State, 400,
                                       edl_api_json:error(<<"invalid base64 in 'torrent'">>))
            end;
        {ok, #{<<"magnet">> := _Magnet}} ->
            edl_api_json:reply(Req, State, 400,
                               edl_api_json:error(
                                 <<"magnet links require metadata exchange (BEP-9), "
                                   "not implemented yet; POST a .torrent file">>));
        {ok, _} ->
            edl_api_json:reply(Req, State, 400,
                               edl_api_json:error(<<"expected JSON with a 'torrent' (base64) key">>));
        error ->
            edl_api_json:reply(Req, State, 400, edl_api_json:error(<<"invalid JSON body">>))
    end.

decode_json(Body) ->
    try
        case json:decode(Body) of
            Map when is_map(Map) -> {ok, Map};
            _ -> error
        end
    catch
        _:_ -> error
    end.

from_torrent(Req0, State) ->
    {ok, Body, Req} = cowboy_req:read_body(Req0, #{length => 20_000_000}),
    add(Req, State, Body, #{}).

add(Req, State, TorrentBin, Map) ->
    case edl_engine:add(TorrentBin, opts_from(Map)) of
        {ok, Id} ->
            edl_api_json:reply(Req, State, 201, #{<<"id">> => Id});
        {error, Reason} ->
            edl_api_json:reply(Req, State, 400, edl_api_json:error(Reason))
    end.

opts_from(Map) ->
    Opts1 = case maps:find(<<"dir">>, Map) of
        {ok, Dir} when is_binary(Dir) -> #{dir => Dir};
        _ -> #{}
    end,
    case maps:find(<<"peers">>, Map) of
        {ok, PeerList} when is_list(PeerList) ->
            Opts1#{seed_peers => [peer(P) || P <- PeerList]};
        _ ->
            Opts1
    end.

peer([Host, Port]) when is_binary(Host), is_integer(Port) ->
    {host_to_addr(Host), Port};
peer([A, B, C, D, Port]) when is_integer(A), is_integer(B), is_integer(C), is_integer(D) ->
    {{A, B, C, D}, Port};
peer(#{<<"host">> := Host, <<"port">> := Port}) when is_binary(Host), is_integer(Port) ->
    {host_to_addr(Host), Port}.

host_to_addr(Host) ->
    case inet:parse_address(binary_to_list(Host)) of
        {ok, Addr} -> Addr;
        {error, _} -> erlang:error({bad_host, Host})
    end.
