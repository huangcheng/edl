%% JSON shaping for the REST API (atom-keyed engine maps -> binary-keyed JSON).
-module(edl_api_json).

-export([download/1, error/1, reply/4]).

download(#{} = D) ->
    #{
        <<"id">> => maps:get(id, D),
        <<"protocol">> => atom_to_binary(maps:get(protocol, D, bittorrent)),
        <<"name">> => maps:get(name, D, <<>>),
        <<"dir">> => maps:get(dir, D, <<>>),
        <<"info_hash">> => maps:get(info_hash, D, <<>>),
        <<"state">> => atom_to_binary(maps:get(state, D)),
        <<"progress">> => maps:get(progress, D, 0.0),
        <<"pieces">> => maps:get(pieces, D, 0),
        <<"have">> => maps:get(have, D, 0),
        <<"downloaded">> => maps:get(downloaded, D, 0),
        <<"uploaded">> => maps:get(uploaded, D, 0),
        <<"left">> => maps:get(left, D, maps:get(total_size, D, 0) - maps:get(downloaded, D, 0)),
        <<"total_size">> => maps:get(total_size, D, 0),
        <<"peers">> => maps:get(peers, D, 0)
    };
download(_) ->
    #{}.

error(Reason) when is_binary(Reason) ->
    #{<<"error">> => Reason};
error(Reason) ->
    #{<<"error">> => iolist_to_binary(io_lib:format("~0p", [Reason]))}.

%% Reply from a REST content callback: sends the response and stops.
reply(Req, State, Status, Body) ->
    Req2 = cowboy_req:reply(Status,
                            #{<<"content-type">> => <<"application/json">>},
                            json:encode(Body), Req),
    {stop, Req2, State}.
