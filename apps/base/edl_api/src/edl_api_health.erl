-module(edl_api_health).
-export([init/2]).
-export([allowed_methods/2, content_types_provided/2, to_json/2]).

init(Req, Opts) ->
    {cowboy_rest, Req, Opts}.

allowed_methods(Req, State) ->
    {[<<"GET">>], Req, State}.

content_types_provided(Req, State) ->
    {[{{<<"application">>, <<"json">>, '*'}, to_json}], Req, State}.

to_json(Req, State) ->
    Body = json:encode(#{<<"ok">> => true, <<"service">> => <<"edl">>}),
    {Body, Req, State}.
