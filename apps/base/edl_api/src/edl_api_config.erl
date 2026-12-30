%% GET/PATCH /api/config -- download folder behavior and global limits.
-module(edl_api_config).
-export([changes/1, config_json/1]).
-export([init/2]).
-export([allowed_methods/2, content_types_provided/2,
         content_types_accepted/2, to_json/2, from_json/2]).

init(Req, Opts) ->
    {cowboy_rest, Req, Opts}.

allowed_methods(Req, State) ->
    {[<<"GET">>, <<"PATCH">>], Req, State}.

content_types_provided(Req, State) ->
    {[{{<<"application">>, <<"json">>, '*'}, to_json}], Req, State}.

content_types_accepted(Req, State) ->
    {[{{<<"application">>, <<"json">>, '*'}, from_json}], Req, State}.

to_json(Req, State) ->
    case edl_engine:get_config() of
        #{} = Config ->
            {json:encode(config_json(Config)), Req, State};
        {error, Reason} ->
            edl_api_json:reply_error(Req, State, Reason)
    end.

from_json(Req0, State) ->
    case edl_api_json:read_body(Req0, edl_api_json:max_body()) of
        {ok, Body, Req} ->
            case edl_api_json:decode_json(Body) of
                {ok, Map} when is_map(Map) ->
                    case edl_engine:set_config(changes(Map)) of
                        #{} = Config ->
                            edl_api_json:reply(Req, State, 200, config_json(Config));
                        {error, Reason} ->
                            edl_api_json:reply_error(Req, State, Reason)
                    end;
                _ ->
                    edl_api_json:reply(Req, State, 400, edl_api_json:error(<<"invalid JSON">>))
            end;
        {error, too_large} ->
            edl_api_json:reply(Req0, State, 413, edl_api_json:error(<<"request body too large">>));
        {error, request_timeout} ->
            edl_api_json:reply(Req0, State, 408, edl_api_json:error(<<"request body did not arrive in time">>))
    end.

config_json(Config) ->
    #{
        <<"download_dir">> => maps:get(download_dir, Config, <<>>),
        <<"remember_last_dir">> => maps:get(remember_last_dir, Config, true),
        <<"max_download_rate">> => maps:get(max_download_rate, Config, 0),
        <<"max_upload_rate">> => maps:get(max_upload_rate, Config, 0)
    }.

changes(Map) ->
    maps:fold(
      fun(<<"download_dir">>, V, Acc) -> maps:put(download_dir, V, Acc);
         (<<"remember_last_dir">>, V, Acc) -> maps:put(remember_last_dir, V, Acc);
         (<<"max_download_rate">>, V, Acc) -> maps:put(max_download_rate, V, Acc);
         (<<"max_upload_rate">>, V, Acc) -> maps:put(max_upload_rate, V, Acc);
         (_K, _V, Acc) -> Acc
      end, #{}, Map).
