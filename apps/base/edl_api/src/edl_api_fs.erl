-module(edl_api_fs).
-export([init/2]).

init(Req,Mode) ->
    case cowboy_req:method(Req) of
        <<"GET">> ->
            case gen_server:call(edl_api_http,browse) of
                ok -> browse(Req,Mode);
                busy -> failure(rate_limited,Req)
            end;
        _ -> {ok,cowboy_req:reply(405,Req),#{}}
    end.

browse(Req,Mode) ->
    {Path,Host} = try lists:sort(cowboy_req:parse_qs(Req)) of
        [] -> {undefined,false};
        [{<<"path">>,Value}] -> {Value,false};
        [{<<"host">>,<<"true">>}] when Mode =:= remote -> {undefined,true};
        [{<<"host">>,<<"true">>},{<<"path">>,Value}] when Mode =:= remote -> {Value,true};
        _ -> {invalid,false}
    catch _:_ -> {invalid,false} end,
    Result = case {Mode,edl_fleet:role(),Path} of
        {remote,control,invalid} -> {error,invalid_path};
        {remote,control,_} when is_binary(Path); Path =:= undefined ->
            Args = case Path of undefined -> #{}; _ -> #{<<"path">> => Path} end,
            Query = case Host of true -> Args#{<<"host">> => true}; false -> Args end,
            edl_fleet_registry:request(cowboy_req:binding(id,Req),fs_list,Query);
        {remote,control,_} -> {error,invalid_path};
        {remote,_,_} -> {error,fleet_disabled};
        _ ->
            case edl_config:fleet_role() of
                control_only -> {error,control_only};
                _ -> edl_fleet_fs:browse(Path)
            end
    end,
    case Result of
        {ok,Data} ->
            Headers = #{<<"cache-control">> => <<"no-store">>,<<"content-type">> => <<"application/json">>},
            {ok,cowboy_req:reply(200,Headers,json:encode(Data),Req),#{}};
        {error,E} -> failure(E,Req)
    end.

failure(E,Req) ->
    case E of
        outside_roots -> logger:warning("edl: folder access outside configured roots denied");
        invalid_path -> logger:warning("edl: invalid folder access denied");
        _ -> ok
    end,
    {stop,R,_} = edl_api_json:reply_error(Req,#{},E),
    {ok,R,#{}}.
