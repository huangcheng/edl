%% The same routes exist on standalone servers so clients can distinguish
%% a disabled fleet from a missing node.
-module(edl_api_fleet).
-export([init/2]).

init(Req,local_ed2k) ->
    case edl_config:fleet_role() of
        control_only -> failure(control_only,Req);
        _ -> handle(cowboy_req:method(Req),local_ed2k,Req)
    end;
init(Req,Kind) ->
    case edl_fleet:role() of
        control -> handle(cowboy_req:method(Req),Kind,Req);
        _ -> failure(fleet_disabled,Req)
    end.

handle(<<"GET">>,local_ed2k,Req) ->
    respond(200,edl_ed2k_discovery:settings(),Req);
handle(<<"POST">>,local_ed2k,Req) ->
    request(Req,16384,fun edl_ed2k_discovery:configure/1,200);
handle(<<"GET">>,ed2k,Req) ->
    respond(200,edl_fleet_registry:request(cowboy_req:binding(id,Req),get_ed2k,#{}),Req);
handle(<<"POST">>,ed2k,Req) ->
    request(Req,16384,fun(M) ->
        case edl_ed2k_discovery:valid(M) of
            true -> edl_fleet_registry:request(cowboy_req:binding(id,Req),set_ed2k,M);
            false -> {error,invalid_request}
        end
    end,200);
handle(<<"GET">>,summary,Req) ->
    Nodes = edl_fleet_registry:nodes(),
    case edl_fleet_registry:call(tokens) of
        {ok,T} ->
            reply(200,#{enabled => true,role => edl_config:fleet_role(),nodes => length(Nodes),
                        connected_nodes => length([ok || #{connected := true} <- Nodes]),tokens => length(T)},Req);
        {error,E} -> failure(E,Req)
    end;
handle(<<"GET">>,nodes,Req) ->
    reply(200,#{role => edl_config:fleet_role(),nodes => edl_fleet_registry:nodes()},Req);
handle(<<"GET">>,node,Req) -> respond(200,edl_fleet_registry:call({get,cowboy_req:binding(id,Req)}),Req);
handle(<<"PATCH">>,node,Req) -> body(Req,fun(Map) -> {patch,cowboy_req:binding(id,Req),Map} end,200);
handle(<<"POST">>,default_folder,Req) ->
    Id = cowboy_req:binding(id,Req),
    request(Req,8192,fun
        (#{<<"path">> := Path} = M) when map_size(M) =:= 1 ->
            edl_fleet_registry:set_default_folder(Id,Path);
        (_) -> {error,invalid_request}
    end,200);
handle(<<"POST">>,folders,Req) ->
    Id = cowboy_req:binding(id,Req),
    request(Req,8192,fun
        (#{<<"path">> := P,<<"name">> := Name} = M)
          when map_size(M) =:= 2,is_binary(P),byte_size(P) > 0,byte_size(P) =< 4096 ->
            case edl_path:valid_component(Name) andalso binary:match(P,<<0>>) =:= nomatch of
                true -> edl_fleet_registry:request(Id,mkdir,M);
                false -> {error,invalid_path}
            end;
        (_) -> {error,invalid_request}
    end,201);
handle(<<"POST">>,choose_folder,Req) ->
    Id = cowboy_req:binding(id,Req),
    request(Req,32,fun
        (M) when map_size(M) =:= 0 -> edl_fleet_registry:request(Id,choose_folder,#{});
        (_) -> {error,invalid_request}
    end,200);
handle(<<"POST">>,update,Req) ->
    Id = cowboy_req:binding(id,Req),
    request(Req,128,fun(M) -> edl_fleet_upgrade:push(Id,M) end,202);
handle(<<"POST">>,tokens,Req) -> body(Req,fun(_) -> mint end,201);
handle(<<"GET">>,pair,Req) ->
    reply(200,#{enabled => edl_fleet_cli:pairing_enabled()},Req);
handle(<<"POST">>,pair,Req) ->
    request(Req,1024,fun edl_fleet_cli:pair/1,201);
handle(<<"GET">>,tokens,Req) ->
    case edl_fleet_registry:call(tokens) of
        {ok,T} -> reply(200,#{tokens => T},Req);
        {error,E} -> failure(E,Req)
    end;
handle(_,_,Req) -> {ok,cowboy_req:reply(405,Req),#{}}.

body(Req,Op,Status) ->
    request(Req,65536,fun(M) -> edl_fleet_registry:call(Op(M)) end,Status).

request(Req,Limit,Action,Status) ->
    case edl_api_json:read_body(Req,min(Limit,edl_api_json:max_body())) of
        {ok,Body,R} ->
            case edl_api_json:decode_json(case Body of <<>> -> <<"{}">>; _ -> Body end) of
                {ok,M} when is_map(M) -> respond(Status,Action(M),R);
                _ -> failure(invalid_request,R)
            end;
        {error,E} -> failure(E,Req)
    end.

respond(Status,{ok,Result},Req) -> reply(Status,Result,Req);
respond(_,{error,E},Req) -> failure(E,Req).

failure(Reason,Req) ->
    {stop,R,_} = edl_api_json:reply_error(Req,#{},Reason),
    {ok,R,#{}}.

reply(Code,Data,Req) ->
    Headers = #{<<"content-type">> => <<"application/json">>,<<"cache-control">> => <<"no-store">>},
    {ok,cowboy_req:reply(Code,Headers,json:encode(Data),Req),#{}}.
