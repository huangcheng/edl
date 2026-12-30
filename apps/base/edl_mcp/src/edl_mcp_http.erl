%% One POST per RPC. Only subscriptions stay open. Legacy SSE streams are
%% authorized and tracked independently of ordinary REST event clients.
-module(edl_mcp_http).
-behaviour(cowboy_loop).
-export([init/2, info/3, terminate/3, drain/0]).

init(Req, Opts) ->
    case edl_mcp_sessions:request(admit) of
        busy -> empty(429,Req);
        ok -> route(cowboy_req:method(Req),Req,Opts)
    end.

route(<<"POST">>,Req,#{read := Read, adapter := Adapter}) ->
    case {accepts(Req), content_type(Req)} of
        {{true,true},true} ->
            case Read(Req, application:get_env(edl_mcp,max_body,1000000)) of
                {ok,Body,Req1} ->
                    dispatch(edl_mcp_rpc:decode(Body,cowboy_req:headers(Req1)),Req1,Adapter);
                {error,too_large} -> empty(413,Req);
                {error,request_timeout} -> empty(408,Req)
            end;
        {_,false} -> empty(415,Req);
        _ -> empty(406,Req)
    end;
route(Method,Req,_) ->
    Key = cowboy_req:header(<<"mcp-session-id">>,Req),
    Version = cowboy_req:header(<<"mcp-protocol-version">>,Req),
    Legacy = legacy() andalso is_binary(Key) andalso
             (Version =:= undefined orelse Version =:= <<"2025-11-25">>),
    case {Legacy,Method} of
        {true,<<"DELETE">>} ->
            case edl_mcp_sessions:request({session,Key,delete}) of
                ok -> empty(204,Req);
                _ -> empty(404,Req)
            end;
        {true,<<"GET">>} ->
            case {accepts(Req),edl_mcp_sessions:request({session,Key,check})} of
                {{_,true},ok} -> stream({legacy,Key},undefined,#{},Req);
                {_,missing} -> empty(404,Req);
                _ -> empty(400,Req)
            end;
        _ -> empty(405,cowboy_req:set_resp_header(<<"allow">>,<<"POST">>,Req))
    end.

accepts(Req) ->
    try cowboy_req:parse_header(<<"accept">>,Req,[]) of
        Types ->
            Media = [{T,S} || {{T,S,_},Q,_} <- Types, Q > 0],
            {lists:member({<<"application">>,<<"json">>},Media),
             lists:member({<<"text">>,<<"event-stream">>},Media)}
    catch _:_ -> {false,false} end.

content_type(Req) ->
    try cowboy_req:parse_header(<<"content-type">>,Req) of
        {<<"application">>,<<"json">>,_} -> true;
        _ -> false
    catch _:_ -> false end.

legacy() -> application:get_env(edl_mcp,legacy_enabled,true).

dispatch({error,Id,Code,Data}, Req, _) -> error_reply(400,Id,Code,Data,Req);
dispatch({Era,Id,Method,Params}, Req, Adapter) ->
    case session(Era,Method,Id) of
        missing -> empty(404,Req);
        pending -> error_reply(400,Id,-32600,#{},Req);
        disabled -> error_reply(404,Id,-32601,#{},Req);
        ok when Id =:= undefined -> empty(202,Req);
        ok ->
            Result = run(fun() -> edl_mcp_server:dispatch(Era,Method,Params,Adapter) end),
            respond(Result,Era,Id,Req)
    end.

session(modern,_,_) -> ok;
session(Era,Method,Id) ->
    case legacy() of
        false -> disabled;
        true when Era =:= initialize -> ok;
        true ->
            {legacy,Key} = Era,
            Op = case {Method,Id} of
                {<<"notifications/initialized">>,undefined} -> initialized;
                _ -> check
            end,
            edl_mcp_sessions:request({session,Key,Op})
    end.

run(Fun) ->
    Parent = self(),
    {Pid,Ref} = spawn_monitor(fun() ->
        R = try Fun() catch _:_ -> unavailable end,
        Parent ! {self(),R}
    end),
    receive
        {Pid,R} -> demonitor(Ref,[flush]), R;
        {'DOWN',Ref,process,Pid,_} -> unavailable
    after 15000 ->
        exit(Pid,kill),
        demonitor(Ref,[flush]),
        unavailable
    end.

respond({ok,Data},Era,Id,Req) -> json(200,edl_mcp_rpc:result(Id,Era,Data),Req);
respond({created,Key,Data},Era,Id,Req) ->
    respond({ok,Data},Era,Id,cowboy_req:set_resp_header(<<"mcp-session-id">>,Key,Req));
respond({stream,F},Era,Id,Req) -> stream(Era,Id,F,Req);
respond({missing,Uri},_,Id,Req) -> error_reply(400,Id,-32602,#{uri => Uri},Req);
respond(unknown,_,Id,Req) -> error_reply(404,Id,-32601,#{},Req);
respond(invalid,_,Id,Req) -> error_reply(400,Id,-32602,#{},Req);
respond(busy,_,_,Req) -> empty(429,Req);
respond(unavailable,_,Id,Req) -> error_reply(503,Id,-32603,#{},Req).

empty(Code,Req) -> {ok,cowboy_req:reply(Code,Req),#{}}.

error_reply(Status,Id,Code,Data,Req) -> json(Status,edl_mcp_rpc:failure(Id,Code,Data),Req).

json(Status,Msg,Req) ->
    Headers = #{<<"content-type">> => <<"application/json">>,<<"cache-control">> => <<"no-store">>},
    {ok,cowboy_req:reply(Status,Headers,json:encode(Msg),Req),#{}}.

stream(Era,Id,F,Req) ->
    case edl_mcp_sessions:request({open,Era,Id,F}) of
        busy -> empty(429,Req);
        {ok,Filters} ->
            case edl_engine:subscribe() of
                ok ->
                    Headers = #{<<"content-type">> => <<"text/event-stream">>,
                                <<"x-accel-buffering">> => <<"no">>,<<"cache-control">> => <<"no-store">>},
                    R = cowboy_req:stream_reply(200,Headers,Req),
                    case Era of
                        modern -> send(edl_mcp_rpc:notification(Id,<<"notifications/subscriptions/acknowledged">>,#{}),nofin,R);
                        _ -> cowboy_req:stream_body(<<": ready\n\n">>,nofin,R)
                    end,
                    heartbeat(),
                    {cowboy_loop,R,Filters#{id => Id,registry => monitor(process,edl_mcp_sessions)}};
                _ -> empty(503,Req)
            end
    end.

heartbeat() -> erlang:send_after(15000,self(),heartbeat).

send(Msg,Fin,Req) ->
    cowboy_req:stream_body([<<"data: ">>,json:encode(Msg),<<"\n\n">>],Fin,Req).

info({edl_event,Event},Req,State) ->
    case process_info(self(),message_queue_len) of
        {_,N} when N >= 512 -> info(finish,Req,State);
        _ ->
            [send(Msg,nofin,Req) || Msg <- edl_mcp_server:event(Event,State)],
            {ok,Req,State}
    end;
info({filters,F},Req,State) -> {ok,Req,maps:merge(State,F)};
info(heartbeat,Req,State) ->
    cowboy_req:stream_body(<<": keepalive\n\n">>,nofin,Req),
    heartbeat(),
    {ok,Req,State};
info({'DOWN',Ref,process,_,_},Req,#{registry := Ref} = State) -> info(finish,Req,State);
info(finish,Req,#{id := Id} = State) ->
    case Id of
        undefined -> cowboy_req:stream_body(<<>>,fin,Req);
        _ -> send(edl_mcp_rpc:result(Id,modern,#{}),fin,Req)
    end,
    {stop,Req,State};
info(_,Req,State) -> {ok,Req,State}.

terminate(_,_,#{registry := _}) -> edl_engine:unsubscribe();
terminate(_,_,_) -> ok.

%% Run before the Cowboy listener is stopped. Never wait on a stalled client.
drain() ->
    try edl_mcp_sessions:request(drain) of
        Pids ->
            End = erlang:monotonic_time(millisecond)+500,
            [begin
                 Ref = monitor(process,P),
                 receive {'DOWN',Ref,process,P,_} -> ok
                 after max(0,End-erlang:monotonic_time(millisecond)) -> demonitor(Ref,[flush]) end
             end || P <- Pids],
            ok
    catch exit:_ -> ok end.
