%% The API supplies an adapter for its engine conversions. Dispatch runs
%% in a monitored request worker, never in the session registry.
-module(edl_mcp_server).
-export([dispatch/4, event/2]).

dispatch(modern, <<"server/discover">>, _, _) ->
    {ok,(info())#{supportedVersions => edl_mcp_rpc:versions(),
                  instructions => <<"Use download IDs returned by add_download or list_downloads. Removal keeps files.">>}};
dispatch(initialize, <<"initialize">>, #{<<"protocolVersion">> := V,<<"capabilities">> := C,
                                           <<"clientInfo">> := #{<<"name">> := N,<<"version">> := Ver}}, _)
  when is_binary(V), is_map(C), is_binary(N), is_binary(Ver) ->
    case edl_mcp_sessions:request(create) of
        {ok,Key} -> {created,Key,(info())#{protocolVersion => <<"2025-11-25">>}};
        busy -> busy
    end;
dispatch(initialize, _, _, _) -> invalid;
dispatch(_, <<"ping">>, _, _) -> {ok,#{}};
dispatch(_, <<"tools/list">>, _, A) -> {ok,#{tools => edl_mcp_tools:list(A:fleet())}};
dispatch(_, <<"tools/call">>, #{<<"name">> := Name} = P, Adapter) ->
    Args = maps:get(<<"arguments">>,P,#{}),
    case edl_mcp_tools:validate(Name,Args,Adapter:fleet()) of
        unknown -> invalid;
        Valid ->
            Start = erlang:monotonic_time(millisecond),
            Result = case Valid of
                true -> execute(Adapter,Name,Args);
                false -> {error,invalid_arguments}
            end,
            Content = content(Result),
            logger:info("edl MCP tool ~s error=~p duration_ms=~p",
                        [Name,maps:get(isError,Content),erlang:monotonic_time(millisecond)-Start]),
            {ok,Content}
    end;
dispatch(_, <<"tools/call">>, _, _) -> invalid;
dispatch(_, <<"resources/list">>, _, Adapter) ->
    {ok,#{resources => [resource(<<"edl://downloads">>,<<"Downloads">>),
                        resource(<<"edl://config">>,<<"Configuration">>)] ++
                        [resource(<<"edl://fleet/nodes">>,<<"Fleet nodes">>) || Adapter:fleet() =/= disabled]}};
dispatch(_, <<"resources/templates/list">>, _, _) ->
    {ok,#{resourceTemplates => [#{uriTemplate => <<"edl://downloads/{id}">>,name => <<"Download">>,
                                   mimeType => <<"application/json">>}]}};
dispatch(_, <<"resources/read">>, #{<<"uri">> := Uri}, Adapter) when is_binary(Uri) ->
    case read(Uri,Adapter) of
        {error,not_found} -> {missing,Uri};
        {error,_} -> unavailable;
        Data -> {ok,#{contents => [#{uri => Uri, mimeType => <<"application/json">>, text => encode(Data)}]}}
    end;
dispatch(_, <<"resources/read">>, _, _) -> invalid;
dispatch(modern, <<"subscriptions/listen">>, P, _) ->
    case edl_mcp_rpc:filters(P,application:get_env(edl_mcp,max_subscription_uris,64)) of
        {ok,F} -> {stream,F};
        error -> invalid
    end;
dispatch({legacy,K}, Method, #{<<"uri">> := Uri}, Adapter)
  when is_binary(Uri), byte_size(Uri) =< 1024,
       (Method =:= <<"resources/subscribe">> orelse Method =:= <<"resources/unsubscribe">>) ->
    Op = case Method of <<"resources/subscribe">> -> add; _ -> remove end,
    case Op =:= add andalso read(Uri,Adapter) of
        {error,_} -> {missing,Uri};
        _ ->
            case edl_mcp_sessions:request({session,K,{Op,Uri}}) of
                ok -> {ok,#{}};
                _ -> invalid
            end
    end;
dispatch(_,_,_,_) -> unknown.

info() ->
    {ok,Version} = application:get_key(edl_mcp,vsn),
    #{serverInfo => #{name => <<"edl">>,version => list_to_binary(Version)},
      capabilities => #{tools => #{listChanged => false},resources => #{listChanged => true,subscribe => true}}}.

resource(Uri,Name) -> #{uri => Uri,name => Name,mimeType => <<"application/json">>}.

read(<<"edl://fleet/nodes">>,Adapter) ->
    case Adapter:fleet() of
        disabled -> {error,not_found};
        _ -> maps:get(nodes,execute(Adapter,<<"list_fleet_nodes">>,#{}))
    end;
read(<<"edl://downloads">>, Adapter) ->
    case execute(Adapter,<<"list_downloads">>,#{}) of
        #{downloads := Downloads} -> Downloads;
        Error -> Error
    end;
read(<<"edl://config">>, Adapter) -> execute(Adapter,<<"get_config">>,#{});
read(<<"edl://downloads/",Id/binary>>, Adapter) when Id =/= <<>> ->
    execute(Adapter,<<"get_download">>,#{<<"id">> => Id});
read(_,_) -> {error,not_found}.

execute(Adapter,Name,Args) ->
    try Adapter:execute(Name,Args)
    catch _:_ -> {error,unavailable} end.

encode(Data) -> iolist_to_binary(json:encode(Data)).

content(#{} = Data) ->
    #{structuredContent => Data,isError => false,content => [#{type => <<"text">>,text => encode(Data)}]};
content({error,Reason}) ->
    Text = case Reason of
        not_found -> <<"Download not found">>;
        already_exists -> <<"Download already exists">>;
        unsupported -> <<"Operation unsupported for this download">>;
        invalid_base64 -> <<"Invalid base64 torrent">>;
        invalid_arguments -> <<"Arguments do not match the tool input schema">>;
        unavailable -> <<"Engine unavailable">>;
        _ -> <<"Download operation failed. Check the inputs and download state.">>
    end,
    #{isError => true,structuredContent => #{error => Text},content => [#{type => <<"text">>,text => Text}]}.

event(#{<<"type">> := Type, <<"id">> := Id}, #{uris := Uris,list := List,id := RequestId}) when is_binary(Id) ->
    Changed = Type =:= <<"download_added">> orelse Type =:= <<"download_removed">>,
    [edl_mcp_rpc:notification(RequestId,<<"notifications/resources/list_changed">>,#{}) || Changed andalso List]
    ++ [edl_mcp_rpc:notification(RequestId,<<"notifications/resources/updated">>,#{uri => Uri})
        || Uri <- [<<"edl://downloads/",Id/binary>>,<<"edl://downloads">>], lists:member(Uri,Uris)];
event(#{<<"node">> := _},#{uris := Uris,id := RequestId}) ->
    [edl_mcp_rpc:notification(RequestId,<<"notifications/resources/updated">>,#{uri => <<"edl://fleet/nodes">>})
     || lists:member(<<"edl://fleet/nodes">>,Uris)];
event(_,_) -> [].
