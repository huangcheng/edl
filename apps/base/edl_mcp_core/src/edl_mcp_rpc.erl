%% MCP 2026-07-28 Streamable HTTP. Headers mirror the parsed body. Never
%% use a header to choose the operation, or an untrusted name as an atom.
-module(edl_mcp_rpc).
-export([decode/2, versions/0, result/3, failure/3, notification/3, filters/2]).

-define(MODERN, <<"2026-07-28">>).
-define(LEGACY, <<"2025-11-25">>).
-define(VERSION, <<"io.modelcontextprotocol/protocolVersion">>).
-define(CAPS, <<"io.modelcontextprotocol/clientCapabilities">>).

versions() -> [?MODERN, ?LEGACY].

decode(Body, Headers) ->
    try json:decode(Body) of
        #{<<"jsonrpc">> := <<"2.0">>, <<"method">> := Method} = Msg
          when is_binary(Method), Method =/= <<>>,
               not is_map_key(<<"result">>,Msg), not is_map_key(<<"error">>,Msg) ->
            Id = maps:get(<<"id">>, Msg, undefined),
            Params = maps:get(<<"params">>, Msg, #{}),
            case {is_integer(Id) orelse is_binary(Id) orelse Id =:= undefined, is_map(Params)} of
                {false,_} -> {error,undefined,-32600,#{}};
                {_,false} -> {error,Id,-32602,#{}};
                _ -> validate(Id, Method, Params, Headers)
            end;
        _ -> {error,undefined,-32600,#{}}
    catch error:_ -> {error,undefined,-32700,#{}} end.

validate(Id, Method, Params, Headers) ->
    Session = maps:get(<<"mcp-session-id">>,Headers,undefined),
    Header = maps:get(<<"mcp-protocol-version">>,Headers,undefined),
    Meta = maps:get(<<"_meta">>, Params, #{}),
    case {Method,Meta,Header,Session} of
        {<<"initialize">>,_,_,_} when Id =/= undefined ->
            {initialize,Id,Method,Params};
        {_,#{?VERSION := V, ?CAPS := Caps},_,_} when is_binary(V), is_map(Caps) ->
            case mirrored(Headers,Method,Params) andalso V =:= Header of
                false -> {error,Id,-32020,#{}};
                true when V =/= ?MODERN ->
                    {error,Id,-32022,#{supported => versions(),requested => V}};
                true -> {modern,Id,Method,Params}
            end;
        {_,_,V,S} when is_binary(S), V =:= ?LEGACY orelse is_binary(S) andalso V =:= undefined ->
            {{legacy,S},Id,Method,Params};
        _ -> {error,Id,-32602,#{}}
    end.

mirrored(H, M, P) ->
    maps:get(<<"mcp-method">>,H,undefined) =:= M andalso
    case M of
        <<"resources/read">> -> name(H,maps:get(<<"uri">>,P,undefined));
        <<"tools/call">> -> name(H,maps:get(<<"name">>,P,undefined));
        <<"prompts/get">> -> name(H,maps:get(<<"name">>,P,undefined));
        _ -> true
    end.

name(#{<<"mcp-name">> := <<"=?base64?",Rest/binary>>}, Expected) when byte_size(Rest) >= 2 ->
    Size = byte_size(Rest) - 2,
    case Rest of
        <<B:Size/binary,"?=">> ->
            try base64:decode(B) =:= Expected catch error:_ -> false end;
        _ -> false
    end;
name(#{<<"mcp-name">> := Value}, Expected) -> Value =:= Expected;
name(_,_) -> false.

result(Id, modern, Result) -> result(Id, legacy, Result#{resultType => <<"complete">>});
result(Id, _, Result) -> #{jsonrpc => <<"2.0">>,id => Id,result => Result}.

failure(Id, Code, Data) ->
    Err = #{code => Code, message => message(Code)},
    E = case map_size(Data) of 0 -> Err; _ -> Err#{data => Data} end,
    Base = #{jsonrpc => <<"2.0">>,error => E},
    case Id of undefined -> Base; _ -> Base#{id => Id} end.

message(-32700) -> <<"Parse error">>;
message(-32600) -> <<"Invalid request">>;
message(-32601) -> <<"Method not found">>;
message(-32602) -> <<"Invalid parameters">>;
message(-32020) -> <<"Header mismatch">>;
message(-32021) -> <<"Missing required client capability">>;
message(-32022) -> <<"Unsupported protocol version">>;
message(_) -> <<"Service unavailable">>.

notification(Id, Method, Params) ->
    P = case Id of
        undefined -> Params;
        _ -> Params#{<<"_meta">> => #{<<"io.modelcontextprotocol/subscriptionId">> => Id}}
    end,
    #{jsonrpc => <<"2.0">>,method => Method,params => P}.

filters(#{<<"notifications">> := F}, Max) when is_map(F) ->
    Uris = maps:get(<<"resourceSubscriptions">>, F, []),
    Flags = [<<"toolsListChanged">>,<<"promptsListChanged">>,<<"resourcesListChanged">>],
    case is_list(Uris) andalso length(Uris) =< Max andalso
         lists:all(fun(U) -> is_binary(U) andalso byte_size(U) =< 1024 end,Uris) andalso
         lists:all(fun(K) -> is_boolean(maps:get(K,F,false)) end,Flags) of
        true -> {ok,#{uris => lists:usort(Uris),list => maps:get(<<"resourcesListChanged">>,F,false)}};
        false -> error
    end;
filters(_,_) -> error.
