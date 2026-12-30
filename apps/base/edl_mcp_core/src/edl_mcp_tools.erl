%% Generate the published schemas and argument checks from one definition.
%% Only the subset of JSON Schema used below is interpreted.
-module(edl_mcp_tools).
-export([list/0,list/1,validate/2,validate/3]).

list() -> list(disabled).

list(Fleet) ->
    Target = case Fleet of disabled -> #{}; _ -> #{<<"node">> => string()} end,
    Id = Target#{<<"id">> => string()},
    Rate = #{type => integer, minimum => 0},
    Priority = #{type => string, enum => [<<"skip">>,<<"low">>,<<"normal">>,<<"high">>]},
    File = object(#{<<"index">> => Rate, <<"priority">> => Priority},[<<"index">>,<<"priority">>]),
    Peer = object(#{<<"host">> => string(), <<"port">> => #{type => integer,minimum => 1,maximum => 65535}},
                  [<<"host">>,<<"port">>]),
    Add = (object(Target#{<<"url">> => string(), <<"torrent">> => string(), <<"dir">> => string(),
                    <<"seed_to_fleet">> => #{type => boolean},
                    <<"checksum">> => string(),
                    <<"mirrors">> => #{type => array,items => string(),minItems => 1,maxItems => 8},
                    <<"peers">> => #{type => array, items => Peer, maxItems => 256}}, []))#{
                     oneOf => [#{required => [<<"url">>]},#{required => [<<"torrent">>]}]},
    Limits = (object(Id#{<<"download_limit">> => Rate,<<"upload_limit">> => Rate},
                     [<<"id">>]))#{anyOf => [#{required => [<<"download_limit">>]},
                                               #{required => [<<"upload_limit">>]}]},
    Config = (object(#{<<"download_dir">> => string(), <<"remember_last_dir">> => #{type => boolean},
                       <<"max_download_rate">> => Rate, <<"max_upload_rate">> => Rate},[]))#{minProperties => 1},
    ById = object(Id,[<<"id">>]),
    Empty = object(#{},[]),
    Files = object(Id#{<<"files">> => #{type => array,items => File,minItems => 1,maxItems => 4096}},
                   [<<"id">>,<<"files">>]),
    [tool(<<"list_downloads">>, <<"List downloads and their progress">>, Empty, read),
     tool(<<"get_download">>, <<"Read download status">>, ById, read),
     tool(<<"add_download">>, <<"Add a URL, magnet or base64 torrent">>, Add, add),
     tool(<<"pause_download">>, <<"Pause a download">>, ById, update),
     tool(<<"resume_download">>, <<"Resume a download">>, ById, update),
     tool(<<"remove_download">>, <<"Remove a download and keep its files">>, ById, remove),
     tool(<<"get_download_files">>, <<"List files and priorities">>, ById, read),
     tool(<<"set_download_file_priorities">>, <<"Choose torrent file priorities">>, Files, update),
     tool(<<"set_download_limits">>, <<"Set KiB/s limits, zero for unlimited">>, Limits, update),
     tool(<<"get_config">>, <<"Read download defaults">>, Empty, read),
     tool(<<"set_config">>, <<"Update download folder and global limits">>, Config, update)] ++ fleet(Fleet,object(#{<<"id">> => string()},[<<"id">>]),Empty).

fleet(disabled,_,_) -> [];
fleet(Mode,ById,Empty) ->
    Patch = object(#{<<"id">> => string(),<<"drained">> => #{type => boolean}},[<<"id">>,<<"drained">>]),
    [tool(<<"list_fleet_nodes">>,<<"List fleet nodes">>,Empty,read),
     tool(<<"get_fleet_node">>,<<"Inspect node status and capacity">>,ById,read)]
    ++ [tool(<<"drain_fleet_node">>,<<"Change whether a node accepts new tasks">>,Patch,remove) || Mode =:= admin].

tool(Name, Description, Input, Kind) ->
    Schema = #{<<"$schema">> => <<"https://json-schema.org/draft/2020-12/schema">>},
    #{name => Name, description => Description, inputSchema => maps:merge(Schema,Input),
      outputSchema => Schema#{type => object},
      annotations => #{readOnlyHint => Kind =:= read, destructiveHint => Kind =:= remove,
                       idempotentHint => Kind =/= add, openWorldHint => Kind =:= add orelse Name =:= <<"resume_download">>}}.

string() -> #{type => string,minLength => 1}.

object(Props, Required) ->
    #{type => object,properties => Props,required => Required,additionalProperties => false}.

validate(Name, Args) -> validate(Name,Args,disabled).

validate(Name,Args,Fleet) ->
    case [Input || #{name := N, inputSchema := Input} <- list(Fleet), N =:= Name] of
        [] -> unknown;
        [Schema] -> valid(Schema, Args)
    end.

valid(#{type := string,enum := Values}, V) -> lists:member(V,Values);
valid(#{type := string}, V) -> is_binary(V) andalso V =/= <<>>;
valid(#{type := boolean}, V) -> is_boolean(V);
valid(#{type := integer, minimum := Min} = S, V) ->
    is_integer(V) andalso V >= Min andalso V =< maps:get(maximum,S,V);
valid(#{type := array, items := Item, maxItems := Max} = S, V) ->
    is_list(V) andalso length(V) =< Max andalso length(V) >= maps:get(minItems,S,0)
        andalso lists:all(fun(E) -> valid(Item,E) end,V);
valid(#{type := object, properties := Props, required := Required} = S, V) ->
    is_map(V) andalso map_size(V) >= maps:get(minProperties,S,0) andalso
    lists:all(fun(K) -> maps:is_key(K,V) end,Required) andalso
    lists:all(fun({K,Val}) -> maps:is_key(K,Props) andalso valid(maps:get(K,Props),Val) end,maps:to_list(V))
        andalso exclusive(maps:get(oneOf,S,[]),V)
        andalso (not maps:is_key(anyOf,S) orelse
                 lists:any(fun(#{required := [Key]}) -> maps:is_key(Key,V) end,maps:get(anyOf,S))).

exclusive([],_) -> true;
exclusive(Choices,V) ->
    length([K || #{required := [K]} <- Choices, is_map_key(K,V)]) =:= 1.
