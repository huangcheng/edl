%% Ordered rules and explicit delegation. Only the index and matcher
%% name may be persisted or sent to event subscribers.
-module(edl_fleet_egress).
-export([rules/1,match/3,plan/5,valid_placement/1,tunnel/3,target/1]).

rules(Rows) when is_list(Rows),length(Rows) =< 256 ->
    try {ok,[rule(N,M) || {N,M} <- lists:enumerate(Rows)]}
    catch _:_ -> {error,invalid_egress_rules} end;
rules(_) -> {error,invalid_egress_rules}.

rule(N,#{<<"match">> := Match} = M) when map_size(M) =:= 2 ->
    [{Kind,V}] = maps:to_list(Match),
    true = is_binary(V) andalso byte_size(V) > 0 andalso byte_size(V) =< 2048,
    Value = case Kind of
        <<"url_prefix">> ->
            #{scheme := Scheme,host := H} = URI = uri_string:parse(V),
            true = lists:member(Scheme,[<<"http">>,<<"https">>,<<"ftp">>,<<"ftps">>]),
            true = H =/= <<>> andalso not maps:is_key(userinfo,URI),
            V;
        _ when Kind =:= <<"host_suffix">>; Kind =:= <<"tracker_host">> ->
            true = byte_size(V) =< 253,
            true = lists:all(fun(L) ->
                re:run(L,"^[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?$",[{capture,none}]) =:= match
            end,binary:split(V,<<".">>,[global])),
            string:lowercase(V)
    end,
    Target = case M of
        #{<<"node">> := Id} -> node_id(Id);
        #{<<"labels">> := L} -> labels(L)
    end,
    {N,Kind,Value,Target}.

node_id(B) when is_binary(B),byte_size(B)>0,byte_size(B)=<64 -> B.
labels(L) -> true = edl_fleet_wire:labels(L),L.

host(URL) ->
    try
        #{host := Host} = uri_string:parse(URL),
        string:trim(string:lowercase(Host),trailing,".")
    catch _:_ -> <<>> end.

match([],_,_) -> none;
match(Rules,URL,Trackers) ->
    Host = host(URL),
    Hosts = [host(T) || T <- Trackers],
    first(Rules,URL,Host,Hosts).

first([],_,_,_) -> none;
first([{N,K,V,T}|Rest],URL,Host,Hosts) ->
    Len = byte_size(V),
    Match = case K of
        <<"host_suffix">> ->
            Host =:= V orelse (byte_size(Host)>Len andalso
                binary:part(Host,byte_size(Host)-Len-1,Len+1) =:= <<".",V/binary>>);
        <<"url_prefix">> -> case URL of <<V:Len/binary,_/binary>> -> true; _ -> false end;
        <<"tracker_host">> -> lists:member(V,Hosts)
    end,
    case Match of
        true -> {T,#{<<"index">> => N,<<"match">> => K}};
        false -> first(Rest,URL,Host,Hosts)
    end.

plan(Owner,Proto,Explicit,Rule,Nodes) ->
    try
        HTTP = Proto =:= <<"http">> orelse Proto =:= <<"https">>,
        Default = case HTTP of true -> <<"proxy">>; false -> <<"transfer">> end,
        Mode = maps:get(<<"delegate_mode">>,Explicit,Default),
        Back = maps:get(<<"fetch_back">>,Explicit,Mode =:= <<"transfer">>),
        true = is_boolean(Back),
        true = Mode =:= <<"transfer">> orelse
               (Mode =:= <<"proxy">> andalso HTTP andalso not maps:is_key(<<"fetch_back">>,Explicit)),
        Target = case maps:to_list(maps:with([<<"delegate_to">>,<<"delegate_labels">>],Explicit)) of
            [] when map_size(Explicit) =:= 0 -> Rule;
            [{<<"delegate_to">>,Id}] -> {node_id(Id),null};
            [{<<"delegate_labels">>,L}] -> {labels(L),null}
        end,
        case Target of
            none -> local;
            {Owner,_} -> local;
            {Selector,Audit} ->
                case edl_fleet_wire:select(Selector,Proto,Nodes) of
                    {ok,#{id := Owner}} -> local;
                    {ok,#{id := Executor}} ->
                        {ok,#{<<"origin">> => Owner,<<"delegated_to">> => Executor,
                              <<"delegate_mode">> => Mode,<<"fetch_back">> => Back,
                              <<"delegation_rule">> => Audit}};
                    Error -> Error
                end
        end
    catch _:_ -> {error,invalid_delegation} end.

valid_placement(#{<<"origin">> := O,<<"delegated_to">> := E,<<"delegate_mode">> := M,
                  <<"fetch_back">> := F,<<"delegation_rule">> := R} = P) ->
    map_size(P) =:= 5 andalso edl_fleet_wire:hex(O,32) andalso edl_fleet_wire:hex(E,32)
    andalso O =/= E andalso is_boolean(F) andalso
    (M =:= <<"transfer">> orelse (M =:= <<"proxy">> andalso not F)) andalso
    case R of
        null -> true;
        #{<<"index">> := I,<<"match">> := K} when map_size(R) =:= 2,is_integer(I),I>0,I=<256 ->
            lists:member(K,[<<"host_suffix">>,<<"url_prefix">>,<<"tracker_host">>]);
        _ -> false
    end;
valid_placement(_) -> false.

target(URL) ->
    try
        {ok,Canonical} = edl_url:canonical(URL),
        #{scheme := Scheme,host := Host} = Parsed = uri_string:parse(Canonical),
        false = maps:is_key(userinfo,Parsed),
        true = byte_size(Host)>0 andalso byte_size(Host)=<253,
        true = lists:all(fun(C) -> C>32 andalso C<127 end,binary_to_list(Host)),
        Default = case Scheme of <<"http">> -> 80; <<"https">> -> 443 end,
        Port = maps:get(port,Parsed,Default),
        true = is_integer(Port) andalso Port>0 andalso Port=<65535,
        {ok,#{<<"id">> => binary:encode_hex(crypto:hash(sha,Canonical),lowercase),
              <<"host">> => Host,<<"port">> => Port}}
    catch _:_ -> {error,invalid_url} end.

tunnel(Owner,Exec,#{<<"id">> := Id,<<"host">> := H,<<"port">> := Port}) ->
    Hash = crypto:hash(sha256,json:encode([Owner,Exec,Id,H,Port])),
    <<"tunnel:",(binary:encode_hex(Hash,lowercase))/binary>>.
