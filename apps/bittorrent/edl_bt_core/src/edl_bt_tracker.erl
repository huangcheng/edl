%% HTTP tracker announce: query building and response parsing (BEP-3, BEP-23).
-module(edl_bt_tracker).

-export([announce_url/2, parse_response/1]).

%% Build the announce URL. Params is a map; recognized keys:
%%   info_hash, peer_id (binaries, percent-encoded byte-wise)
%%   port, uploaded, downloaded, left, numwant (integers)
%%   key (integer), event (started|stopped|completed), ip (binary)
%%   compact (boolean)
-spec announce_url(binary(), map()) -> binary().
announce_url(Base, Params) ->
    Sep = case binary:match(Base, <<"?">>) of
        nomatch -> <<"?">>;
        _ -> <<"&">>
    end,
    Query = lists:join($&, [kv(K, V) || {K, V} <- lists:sort(maps:to_list(Params))]),
    <<Base/binary, Sep/binary, (iolist_to_binary(Query))/binary>>.

kv(info_hash, V) -> [<<"info_hash=">>, quote(V)];
kv(peer_id, V) -> [<<"peer_id=">>, quote(V)];
kv(ip, V) -> [<<"ip=">>, quote(V)];
kv(event, V) -> [<<"event=">>, atom_to_binary(V)];
kv(compact, V) -> [<<"compact=1">> || V =:= true]; %% omitted when false
kv(K, V) when is_atom(K), is_integer(V) -> [atom_to_binary(K), $=, integer_to_list(V)];
kv(K, V) -> erlang:error({bad_param, K, V}).

%% Strict percent-encoding: every byte outside the unreserved set becomes
%% %XX. This is what trackers expect for info_hash/peer_id (raw bytes).
quote(Bin) ->
    << <<(quote_char(C))/binary>> || <<C:8>> <= Bin >>.

quote_char(C) when (C >= $A andalso C =< $Z); (C >= $a andalso C =< $z);
                    (C >= $0 andalso C =< $9); C =:= $-; C =:= $.;
                    C =:= $_; C =:= $~ ->
    <<C>>;
quote_char(C) ->
    <<$%, (hex(C bsr 4)), (hex(C band 15))>>.

hex(N) when N < 10 -> $0 + N;
hex(N) -> $A + N - 10.

%% Parse a bencoded tracker response.
-spec parse_response(binary()) -> {ok, map()} | {error, term()}.
parse_response(Bin) ->
    case edl_bt_bencode:decode(Bin) of
        {ok, Dict, _Rest} when is_map(Dict) ->
            response(Dict);
        {ok, _Other, _} ->
            {error, bad_tracker_response};
        {error, _Reason} = Err ->
            Err
    end.

response(Dict) ->
    case maps:find(<<"failure reason">>, Dict) of
        {ok, Reason} ->
            {error, {tracker_failure, Reason}};
        error ->
            case peers(maps:get(<<"peers">>, Dict, [])) of
                {ok, Peers} ->
                    {ok, #{
                        peers => Peers,
                        interval => maps:get(<<"interval">>, Dict, 1800),
                        min_interval => maps:get(<<"min interval">>, Dict, undefined),
                        seeders => maps:get(<<"complete">>, Dict, undefined),
                        leechers => maps:get(<<"incomplete">>, Dict, undefined),
                        warning => maps:get(<<"warning message">>, Dict, undefined)
                    }};
                {error, _Reason} = Err ->
                    Err
            end
    end.

%% Compact model (BEP-23): 6 bytes per peer {4-byte IPv4, 2-byte port}.
peers(<<Bin/binary>>) when byte_size(Bin) rem 6 =:= 0 ->
    {ok, compact_peers(Bin)};
peers(<<_/binary>>) ->
    {error, {bad_compact_peers, odd_length}};
%% Dictionary model: [{<<"ip">>, <<"1.2.3.4">>}, {<<"port">>, 6881}, ...]
peers(List) when is_list(List) ->
    dict_peers(List, []);
peers(_) ->
    {error, bad_peers}.

compact_peers(<<>>) ->
    [];
compact_peers(<<A:8, B:8, C:8, D:8, Port:16, Rest/binary>>) ->
    [{{A, B, C, D}, Port} | compact_peers(Rest)].

dict_peers([], Acc) ->
    {ok, lists:reverse(Acc)};
dict_peers([P | Rest], Acc) when is_map(P) ->
    case {maps:find(<<"ip">>, P), maps:find(<<"port">>, P)} of
        {{ok, Ip}, {ok, Port}} when is_integer(Port), Port > 0 ->
            case parse_ip(Ip) of
                {ok, Addr} -> dict_peers(Rest, [{Addr, Port} | Acc]);
                error -> {error, {bad_peer_ip, Ip}}
            end;
        _ ->
            {error, {bad_peer_entry, P}}
    end;
dict_peers(_, _) ->
    {error, bad_peers}.

parse_ip(<<A:8, B:8, C:8, D:8>>) ->
    {ok, {A, B, C, D}};
parse_ip(IpBin) when is_binary(IpBin) ->
    case binary:split(IpBin, <<".">>, [global]) of
        [A, B, C, D] ->
            try
                {ok, {binary_to_integer(A), binary_to_integer(B),
                      binary_to_integer(C), binary_to_integer(D)}}
            catch
                _:_ -> error
            end;
        _ ->
            error
    end.
