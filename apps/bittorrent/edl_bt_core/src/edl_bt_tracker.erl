%% HTTP tracker announce: query building and response parsing (BEP-3, BEP-23).
-module(edl_bt_tracker).

-export([announce_url/2, parse_response/1, peers6/1]).

%% Build the announce URL. Params is a map; recognized keys:
%%   info_hash, peer_id (binaries, percent-encoded byte-wise)
%%   port, uploaded, downloaded, left, numwant (integers)
%%   key (integer), event (started|stopped|completed), ip (binary)
%%   compact (boolean)
-spec announce_url(binary(), map()) -> binary().
announce_url(Base, Params) ->
    Parts = [Q || {K, V} <- lists:sort(maps:to_list(Params)),
                  Q <- [kv(K, V)], Q =/= []],
    case Parts of
        [] ->
            Base;
        _ ->
            Base2 = trim_sep(Base),
            Sep = case binary:match(Base2, <<"?">>) of
                nomatch -> <<"?">>;
                _ -> <<"&">>
            end,
            <<Base2/binary, Sep/binary, (iolist_to_binary(lists:join($&, Parts)))/binary>>
    end.

trim_sep(Base) when byte_size(Base) > 0 ->
    case binary:last(Base) of
        C when C =:= $?; C =:= $& ->
            binary:part(Base, 0, byte_size(Base) - 1);
        _ ->
            Base
    end.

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
        {ok, Dict, <<>>} when is_map(Dict) ->
            response(Dict);
        {ok, Dict, _Rest} when is_map(Dict) ->
            {error, trailing_data};
        {ok, _Other, _Rest} ->
            {error, bad_tracker_response};
        {error, _Reason} = Err ->
            Err
    end.

response(Dict) ->
    case maps:find(<<"failure reason">>, Dict) of
        {ok, Reason} ->
            {error, {tracker_failure, Reason}};
        error ->
            case {peers(maps:get(<<"peers">>, Dict, [])), peers6(maps:get(<<"peers6">>,Dict,<<>>))} of
                {{ok, V4}, {ok, V6}} ->
                    {ok, #{
                        peers => V4 ++ V6,
                        interval => interval(maps:get(<<"interval">>, Dict, 1800), 1800),
                        min_interval => interval(maps:get(<<"min interval">>, Dict, undefined), undefined),
                        seeders => maps:get(<<"complete">>, Dict, undefined),
                        leechers => maps:get(<<"incomplete">>, Dict, undefined),
                        warning => maps:get(<<"warning message">>, Dict, undefined)
                    }};
                {{error,_} = Err,_} -> Err;
                {_,Err} -> Err
            end
    end.

%% BEP-7 and BEP-15 use the same network-order 18-byte endpoints.
peers6(Bin) when is_binary(Bin), byte_size(Bin) rem 18 =:= 0 ->
    {ok,[{{A,B,C,D,E,F,G,H},Port} ||
             <<A:16,B:16,C:16,D:16,E:16,F:16,G:16,H:16,Port:16>> <= Bin, Port > 0]};
peers6(_) -> {error,bad_peers6}.

%% Tracker-supplied intervals are untrusted: accept only positive integers
%% and cap at one day so a bogus value cannot reach timer arithmetic.
interval(V, _Default) when is_integer(V), V > 0 ->
    erlang:min(V, 86400);
interval(_V, Default) ->
    Default.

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
        {{ok, Ip}, {ok, Port}} when is_integer(Port), Port > 0, Port =< 65535 ->
            case parse_ip(Ip) of
                {ok, Addr} -> dict_peers(Rest, [{Addr, Port} | Acc]);
                error -> {error, {bad_peer_ip, Ip}}
            end;
        _ ->
            {error, {bad_peer_entry, P}}
    end;
dict_peers(_, _) ->
    {error, bad_peers}.

parse_ip(<<$:, $:, _, _>> = Ip) ->
    parse_text_ip(Ip);
parse_ip(<<A:8, B:8, C:8, D:8>>) ->
    {ok, {A, B, C, D}};
parse_ip(IpBin) when is_binary(IpBin) -> parse_text_ip(IpBin);
parse_ip(_) -> error.

parse_text_ip(Ip) ->
    case inet:parse_strict_address(binary_to_list(Ip)) of
        {ok,Addr} -> {ok,Addr};
        _ -> error
    end.
