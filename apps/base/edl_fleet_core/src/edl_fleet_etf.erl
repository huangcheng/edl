%% Erlang External Term Format (ERTS), minor version 2. Accept only the
%% data model of the fleet RPCs. No arbitrary terms, atom creation,
%% decompression or attacker-controlled allocation from declared lengths.
-module(edl_fleet_etf).
-export([encode/1,decode/1]).

encode(Payload) ->
    term_to_binary(normalize(Payload,0),[{minor_version,2}]).

%% Some application results still use atom keys and enum values. Keep the
%% same binary keys and enum strings on the receiving side as on JSON links.
normalize(_,D) when D > 24 -> error(too_deep);
normalize(M,D) when is_map(M) ->
    Pairs = [{key(K),normalize(V,D+1)} || {K,V} <- maps:to_list(M)],
    Result = maps:from_list(Pairs),
    true = map_size(M) =:= map_size(Result),
    Result;
normalize(L,D) when is_list(L) -> [normalize(V,D+1) || V <- L];
normalize(V,_) when is_boolean(V); V =:= null; is_float(V) -> V;
normalize(V,_) when is_integer(V),abs(V) < (1 bsl 64) -> V;
normalize(V,_) -> key(V).

key(K) when is_atom(K) -> atom_to_binary(K);
key(K) when is_binary(K) -> utf8(K).

utf8(B) ->
    B = unicode:characters_to_binary(B),
    B.

decode(<<131,B/binary>>) ->
    {Value,<<>>} = value(B,0),
    Value.

value(_,D) when D > 24 -> error(too_deep);
value(<<116,N:32,Rest/binary>>,D) -> pairs(N,Rest,D+1,#{});
value(<<109,N:32,B:N/binary,Rest/binary>>,_) -> {utf8(B),Rest};
value(<<119,4,"true",Rest/binary>>,_) -> {true,Rest};
value(<<119,5,"false",Rest/binary>>,_) -> {false,Rest};
value(<<119,4,"null",Rest/binary>>,_) -> {null,Rest};
value(<<106,Rest/binary>>,_) -> {[],Rest};
value(<<107,N:16,B:N/binary,Rest/binary>>,_) -> {binary_to_list(B),Rest};
value(<<108,N:32,Rest/binary>>,D) -> items(N,Rest,D+1,[]);
value(<<97,N,Rest/binary>>,_) -> {N,Rest};
value(<<98,N:32/signed,Rest/binary>>,_) -> {N,Rest};
value(<<70,F:64/float,Rest/binary>>,_) -> {F,Rest};
value(<<110,N,Sign,Rest/binary>>,_) when N >= 1,N =< 8,Sign =< 1 ->
    <<Int:N/little-unit:8,Tail/binary>> = Rest,
    {case Sign of 0 -> Int; 1 -> -Int end,Tail}.

pairs(0,B,_,M) -> {M,B};
pairs(N,<<109,Len:32,K:Len/binary,B/binary>>,D,M) when not is_map_key(K,M) ->
    {V,Rest} = value(B,D),
    pairs(N-1,Rest,D,M#{utf8(K) => V}).

items(0,<<106,Rest/binary>>,_,Acc) -> {lists:reverse(Acc),Rest};
items(N,B,D,Acc) when N > 0 ->
    {V,Rest} = value(B,D),
    items(N-1,Rest,D,[V|Acc]).
