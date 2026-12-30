%% docs/FLEET.md 13.3. Canonical runs are sorted, disjoint [start,count]
%% pairs. Validation never expands an untrusted run into individual bits.
-module(edl_fleet_manifest).
-export([alias/3,valid_alias/1,alias_key/1,key/1,valid_key/1,count/1,range/2,
         runs/1,valid_runs/2,contains/2]).

-define(CHUNK,1048576).
-define(MAX,2097152).

alias(URL,Size,Tag) ->
    #{<<"url_hash">> => hex(crypto:hash(sha256,URL)),<<"size">> => Size,<<"validator">> => Tag}.

valid_alias(#{<<"url_hash">> := H,<<"size">> := S,<<"validator">> := <<34,T/binary>>} = A)
  when map_size(A) =:= 3, is_integer(S), S>0, S =< ?CHUNK*?MAX,
       byte_size(T)>1,byte_size(T) =< 400 ->
    edl_fleet_wire:hex(H,64) andalso binary:last(T) =:= 34 andalso
    lists:all(fun(C) -> C =:= 33 orelse (C>=35 andalso C=<126) end,
              binary_to_list(binary:part(T,0,byte_size(T)-1)));
valid_alias(_) -> false.

alias_key(#{<<"fetch">> := Id}) -> <<"fetch:",Id/binary>>;
alias_key(#{<<"url_hash">> := URL,<<"size">> := Size,<<"validator">> := Tag}) ->
    <<"sha256:",(hex(crypto:hash(sha256,json:encode([URL,Size,Tag]))))/binary>>.

key(Hashes) when is_binary(Hashes),byte_size(Hashes)>0,
                 byte_size(Hashes) rem 32 =:= 0,byte_size(Hashes) =< ?MAX*32 ->
    <<"sha256:",(hex(crypto:hash(sha256,Hashes)))/binary>>.

hex(B) -> binary:encode_hex(B,lowercase).
valid_key(<<"sha256:",H:64/binary>>) -> edl_fleet_wire:hex(H,64);
valid_key(_) -> false.

count(Size) when is_integer(Size),Size>0,Size =< ?CHUNK*?MAX ->
    (Size+?CHUNK-1) div ?CHUNK.

range(Size,I) when is_integer(I),I>=0,I*?CHUNK<Size ->
    {I*?CHUNK,min(?CHUNK,Size-I*?CHUNK)}.

runs(Have) ->
    lists:reverse(lists:foldl(fun
        (I,[[Start,N]|More]) when I =:= Start+N -> [[Start,N+1]|More];
        (I,Acc) -> [[I,1]|Acc]
    end,[],lists:sort(maps:keys(Have)))).

valid_runs(Runs,Size) when is_list(Runs),is_integer(Size),Size>0,Size =< ?CHUNK*?MAX ->
    valid(Runs,-1,count(Size));
valid_runs(_,_) -> false.

valid([],_,_) -> true;
valid([[First,N]|Rest],End,Max) when is_integer(First),is_integer(N),
                                   First > End,N>0,First+N =< Max ->
    valid(Rest,First+N,Max);
valid(_,_,_) -> false.

contains([[First,N]|_],I) when I < First+N -> I >= First;
contains([_|Rest],I) -> contains(Rest,I);
contains([],_) -> false.
