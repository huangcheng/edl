%% Bencode (de)serialization per BEP-3.
%%
%% Representation:
%%   integer()                  <-> i<n>e
%%   binary()                   <-> <len>:<bytes>          (bencode "string")
%%   list()                     <-> l...e
%%   #{binary() => term()}      <-> d...e                 (keys must be binaries)
%%
%% Decoding is strict where the spec is strict (no leading zeros in
%% integers, no negative zero, no non-string dictionary keys, dictionary
%% keys sorted and unique) and lenient where real-world .torrent files are
%% (leading zeros in string lengths). Encoding always emits dictionaries
%% with lexicographically sorted keys, which is the canonical form used for
%% info_hash computation.
%%
%% Metainfo is untrusted, so the parser bounds the cost of every input:
%% container nesting is capped (?MAX_DEPTH), integers are capped at the
%% digits of a 64-bit value, and a string length larger than the remaining
%% input is rejected before it is accumulated.
-module(edl_bt_bencode).

-export([decode/1, decode_at/2, encode/1, encode_bin/1]).

-type bencode_term() :: integer() | binary() | [bencode_term()] | #{binary() => bencode_term()}.
-export_type([bencode_term/0]).

-define(MAX_DEPTH, 32).
%% decimal digits of 2^64 - 1
-define(MAX_INT_DIGITS, 20).

%% Decode one value from the start of Bin; returns the remaining bytes.
-spec decode(binary()) -> {ok, bencode_term(), binary()} | {error, term()}.
decode(Bin) when is_binary(Bin) ->
    case value(Bin, 0, 0) of
        {ok, Term, EndPos} -> {ok, Term, rest(Bin, EndPos)};
        {error, _Reason} = Err -> Err
    end.

%% Decode one value located at Pos inside Bin; returns the position just
%% past the value. Used to locate the raw byte span of the `info` dict,
%% whose SHA-1 is the info_hash (BEP-3).
-spec decode_at(binary(), non_neg_integer()) ->
    {ok, bencode_term(), non_neg_integer()} | {error, term()}.
decode_at(Bin, Pos) when is_binary(Bin), is_integer(Pos), Pos >= 0, Pos =< byte_size(Bin) ->
    value(Bin, Pos, 0).

-spec encode(bencode_term()) -> iolist().
encode(T) when is_integer(T) -> [$i, integer_to_list(T), $e];
encode(T) when is_binary(T) -> [integer_to_list(byte_size(T)), $:, T];
encode(T) when is_list(T) -> [$l, [encode(E) || E <- T], $e];
encode(T) when is_map(T) ->
    [$d, [[encode(K), encode(V)] || {K, V} <- lists:sort(maps:to_list(T))], $e];
encode(T) -> erlang:error({not_bencodeable, T}).

-spec encode_bin(bencode_term()) -> binary().
encode_bin(T) -> iolist_to_binary(encode(T)).

%%-----------------------------------------------------------------------------
%% Parser (returns {ok, Term, EndPos})
%%-----------------------------------------------------------------------------

value(Bin, Pos, _Depth) when Pos >= byte_size(Bin) ->
    {error, {unexpected_end, Pos}};
value(Bin, Pos, Depth) when Depth > ?MAX_DEPTH ->
    {error, {too_deep, Pos}};
value(Bin, Pos, Depth) ->
    case binary:at(Bin, Pos) of
        $i -> parse_int(Bin, Pos + 1, pos, 0, 0);
        $l -> parse_list(Bin, Pos + 1, Depth, []);
        $d -> parse_dict(Bin, Pos + 1, Depth, #{}, undefined);
        C when C >= $0, C =< $9 -> parse_string(Bin, Pos, 0);
        _ -> {error, {bad_value, Pos}}
    end.

%% Acc is the value accumulated so far from Count digits; it never grows
%% past the digits of a 64-bit integer, so the cost is linear in the input.
parse_int(Bin, Pos, Sign, Acc, Count) ->
    case Pos < byte_size(Bin) of
        false ->
            {error, {unexpected_end, Pos}};
        true ->
            case binary:at(Bin, Pos) of
                $e -> int_value(Sign, Acc, Count, Pos + 1);
                $- when Sign =:= pos, Count =:= 0 ->
                    parse_int(Bin, Pos + 1, neg, 0, 0);
                C when C >= $0, C =< $9 ->
                    case Count =:= 1 andalso Acc =:= 0 of
                        true -> {error, {leading_zero, Pos}};
                        false when Count >= ?MAX_INT_DIGITS ->
                            {error, {integer_overflow, Pos}};
                        false ->
                            parse_int(Bin, Pos + 1, Sign, Acc * 10 + (C - $0), Count + 1)
                    end;
                _ ->
                    {error, {bad_integer, Pos}}
            end
    end.

int_value(_Sign, _Acc, 0, Pos) ->
    {error, {empty_integer, Pos}};
int_value(neg, 0, _Count, Pos) ->
    {error, {negative_zero, Pos}};
int_value(Sign, Acc, _Count, Pos) ->
    {ok, case Sign of neg -> -Acc; pos -> Acc end, Pos}.

parse_string(Bin, Pos, Len) ->
    case Pos < byte_size(Bin) of
        false ->
            {error, {unexpected_end, Pos}};
        true ->
            case binary:at(Bin, Pos) of
                $: ->
                    DataPos = Pos + 1,
                    case byte_size(Bin) - DataPos >= Len of
                        true -> {ok, binary:part(Bin, DataPos, Len), DataPos + Len};
                        false -> {error, {string_overflow, Pos}}
                    end;
                C when C >= $0, C =< $9 ->
                    case Len > byte_size(Bin) of
                        %% no length can exceed the input; refuse before the
                        %% accumulator grows any further
                        true -> {error, {string_overflow, Pos}};
                        false -> parse_string(Bin, Pos + 1, Len * 10 + (C - $0))
                    end;
                _ ->
                    {error, {bad_string, Pos}}
            end
    end.

parse_list(Bin, Pos, Depth, Acc) ->
    case Pos < byte_size(Bin) of
        false ->
            {error, {unexpected_end, Pos}};
        true ->
            case binary:at(Bin, Pos) of
                $e -> {ok, lists:reverse(Acc), Pos + 1};
                _ ->
                    case value(Bin, Pos, Depth + 1) of
                        {ok, Term, Pos1} -> parse_list(Bin, Pos1, Depth, [Term | Acc]);
                        {error, _Reason} = Err -> Err
                    end
            end
    end.

parse_dict(Bin, Pos, Depth, Map, PrevKey) ->
    case Pos < byte_size(Bin) of
        false ->
            {error, {unexpected_end, Pos}};
        true ->
            case binary:at(Bin, Pos) of
                $e -> {ok, Map, Pos + 1};
                _ ->
                    case value(Bin, Pos, Depth + 1) of
                        {ok, Key, Pos1} when is_binary(Key) ->
                            case PrevKey =:= undefined orelse Key > PrevKey of
                                true ->
                                    case value(Bin, Pos1, Depth + 1) of
                                        {ok, Val, Pos2} ->
                                            parse_dict(Bin, Pos2, Depth, maps:put(Key, Val, Map), Key);
                                        {error, _Reason} = Err -> Err
                                    end;
                                false ->
                                    {error, {unsorted_or_duplicate_key, Pos}}
                            end;
                        {ok, _Key, _Pos1} ->
                            {error, {non_string_key, Pos}};
                        {error, _Reason} = Err ->
                            Err
                    end
            end
    end.

rest(Bin, Pos) -> binary:part(Bin, Pos, byte_size(Bin) - Pos).
