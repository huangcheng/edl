%% Magnet URI parsing (v1 info_hash only; v2/btmh xt is rejected).
%% Metadata exchange (BEP-9) is a later milestone: the codec is complete
%% and tested, but nothing wires it into the engine yet, and the API
%% rejects magnet links until then.
-module(edl_bt_magnet).

-export([parse/1]).

-spec parse(binary()) -> {ok, map()} | {error, term()}.
parse(<<"magnet:?", Query/binary>>) ->
    KVs = [kv(P) || P <- binary:split(Query, <<"&">>, [global]), P =/= <<>>],
    Xts = [V || {<<"xt">>, V} <- KVs],
    case xt_info_hash(Xts) of
        {ok, InfoHash} ->
            {ok, #{
                info_hash => InfoHash,
                name => first(<<"dn">>, KVs),
                trackers => [V || {<<"tr">>, V} <- KVs]
            }};
        {error, _Reason} = Err ->
            Err
    end;
parse(_) ->
    {error, not_a_magnet}.

kv(Pair) ->
    case binary:split(Pair, <<"=">>) of
        [K, V] -> {percent_decode(K), percent_decode(V)};
        [K] -> {percent_decode(K), <<>>}
    end.

first(Key, KVs) ->
    case lists:keyfind(Key, 1, KVs) of
        {Key, V} -> V;
        false -> undefined
    end.

percent_decode(Bin) ->
    try
        uri_string:percent_decode(Bin)
    catch
        _:_ -> Bin
    end.

%% A magnet may carry several xt values (hybrid magnets have both btih and
%% btmh); use the first one that resolves to a supported v1 info hash.
xt_info_hash([]) ->
    {error, {missing_param, <<"xt">>}};
xt_info_hash([Xt | Rest]) ->
    case xt_value(Xt) of
        {ok, InfoHash} -> {ok, InfoHash};
        {error, _} = Err ->
            case Rest of
                [] -> Err;
                _ -> xt_info_hash(Rest)
            end
    end.

xt_value(Xt) ->
    case binary:split(Xt, <<":">>, [global]) of
        [<<"urn">>, <<"btih">>, Id] ->
            case byte_size(Id) of
                40 ->
                    case edl_hex:decode(Id) of
                        {ok, InfoHash} -> {ok, InfoHash};
                        error -> {error, {bad_btih_hex, Id}}
                    end;
                32 ->
                    %% 32-char base32 is the v1 btih encoding (BEP-9 magnet).
                    case base32_decode(Id) of
                        {ok, InfoHash} -> {ok, InfoHash};
                        error -> {error, {bad_btih_base32, Id}}
                    end;
                _ ->
                    {error, {bad_btih, Id}}
            end;
        _ ->
            {error, {unsupported_xt, Xt}}
    end.

%% RFC 4648 base32 without padding (the magnet form is exactly 32 chars,
%% decoding to the 20-byte v1 info_hash; anything else is refused).
base32_decode(Bin) ->
    case byte_size(Bin) rem 8 =:= 0 andalso byte_size(Bin) > 0 of
        true ->
            try
                Bits = << <<(b32_val(C)):5>> || <<C:8>> <= Bin >>,
                ByteCount = bit_size(Bits) div 8,
                <<Out:ByteCount/binary, _Pad/bits>> = Bits,
                case byte_size(Out) of
                    20 -> {ok, Out};
                    _ -> error
                end
            catch
                _:_ -> error
            end;
        false ->
            error
    end.

b32_val(C) when C >= $A, C =< $Z -> C - $A;
b32_val(C) when C >= $a, C =< $z -> C - $a;
b32_val(C) when C >= $2, C =< $7 -> 26 + C - $2;
b32_val(_) -> erlang:error(bad_base32).
