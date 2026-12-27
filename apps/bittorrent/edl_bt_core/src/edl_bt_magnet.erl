%% Magnet URI parsing (v1 info_hash only; v2/base32 xt is rejected).
%% Metadata exchange (BEP-9) is a later milestone, so magnets alone
%% cannot start a download yet -- the engine accepts them only together
%% with explicit seed peers for testing.
-module(edl_bt_magnet).

-export([parse/1]).

-spec parse(binary()) -> {ok, map()} | {error, term()}.
parse(<<"magnet:?", Query/binary>>) ->
    KVs = [kv(P) || P <- binary:split(Query, <<"&">>, [global]), P =/= <<>>],
    case xt_info_hash(first(<<"xt">>, KVs)) of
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

xt_info_hash(undefined) ->
    {error, {missing_param, <<"xt">>}};
xt_info_hash(Xt) ->
    case binary:split(Xt, <<":">>, [global]) of
        [<<"urn">>, <<"btih">>, Id] ->
            case byte_size(Id) of
                40 ->
                    try
                        {ok, edl_hex:decode(Id)}
                    catch
                        _:_ -> {error, {bad_btih_hex, Id}}
                    end;
                32 ->
                    %% 32-char base32 = BitTorrent v2 info hash (BEP-52)
                    {error, {unsupported_v2_magnet, Id}};
                _ ->
                    {error, {bad_btih, Id}}
            end;
        _ ->
            {error, {unsupported_xt, Xt}}
    end.
