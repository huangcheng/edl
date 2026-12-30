%% Magnet URI parsing (BEP-9 and BEP-52): xt
%% info hash, dn name, repeated tr trackers and x.pe explicit peer
%% addresses. The metadata itself arrives over BEP-9 once peers are
%% connected.
-module(edl_bt_magnet).

-export([parse/1]).

-spec parse(binary()) -> {ok, map()} | {error, term()}.
parse(<<"magnet:?", Query/binary>>) ->
    KVs = [kv(P) || P <- binary:split(Query, <<"&">>, [global]), P =/= <<>>],
    Xts = [V || {<<"xt">>, V} <- KVs],
    V2s = [H || <<"urn:btmh:1220", Hex:64/binary>> <- Xts, {ok, H} <- [edl_hex:decode(Hex)]],
    Topics = case {xt_info_hash(Xts), V2s} of
                 {{ok, H1}, [H2 | _]} -> #{info_hash => H1, info_hash_v2 => H2, hybrid => true};
                 {{ok, H1}, []} -> #{info_hash => H1};
                 {_, [H2 | _]} -> #{info_hash => edl_bt_v2_hash:truncate(H2),
                                     info_hash_v2 => H2, hybrid => false};
                 {Error, []} -> Error
             end,
    case Topics of
        #{} ->
            {ok, Topics#{
                name => first(<<"dn">>, KVs),
                web_seeds => edl_bt_web_seed:parse(#{<<"url-list">> =>
                                    [V || {<<"ws">>,V} <- KVs]}),
                trackers => [V || {<<"tr">>, V} <- KVs],
                %% x.pe addresses that do not parse are skipped, not fatal
                peers => [P || {ok, P} <- [peer(V) || {<<"x.pe">>, V} <- KVs]]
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

%% "host:port" or "[ipv6]:port" (BEP-9 magnet peer addresses)
peer(Spec) ->
    case uri_string:parse(<<"//", Spec/binary>>) of
        #{host := Host, port := Port} when is_integer(Port), Port > 0, Port =< 65535 ->
            Host1 = binary:replace(Host, <<"[">>, <<>>, [global]),
            Host2 = binary:replace(Host1, <<"]">>, <<>>, [global]),
            case inet:parse_address(binary_to_list(Host2)) of
                {ok, Addr} -> {ok, {Addr, Port}};
                _ -> error
            end;
        _ ->
            error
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
