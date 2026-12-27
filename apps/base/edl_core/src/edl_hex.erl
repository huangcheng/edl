%% Hex helpers shared by the API and protocol codecs.
-module(edl_hex).

-export([encode/1, decode/1]).

-spec encode(binary()) -> binary().
encode(Bin) ->
    binary:encode_hex(Bin, lowercase).

-spec decode(binary()) -> {ok, binary()} | {error, bad_hex}.
decode(Hex) when is_binary(Hex), byte_size(Hex) rem 2 =:= 0 ->
    try
        {ok, binary:decode_hex(Hex)}
    catch
        _:_ -> {error, bad_hex}
    end;
decode(_) ->
    {error, bad_hex}.
