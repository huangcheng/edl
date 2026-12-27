%% Lowercase hex helpers (info_hash display / API ids).
-module(edl_hex).

-export([encode/1, decode/1]).

-spec encode(binary()) -> binary().
encode(Bin) ->
    string:lowercase(binary:encode_hex(Bin)).

-spec decode(binary()) -> binary().
decode(Hex) ->
    binary:decode_hex(string:uppercase(Hex)).
