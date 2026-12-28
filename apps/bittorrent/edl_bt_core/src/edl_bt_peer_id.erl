%% Peer ID encoding following the BEP-20 naming convention:
%% -ED0001- followed by 12 alphanumeric characters derived from 12 random
%% bytes. The codec is pure: entropy is supplied by the caller (the engine
%% session), so the encoding has a golden vector.
-module(edl_bt_peer_id).

-export([encode/1]).

-define(PREFIX, <<"-ED0001-">>).

-spec encode(binary()) -> binary().
encode(Random) when byte_size(Random) =:= 12 ->
    <<?PREFIX/binary, (base62(Random))/binary>>.

base62(Bin) ->
    << <<(char(B rem 62))>> || <<B:8>> <= Bin >>.

char(N) when N < 26 -> $A + N;
char(N) when N < 52 -> $a + N - 26;
char(N) -> $0 + N - 52.
