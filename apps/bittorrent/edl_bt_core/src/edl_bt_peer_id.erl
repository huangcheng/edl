%% Peer ID generation following the BEP-20 naming convention:
%% -ED0001- followed by 12 random alphanumeric characters.
-module(edl_bt_peer_id).

-export([generate/0]).

-define(PREFIX, <<"-ED0001-">>).

-spec generate() -> binary().
generate() ->
    <<?PREFIX/binary, (base62(crypto:strong_rand_bytes(12)))/binary>>.

base62(Bin) ->
    << <<(char(B rem 62))>> || <<B:8>> <= Bin >>.

char(N) when N < 26 -> $A + N;
char(N) when N < 52 -> $a + N - 26;
char(N) -> $0 + N - 52.
