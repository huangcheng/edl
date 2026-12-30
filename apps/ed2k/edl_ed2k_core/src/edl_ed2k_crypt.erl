%% aMule EncryptedStreamSocket.cpp, Basic Obfuscated Handshake Protocol
%% Client <-> Client. The random part is transmitted verbatim. Both sides
%% derive the streams from the receiving client's 16-byte user hash.
-module(edl_ed2k_crypt).
-include_lib("edl_ed2k_core/include/edl_ed2k_wire.hrl").
-export([challenge/4,udp_key/2,udp_wrap/4,udp_open/2]).
-export([server_public/1,server_keys/2,keys/2,header/2,parse/2,plain/1]).

-define(SYNC,16#835e6fc4).

%% ClientCreditsList.cpp CreateSignature. The recipient's exact public
%% key bytes are signed. Only v2 binds an address and its interpretation.
challenge(Key,C,0,_) -> <<Key/binary,C:32/little>>;
challenge(Key,C,Kind,IP) when Kind=:=10;Kind=:=20;Kind=:=30 ->
    <<Key/binary,C:32/little,IP:32/little,Kind>>.

plain(M) -> M=:=?OP_EDONKEYHEADER orelse M=:=?OP_PACKEDPROT orelse M=:=?OP_EMULEPROT.

keys(<<_:128>>=User,<<_:32>>=Random) ->
    {crypto:hash(md5,[User,<<34>>,Random]),crypto:hash(md5,[User,<<203>>,Random])}.

header(request,Pad) when is_binary(Pad),byte_size(Pad)=<255 ->
    {ok,<<?SYNC:32/little,0,0,(byte_size(Pad)),Pad/binary>>};
header(response,Pad) when is_binary(Pad),byte_size(Pad)=<255 ->
    {ok,<<?SYNC:32/little,0,(byte_size(Pad)),Pad/binary>>};
header(_,_) -> {error,invalid_padding}.

parse(request,<<?SYNC:32/little,0,0,N>>) -> {ok,N};
parse(response,<<?SYNC:32/little,0,N>>) -> {ok,N};
parse(_,_) -> {error,invalid_obfuscation}.

%% EncryptedStreamSocket.cpp dh768_p and ONS_BASIC_SERVER_DHANSWER.
%% Crypto++ encodes each value as exactly 96 unsigned big-endian bytes.
-define(P, 16#F2BF52C55F587ADD5371A936E886EB3C6217A33EC34CB40DC73A41A643AFFCE721FC286366535BDBCE259F2286DA4A91B207CBAA5255D4F61CCEAED45AD5E0747DF7781828105F340F762387F88B289142FB42688F05150F548B5F436AF70DF3).

server_public(<<X:128>>) when X > 1 -> power(2,X).

server_keys(<<Y:768>>,<<X:128>>) when Y>1,Y < ?P-1,X>1 ->
    Shared = power(Y,X),
    {ok,crypto:hash(md5,[Shared,<<34>>]),crypto:hash(md5,[Shared,<<203>>])};
server_keys(_,_) -> {error,invalid_public_value}.

power(Y,X) ->
    N = binary:decode_unsigned(crypto:mod_pow(Y,X,?P)),
    <<N:768>>.

%% aMule CPrefs::GetUDPVerifyKey and EncryptedDatagramSocket.cpp.
%% A Kad firewall test uses the receiver-key variant. UDP starts RC4
%% at byte zero, unlike the TCP negotiation above.
udp_key(<<_:32>>=Secret,{A,B,C,D}) ->
    <<W:32/little,X:32/little,Y:32/little,Z:32/little>> =
        crypto:hash(md5,<<A,B,C,D,Secret/binary>>),
    ((W bxor X bxor Y bxor Z) rem 16#fffffffe)+1.

udp_wrap(Receive,Send,<<R,Salt:2/binary>>,Payload) when Receive>0 ->
    M = case (R band 16#fc) bor 2 of 16#b2 -> 2; Other -> Other end,
    Clear = <<16#395f2ec1:32/little,0,Receive:32/little,Send:32/little,Payload/binary>>,
    <<M,Salt/binary,(udp_cipher(Receive,Salt,Clear))/binary>>.

udp_open(Receive,<<M,Salt:2/binary,Cipher/binary>>) when M band 3=:=2,M=/=16#b2,
                                                     byte_size(Cipher)=<273,Receive>0 ->
    try udp_cipher(Receive,Salt,Cipher) of
        <<16#395f2ec1:32/little,N,_:N/binary,Receive:32/little,_:32,Payload/binary>> ->
            {ok,Payload};
        _ -> error
    catch _:_ -> error end;
udp_open(_,_) -> error.

udp_cipher(Receive,Salt,B) ->
    Key = crypto:hash(md5,<<Receive:32/little,Salt/binary>>),
    crypto:crypto_one_time(rc4,Key,B,true).
