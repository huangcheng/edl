%% Vuze Message Stream Encryption, handshake steps 1-4. These fixed
%% legacy parameters are for BitTorrent interoperability only. This
%% protocol obfuscates the peer wire and does not authenticate a peer.
-module(edl_bt_mse).
-export([public/1,shared/2,marker/1,stream_id/1,mask/2,keys/3,offer/3,select/2]).

-define(P,16#FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD129024E088A67CC74020BBEA63B139B22514A08798E3404DDEF9519B3CD3A431B302B0A6DF25F14374FE1356D6D51C245E485B576625E7EC6F44C42E9A63A36210000000000090563).

public(<<X:160>>) when X>1 -> power(2,X);
public(_) -> {error,bad_key}.

shared(<<X:160>>,<<Y:768>>) when X>1,Y>1,Y < ?P-1 -> power(Y,X);
shared(_,_) -> {error,bad_key}.

power(Y,X) ->
    case crypto:mod_pow(Y,X,?P) of
        B when is_binary(B) -> {ok,<<(binary:decode_unsigned(B)):768>>};
        _ -> {error,bad_key}
    end.

marker(<<S:96/binary>>) -> crypto:hash(sha,[<<"req1">>,S]).
stream_id(<<H:20/binary>>) -> crypto:hash(sha,[<<"req2">>,H]).
mask(<<S:96/binary>>,<<ID:20/binary>>) -> crypto:exor(ID,crypto:hash(sha,[<<"req3">>,S])).

keys(initiator,<<S:96/binary>>,<<H:20/binary>>) ->
    {crypto:hash(sha,[<<"keyA">>,S,H]),crypto:hash(sha,[<<"keyB">>,S,H])};
keys(receiver,S,H) ->
    {A,B} = keys(initiator,S,H),
    {B,A}.

offer(Method,Pad,Initial) when (Method =:= 2 orelse Method =:= 3),
                                is_binary(Pad),byte_size(Pad)=<512,
                                is_binary(Initial),byte_size(Initial)=<65535 ->
    {ok,<<0:64,Method:32,(byte_size(Pad)):16,Pad/binary,(byte_size(Initial)):16,Initial/binary>>};
offer(_,_,_) -> {error,invalid_offer}.

select(Method,Pad) when (Method =:= 1 orelse Method =:= 2),
                        is_binary(Pad),byte_size(Pad)=<512 ->
    {ok,<<0:64,Method:32,(byte_size(Pad)):16,Pad/binary>>};
select(_,_) -> {error,invalid_selection}.
