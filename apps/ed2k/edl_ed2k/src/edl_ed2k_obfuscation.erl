%% Negotiation precedes the first eDonkey frame. The socket owner keeps
%% a single deadline for all exact reads and never retries failed crypt
%% negotiation over plaintext. This hides framing, not peer identity.
-module(edl_ed2k_obfuscation).
-export([server/3,enabled/0,negotiate/4,send/2,receive_data/2]).

enabled() -> application:get_env(edl_ed2k,obfuscation,false)=:=true.

negotiate(Direction,Sock,User,Timeout) ->
    try
        Deadline = erlang:monotonic_time(millisecond)+Timeout,
        case enabled() andalso is_binary(User) andalso byte_size(User)=:=16 andalso User=/= <<0:128>> of
            true -> handshake(Direction,Sock,User,Deadline);
            false -> {ok,plain,<<>>}
        end
    catch _:_ -> {error,obfuscation_failed} end.

handshake(inbound,S,User,End) ->
    <<M>> = read(S,1,End),
    case edl_ed2k_crypt:plain(M) of
        true -> {ok,plain,<<M>>};
        false ->
            {In,Out} = streams(User,read(S,4,End)),
            consume(S,In,request,7,End),
            ok = gen_tcp:send(S,header(Out,response)),
            {ok,{Out,In},<<>>}
    end;
handshake(outbound,S,User,End) ->
    Random = crypto:strong_rand_bytes(4),
    {Out,In} = streams(User,Random),
    ok = gen_tcp:send(S,[marker(),Random,header(Out,request)]),
    consume(S,In,response,6,End),
    {ok,{Out,In},<<>>}.

marker() ->
    <<M>> = crypto:strong_rand_bytes(1),
    case edl_ed2k_crypt:plain(M) of true -> marker(); false -> M end.

header(Out,Kind) ->
    Pad = crypto:strong_rand_bytes(rand:uniform(16)-1),
    {ok,B} = edl_ed2k_crypt:header(Kind,Pad),
    crypto:crypto_update(Out,B).

consume(S,In,Kind,Len,End) ->
    {ok,N} = edl_ed2k_crypt:parse(Kind,crypto:crypto_update(In,read(S,Len,End))),
    case N of 0 -> ok; _ -> crypto:crypto_update(In,read(S,N,End)) end.

read(S,N,End) ->
    Left = End-erlang:monotonic_time(millisecond),
    true = Left>0,
    {ok,B} = gen_tcp:recv(S,N,Left),
    B.

streams(User,R) ->
    {A,B} = edl_ed2k_crypt:keys(User,R),
    {stream(A),stream(B)}.

stream(K) ->
    C = crypto:crypto_init(rc4,K,true),
    _ = crypto:crypto_update(C,<<0:8192>>),
    C.

send(plain,B) -> B;
send({C,_},B) -> crypto:crypto_update(C,B).

receive_data(plain,B) -> B;
receive_data({_,C},B) -> crypto:crypto_update(C,B).

%% Server ports use a different preamble, including an explicit
%% unencrypted padding length. Send the response with the login packet.
server(false,_,_) -> {ok,plain,<<>>};
server(true,S,Timeout) ->
    try
        Deadline = erlang:monotonic_time(millisecond)+Timeout,
        X = crypto:strong_rand_bytes(16),
        Pad = crypto:strong_rand_bytes(rand:uniform(16)-1),
        ok = gen_tcp:send(S,[marker(),edl_ed2k_crypt:server_public(X),byte_size(Pad),Pad]),
        {ok,A,B} = edl_ed2k_crypt:server_keys(read(S,96,Deadline),X),
        Out = stream(A),
        In = stream(B),
        consume(S,In,request,7,Deadline),
        {ok,{Out,In},header(Out,response)}
    catch _:_ -> {error,obfuscation_failed} end.
