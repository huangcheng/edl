%% aMule ClientCreditsList.cpp InitCrypting, CreateSignature and VerifyIdent.
%% This legacy proof scopes queue credits only. It must never authorize
%% API access, fleet membership, file access or transport authentication.
-module(edl_ed2k_ident).
-behaviour(gen_server).
-include_lib("public_key/include/public_key.hrl").
-export([start_link/0,begin_exchange/3,receive_packet/2,credit/2]).
-export([init/1,handle_call/3,handle_cast/2,format_status/1]).

start_link() -> gen_server:start_link({local,?MODULE},?MODULE,[],[]).

init([]) ->
    process_flag(sensitive,true),
    try
        {ok,File} = application:get_env(edl_ed2k,secure_ident_file),
        {ok,F} = file:open(File,[read,raw,binary]),
        {ok,Encoded} = try file:read(F,4097) after file:close(F) end,
        true = byte_size(Encoded)=<4096,
        Key = public_key:der_decode('PrivateKeyInfo',base64:decode(Encoded)),
        #'RSAPrivateKey'{modulus = N,publicExponent = E} = Key,
        Pub = #'RSAPublicKey'{modulus = N,publicExponent = E},
        {_,Wire,_} = public_key:pem_entry_encode('SubjectPublicKeyInfo',Pub),
        Pub = decode(Wire),
        Check = crypto:strong_rand_bytes(32),
        true = public_key:verify(Check,sha,public_key:sign(Check,sha,Key),Pub),
        {ok,{Wire,Key}}
    catch _:_ -> {stop,invalid_ed2k_identity} end.

format_status(Status) -> maps:without([state,message,log,reason],Status).

decode(B) when byte_size(B)>0,byte_size(B)=<80 ->
    #'RSAPublicKey'{modulus = N, publicExponent = E} = P =
        public_key:pem_entry_decode({'SubjectPublicKeyInfo',B,not_encrypted}),
    true = N >= 1 bsl 383 andalso E>=3 andalso E band 1=:=1 andalso E=<16#ffffffff,
    {_,B,_} = public_key:pem_entry_encode('SubjectPublicKeyInfo',P),
    P.

handle_call(public,_,{Wire,_}=S) -> {reply,Wire,S};
handle_call({sign,Remote,C,Kind,IP},_,{_,Key}=S) ->
    Result = try
        _ = decode(Remote),
        Data = edl_ed2k_crypt:challenge(Remote,C,Kind,IP),
        {signature,public_key:sign(Data,sha,Key),Kind}
    catch _:_ -> error end,
    {reply,Result,S};
handle_call(_,_,S) -> {reply,error,S}.
handle_cast(_,S) -> {noreply,S}.

%% The peer owns both challenge directions. Neither is reusable. The
%% signing worker is shared, so bound the wait and its admission queue.
call(Msg) ->
    Pid = whereis(?MODULE),
    {message_queue_len,N} = process_info(Pid,message_queue_len),
    true = N<64,
    gen_server:call(Pid,Msg,2000).

begin_exchange(Versions,Local,Peer) ->
    try
        Wire = call(public),
        <<C:32>> = crypto:strong_rand_bytes(4),
        Challenge = max(1,C),
        {#{local => Local,peer => Peer,versions => Versions,wire => Wire,
           challenge => Challenge},[{sec_ident,2,Challenge}]}
    catch _:_ -> {failed,[]} end.

receive_packet(_,S) when not is_map(S) -> {S,[]};
receive_packet(Msg,S) ->
    try step(Msg,S) catch _:_ -> {failed,[]} end.

step({sec_ident,0,_},S) -> {S,[]};
step({sec_ident,Request,C},#{wire := Wire}=S) when not is_map_key(request,S) ->
    Prefix = case Request of 2 -> [{public_key,Wire}]; 1 -> [] end,
    respond(S#{request => C},Prefix);
step({public_key,B},S) when not is_map_key(remote,S) ->
    _ = decode(B),
    respond(S#{remote => B},[]);
step({signature,Sig,Kind},#{challenge := C,remote := B,wire := Wire,
                           peer := Peer,local := Local,versions := Versions}=S) when is_integer(C) ->
    IP = case Kind of
        0 when Versions band 1 =/= 0 -> 0;
        10 when Versions band 2 =/= 0 -> Local;
        20 when Versions band 2 =/= 0 -> Peer;
        30 when Versions band 2 =/= 0 -> 0
    end,
    Data = edl_ed2k_crypt:challenge(Wire,C,Kind,IP),
    true = public_key:verify(Data,sha,Sig,decode(B)),
    {S#{challenge := verified},[]};
step(_,S) -> {S,[]}.

respond(#{remote := B,request := C,versions := V,local := IP,peer := Peer}=S,Prefix)
  when is_integer(C) ->
    {Kind,Addr} = if V band 1 =/= 0 -> {0,0};
                     IP>=16#01000000 -> {20,IP};
                     true -> {10,Peer} end,
    {signature,_,_} = Signature = call({sign,B,C,Kind,Addr}),
    {S#{request := signed},Prefix++[Signature]};
respond(S,Prefix) -> {S,Prefix}.

%% A new key always starts with neutral credit. Signed identities have a
%% separate 32-byte ledger namespace, even if the peer reuses a user hash.
credit(#{challenge := verified,remote := Key},<<_:128>>=Id) when Id=/= <<0:128>> ->
    crypto:hash(sha256,[Id,Key]);
credit(_,_) -> undefined.
