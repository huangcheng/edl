%% MSE/PE on a passive peer stream. The handshake uses exact reads and
%% one deadline, including synchronization. Keep RC4 state opaque and
%% never log negotiation input, keys, backend exceptions or stack frames.
-module(edl_bt_obfuscation).
-export([mode/0,connect/4,accept/2,encode/2,decode/2]).

mode() ->
    case application:get_env(edl_engine,encryption,disabled) of
        disabled -> disabled;
        enabled -> enabled;
        _ -> required
    end.

connect(Sock,Hash,Hello,Timeout) ->
    End = erlang:monotonic_time(millisecond)+Timeout,
    try
        X = exchange(Sock),
        {ok,S} = edl_bt_mse:shared(X,read(Sock,96,End)),
        {Out,In} = streams(initiator,S,Hash),
        ok = edl_bt_socket:send(Sock,proposal(S,Hash,Out,padding(),Hello)),
        sync(Sock,crypt(In,<<0:64>>),End),
        <<2:32,Len:16>> = crypt(In,read(Sock,6,End)),
        true = Len =< 512,
        _ = crypt(In,read(Sock,Len,End)),
        {ok,{Out,In}}
    catch _:_ -> {error,negotiation_failed} end.

proposal(S,Hash,Out,Pad,Hello) ->
    {ok,Offer} = edl_bt_mse:offer(2,Pad,Hello),
    ID = edl_bt_mse:mask(S,edl_bt_mse:stream_id(Hash)),
    [edl_bt_mse:marker(S),ID,crypt(Out,Offer)].

accept(Sock,Timeout) ->
    End = erlang:monotonic_time(millisecond)+Timeout,
    try
        Prefix = read(Sock,20,End),
        case {Prefix,mode()} of
            {<<19,"BitTorrent protocol">>,required} -> {error,plaintext};
            {<<19,"BitTorrent protocol">>,_} -> {ok,<<Prefix/binary,(read(Sock,48,End))/binary>>,plain};
            {_,disabled} -> {error,disabled};
            {_,Mode} -> receive_offer(Sock,Prefix,End,Mode)
        end
    catch _:_ -> {error,negotiation_failed} end.

receive_offer(Sock,Prefix,End,Mode) ->
    Y = <<Prefix/binary,(read(Sock,76,End))/binary>>,
    X = exchange(Sock),
    {ok,S} = edl_bt_mse:shared(X,Y),
    sync(Sock,edl_bt_mse:marker(S),End),
    ID = edl_bt_mse:mask(S,read(Sock,20,End)),
    Match = [{{'_','_',bittorrent,'$1'},[],['$1']}],
    Hash = identify(ID,ets:select(edl_downloads,Match,64)),
    {Out,In} = streams(receiver,S,Hash),
    <<0:64,Offer:32,Len:16>> = crypt(In,read(Sock,14,End)),
    true = Len =< 512,
    Method = case Offer of
        _ when Offer band 2 =/= 0 -> 2;
        _ when Offer band 1 =/= 0,Mode =:= enabled -> 1
    end,
    <<_:Len/binary,Size:16>> = crypt(In,read(Sock,Len+2,End)),
    IA = crypt(In,read(Sock,Size,End)),
    {ok,Selection} = edl_bt_mse:select(Method,padding()),
    ok = edl_bt_socket:send(Sock,crypt(Out,Selection)),
    Cipher = case Method of 1 -> plain; 2 -> {Out,In} end,
    Tail = decode(Cipher,read(Sock,max(0,68-Size),End)),
    Hello = <<IA/binary,Tail/binary>>,
    {ok,#{info_hash := Hash},_} = edl_bt_wire:decode_handshake(Hello),
    {ok,Hello,Cipher}.

identify(_, '$end_of_table') -> error(unknown_stream);
identify(ID,{Rows,Next}) ->
    case [H || H <- Rows,byte_size(H)=:=20,crypto:hash_equals(ID,edl_bt_mse:stream_id(H))] of
        [H|_] -> H;
        [] -> identify(ID,ets:select(Next))
    end.

exchange(Sock) ->
    X = crypto:strong_rand_bytes(20),
    {ok,Y} = edl_bt_mse:public(X),
    ok = edl_bt_socket:send(Sock,[Y,padding()]),
    X.

padding() -> crypto:strong_rand_bytes(rand:uniform(513)-1).

streams(Role,S,H) ->
    {Out,In} = edl_bt_mse:keys(Role,S,H),
    {stream(Out),stream(In)}.

stream(Key) ->
    C = crypto:crypto_init(rc4,Key,true),
    _ = crypt(C,<<0:8192>>),
    C.

encode(plain,B) -> B;
encode({Out,_},B) -> crypt(Out,B).

decode(plain,B) -> B;
decode({_,In},B) -> crypt(In,B).

crypt(_,<<>>) -> <<>>;
crypt(C,Data) -> crypto:crypto_update(C,Data).

read(_,0,_) -> <<>>;
read(Sock,N,End) ->
    Remaining = End-erlang:monotonic_time(millisecond),
    true = Remaining > 0,
    {ok,B} = edl_bt_socket:recv(Sock,N,Remaining),
    B.

sync(Sock,Marker,End) ->
    find(Sock,Marker,read(Sock,byte_size(Marker),End),512,End).

find(_,Marker,Marker,_,_) -> ok;
find(_,_,_,0,_) -> error(missing_marker);
find(Sock,Marker,<<_,Rest/binary>>,Budget,End) ->
    find(Sock,Marker,<<Rest/binary,(read(Sock,1,End))/binary>>,Budget-1,End).

-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

%% Digests of the complete step 3 and step 4 messages captured from
%% anacrolix/torrent 717d17b1e791 mse.initerSteps and receiverSteps.
%% Use the same synthetic DH example as edl_bt_mse_tests, PadC/D empty.
reference_transcript_test() ->
    H = <<0:160>>,
    S = <<64:768>>,
    {Out,In} = streams(initiator,S,H),
    Msg = proposal(S,H,Out,<<>>,<<19>>),
    {ok,Choice} = edl_bt_mse:select(2,<<>>),
    Reply = crypt(In,Choice),
    ?assertEqual(57,iolist_size(Msg)),
    ?assertEqual(14,byte_size(Reply)),
    ?assertEqual(<<"b3a1f42751d6f10dd246682ec035ca4cb06f201cbfc54b1e718d26b98be2df03">>,
                 binary:encode_hex(crypto:hash(sha256,Msg),lowercase)),
    ?assertEqual(<<"bc050c2994cf0495c550a0f77d0b0421b6d311699121e47f2ec56a8893e22ac6">>,
                 binary:encode_hex(crypto:hash(sha256,Reply),lowercase)).
-endif.
