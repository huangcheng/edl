%% BEP 29 v1. The extension length excludes the two linking bytes.
%% Sequence comparisons are valid for windows smaller than 2^15 packets.
-module(edl_bt_utp).
-export([encode/1,decode/1,delta/2,sack/2,selective/2,new/0,ack/5,loss/1,timeout/1]).

encode(#{type := Type,id := Id,ts := TS,delay := Diff,window := Window,
         seq := Seq,ack := Ack} = P) ->
    try
        T = type(Type),
        true = is_integer(T),
        true = lists:all(fun(N) -> is_integer(N) andalso N >= 0 andalso N < 65536 end,[Id,Seq,Ack]),
        true = lists:all(fun(N) -> is_integer(N) andalso N >= 0 andalso N < 4294967296 end,[TS,Diff,Window]),
        {Ext,Extra} = case maps:get(sack,P,<<>>) of
            <<>> -> {0,<<>>};
            B when is_binary(B),byte_size(B) rem 4 =:= 0,byte_size(B) =< 252 ->
                {1,<<0,(byte_size(B)),B/binary>>}
        end,
        Payload = maps:get(data,P,<<>>),
        true = is_binary(Payload) andalso payload(Type,Payload),
        {ok,<<T:4,1:4,Ext,Id:16,TS:32,Diff:32,Window:32,Seq:16,Ack:16,Extra/binary,Payload/binary>>}
    catch error:_ -> {error,invalid_packet} end;
encode(_) -> {error,invalid_packet}.

decode(<<T:4,1:4,Ext,Id:16,TS:32,Diff:32,Window:32,Seq:16,Ack:16,Rest/binary>>)
  when T =< 4, byte_size(Rest) =< 65507-20 ->
    extensions(Ext,Rest,#{type => type(T),id => Id,ts => TS,delay => Diff,window => Window,
                          seq => Seq,ack => Ack,sack => <<>>},16);
decode(_) -> {error,invalid_packet}.

type(0) -> data;
type(1) -> fin;
type(2) -> state;
type(3) -> reset;
type(4) -> syn;
type(data) -> 0;
type(fin) -> 1;
type(state) -> 2;
type(reset) -> 3;
type(syn) -> 4.

payload(data,B) -> byte_size(B)>0;
payload(_,B) -> B =:= <<>>.

extensions(0,B,P,_) ->
    case payload(maps:get(type,P),B) of
        true -> {ok,P#{data => B}};
        false -> {error,invalid_payload}
    end;
extensions(E,<<Next,N,Data:N/binary,Tail/binary>>,P,Left) when Left>0 ->
    case E of
        1 when N>0, N rem 4 =:= 0, map_get(sack,P) =:= <<>> ->
            extensions(Next,Tail,P#{sack := Data},Left-1);
        1 -> {error,invalid_sack};
        _ -> extensions(Next,Tail,P,Left-1)
    end;
extensions(_,_,_,_) -> {error,invalid_extension}.

delta(A,B) -> ((A-B+32768) band 65535)-32768.

sack(Ack,Seqs) ->
    Bits = lists:foldl(fun(S,Acc) ->
        case delta(S,Ack)-2 of
            I when I>=0,I<2016 -> Acc bor (1 bsl I);
            _ -> Acc
        end
    end,0,Seqs),
    case Bits of
        0 -> <<>>;
        _ ->
            N = (byte_size(binary:encode_unsigned(Bits))+3) div 4,
            <<Bits:(32*N)/little>>
    end.

selective(Index,Mask) when Index >= 2, Index-2 < byte_size(Mask)*8 ->
    binary:at(Mask,(Index-2) div 8) band (1 bsl ((Index-2) rem 8)) =/= 0;
selective(_,_) -> false.

%% BEP 29 congestion control. Microsecond delay samples wrap modulo 2^32.
%% Keep one minimum per second over the two-minute base delay interval.
%% A maximum gain of one 1200 byte payload per RTT is a local policy.
new() -> #{cwnd => 1200,rto => 1000,rtt => undefined,variance => 0,base => #{}}.

ack(#{base := B,cwnd := W} = C,Now,Delay,Bytes,Sample) ->
    Sec = Now div 1000,
    Recent = maps:filter(fun(K,_) -> K > Sec-120 end,B),
    Min = earlier(Delay,maps:get(Sec,Recent,Delay)),
    Base = Recent#{Sec => Min},
    Low = lists:foldl(fun earlier/2,Min,maps:values(Base)),
    Queue = (Delay-Low) band 16#ffffffff,
    Gain = 1200 * (100000-Queue) / 100000 * min(1,Bytes/max(1,W)),
    Window = min(1048576,max(0,round(W+Gain))),
    sample(C#{cwnd := Window,base := Base},Sample).

earlier(A,B) when ((A-B) band 16#ffffffff) > 16#7fffffff -> A;
earlier(_,B) -> B.

sample(C,undefined) -> C;
sample(#{rtt := undefined} = C,R) ->
    C#{rtt := R,variance := R/2,rto := max(500,3*R)};
sample(#{rtt := RTT,variance := Var} = C,R) ->
    V = Var+(abs(RTT-R)-Var)/4,
    T = RTT+(R-RTT)/8,
    C#{rtt := T,variance := V,rto := max(500,ceil(T+4*V))}.

loss(#{cwnd := W} = C) -> C#{cwnd := W div 2}.
timeout(#{rto := R} = C) -> C#{cwnd := 150,rto := min(60000,2*R)}.
