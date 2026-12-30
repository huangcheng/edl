%% Pure token-bucket rate limiter. Rate is bytes/second; 0 means unlimited.
%%
%% A new bucket starts full and has not yet observed the clock, so the first
%% {@link allow/3} never invents elapsed time: {@link erlang:monotonic_time/1}
%% may be negative or far from zero depending on the platform, and a bucket
%% that assumed `Last = 0` would start with an unbounded token debt there.
%% A clock that moves backwards never yields negative tokens either.
%%
%% State: unlimited | {Rate, Capacity, Tokens, LastMs | undefined}.
-module(edl_rate_limit).


-export([allow/3, paced/2, wait_ms/2, new/1, new/2, refund/3]).

-type state() :: unlimited | {pos_integer(), pos_integer(), number(), integer() | undefined}.
-type limiter() :: state().
-export_type([limiter/0]).

-spec new(non_neg_integer()) -> state().
new(0) -> unlimited;
new(Rate) when is_integer(Rate), Rate > 0 -> {Rate, Rate * 4, Rate * 4, undefined};
new(_) -> unlimited.

%% Like new/1 but with a capacity of at least MinCapacity bytes, so a single
%% request larger than four seconds of rate can still be granted eventually
%% (e.g. a 3-block eD2k upload range at a slow rate).
-spec new(non_neg_integer(), pos_integer()) -> state().
new(Rate, MinCapacity) when is_integer(Rate), Rate > 0, is_integer(MinCapacity), MinCapacity > 0 ->
    Capacity = erlang:max(Rate * 4, MinCapacity),
    {Rate, Capacity, Capacity, undefined};
new(Rate, _MinCapacity) ->
    new(Rate).

-spec allow(state(), non_neg_integer(), integer()) -> {boolean(), state()}.
allow(unlimited, _Bytes, _NowMs) ->
    {true, unlimited};
allow({Rate, Capacity, Tokens, Last}, Bytes, NowMs) ->
    Elapsed = elapsed_ms(Last, NowMs),
    Refilled = erlang:min(Capacity, Tokens + Elapsed * Rate / 1000),
    case Refilled >= Bytes of
        true -> {true, {Rate, Capacity, Refilled - Bytes, NowMs}};
        false -> {false, {Rate, Capacity, Refilled, NowMs}}
    end.

-spec elapsed_ms(integer() | undefined, integer()) -> non_neg_integer().
elapsed_ms(undefined, _NowMs) -> 0;
elapsed_ms(Last, NowMs) when NowMs > Last -> NowMs - Last;
elapsed_ms(_Last, _NowMs) -> 0.

%% Give back bytes that were granted but not used (a request batch that
%% found less work than it asked for); never above the capacity.
-spec refund(limiter(), non_neg_integer(), integer()) -> limiter().
refund(unlimited, _Bytes, _NowMs) -> unlimited;
refund({Rate, Capacity, Tokens, Last}, Bytes, NowMs) ->
    Elapsed = elapsed_ms(Last, NowMs),
    {Rate, Capacity, erlang:min(Capacity, Tokens + Bytes + Elapsed * Rate / 1000), NowMs}.

%% Start BT request pacing with at most one second or one block of credit. A transfer
%% must be able to make progress even at rates below one block/second.
paced(Rate, Block) when Rate > 0, is_integer(Rate) ->
    {Rate,max(Block,Rate),min(Block,Rate),undefined};
paced(_,_) -> unlimited.

%% Delay after a refused allow/3, rounded up to the next millisecond.
wait_ms(unlimited,_) -> 0;
wait_ms({Rate,_,Tokens,_},Bytes) -> max(1,ceil((Bytes-Tokens)*1000/Rate)).
