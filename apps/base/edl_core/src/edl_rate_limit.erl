%% Pure token-bucket rate limiter. Rate is bytes/second; 0 means unlimited.
%% State: unlimited | {Rate, Capacity, Tokens, LastMs}.
-module(edl_rate_limit).

-export([new/1, allow/3]).

-type state() :: unlimited | {pos_integer(), pos_integer(), number(), integer()}.

-spec new(non_neg_integer()) -> state().
new(0) -> unlimited;
new(Rate) when is_integer(Rate), Rate > 0 -> {Rate, Rate * 4, 0, 0};
new(_) -> unlimited.

-spec allow(state(), non_neg_integer(), integer()) -> {boolean(), state()}.
allow(unlimited, _Bytes, _NowMs) ->
    {true, unlimited};
allow({Rate, Capacity, Tokens, Last}, Bytes, NowMs) ->
    Refilled = erlang:min(Capacity, Tokens + (NowMs - Last) * Rate / 1000),
    case Refilled >= Bytes of
        true -> {true, {Rate, Capacity, Refilled - Bytes, NowMs}};
        false -> {false, {Rate, Capacity, Refilled, NowMs}}
    end.
