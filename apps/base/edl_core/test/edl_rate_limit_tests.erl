-module(edl_rate_limit_tests).
-include_lib("eunit/include/eunit.hrl").

%% The limiter is pure: every test drives it with an explicit clock.

unlimited_test() ->
    ?assertEqual(unlimited, edl_rate_limit:new(0)),
    ?assertEqual(unlimited, edl_rate_limit:new(-1)),
    ?assertEqual({true, unlimited}, edl_rate_limit:allow(edl_rate_limit:new(0), 1 bsl 40, 0)).

new_bucket_starts_full_test() ->
    %% capacity is four seconds of rate
    {1000, 4000, 4000, undefined} = edl_rate_limit:new(1000),
    ?assertMatch({250, 1000, 1000, undefined}, edl_rate_limit:new(250)),
    %% new/2 raises the capacity to at least the requested minimum
    ?assertMatch({100, 4000, 4000, undefined}, edl_rate_limit:new(100, 4000)),
    ?assertMatch({1000, 4000, 4000, undefined}, edl_rate_limit:new(1000, 4000)),
    ?assertEqual(unlimited, edl_rate_limit:new(0, 4000)),
    %% a request larger than 4 * rate but within the raised capacity is grantable
    {true, _} = edl_rate_limit:allow(edl_rate_limit:new(100, 4000), 4000, 0),
    %% a smaller minimum leaves the default four-second capacity alone, and
    %% the raised capacity is still a ceiling
    ?assertMatch({1000, 4000, 4000, undefined}, edl_rate_limit:new(1000, 500)),
    {false, _} = edl_rate_limit:allow(edl_rate_limit:new(100, 4000), 4001, 0).

first_allow_ignores_the_clock_sign_test() ->
    %% erlang:monotonic_time(millisecond) is negative on some platforms and
    %% positive on others; the first decision must not depend on it
    Negative = erlang:monotonic_time(millisecond),
    ?assert(Negative =/= 0),
    {true, {_, _, Tokens, Negative}} = edl_rate_limit:allow(edl_rate_limit:new(64 * 1024), 16384, Negative),
    ?assert(Tokens > 0),
    {true, _} = edl_rate_limit:allow(edl_rate_limit:new(1000), 4000, 1),
    {true, _} = edl_rate_limit:allow(edl_rate_limit:new(1000), 4000, 5_000_000).

refill_is_rate_times_elapsed_test() ->
    %% tokens are floats (rate * elapsed / 1000); compare numerically
    {true, S1} = edl_rate_limit:allow(edl_rate_limit:new(1000), 4000, 1000),
    ?assert(tokens(S1) == 0),
    {false, S2} = edl_rate_limit:allow(S1, 1, 1000),
    {true, S3} = edl_rate_limit:allow(S2, 500, 1500),
    ?assert(tokens(S3) == 0),
    {true, S4} = edl_rate_limit:allow(S3, 501, 2001),
    ?assert(tokens(S4) == 0).

refill_is_capped_at_capacity_test() ->
    {true, S1} = edl_rate_limit:allow(edl_rate_limit:new(1000), 4000, 0),
    {false, S2} = edl_rate_limit:allow(S1, 4001, 60_000),
    ?assertMatch({1000, 4000, _, 60_000}, S2),
    ?assert(tokens(S2) == 4000).

ask_above_capacity_is_never_granted_test() ->
    %% a single ask larger than the bucket can never be satisfied, whatever
    %% the clock says; callers must ask per block
    {false, _} = edl_rate_limit:allow(edl_rate_limit:new(64 * 1024), 16384 * 32, 0),
    {false, _} = edl_rate_limit:allow(edl_rate_limit:new(64 * 1024), 16384 * 32, 10_000_000).

backward_clock_never_yields_debt_test() ->
    {true, S1} = edl_rate_limit:allow(edl_rate_limit:new(1000), 1000, 5000),
    ?assert(tokens(S1) == 3000),
    {true, S2} = edl_rate_limit:allow(S1, 3000, 4000),
    ?assert(tokens(S2) >= 0),
    {false, S3} = edl_rate_limit:allow(S2, 1, 0),
    ?assert(tokens(S3) >= 0).

tokens({_Rate, _Capacity, Tokens, _Last}) ->
    Tokens.

refund_test() ->
    %% grants that found no work go back, capped at the capacity
    {true, S1} = edl_rate_limit:allow(edl_rate_limit:new(1000), 4000, 1000),
    {1000, 4000, Tokens, _} = edl_rate_limit:refund(S1, 3000, 1000),
    ?assert(Tokens == 3000),
    {1000, 4000, Full, _} = edl_rate_limit:refund(S1, 9000, 1000),
    ?assert(Full == 4000),
    ?assertEqual(unlimited, edl_rate_limit:refund(unlimited, 10, 0)),
    ok.

paced_test() ->
    {false,Cold} = edl_rate_limit:allow(edl_rate_limit:paced(1024,16384),16384,-16000),
    {true,A} = edl_rate_limit:allow(Cold,16384,-1000),
    {false,B} = edl_rate_limit:allow(A,16384,0),
    ?assertEqual(15000,edl_rate_limit:wait_ms(B,16384)),
    ?assertMatch({true,_},edl_rate_limit:allow(B,16384,15000)),
    ?assertEqual(unlimited,edl_rate_limit:paced(0,16384)).
