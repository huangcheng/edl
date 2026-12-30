-module(edl_fleet_egress_tests).
-include_lib("eunit/include/eunit.hrl").

rules_test() ->
    One = #{<<"match">> => #{<<"host_suffix">> => <<"EXAMPLE.org">>},<<"node">> => <<"a">>},
    Two = #{<<"match">> => #{<<"url_prefix">> => <<"https://example.org/files/">>},
            <<"labels">> => #{<<"role">> => <<"reader">>}},
    Three = One#{<<"match">> := #{<<"tracker_host">> => <<"t.example.org">>}},
    {ok,Rules} = edl_fleet_egress:rules([One,Two,Three]),
    ?assertMatch({<<"a">>,#{<<"index">> := 1}},
                 edl_fleet_egress:match(Rules,<<"https://example.org/files/a">>,[])),
    ?assertMatch({_,#{<<"index">> := 1}},edl_fleet_egress:match(Rules,<<"ftp://a.EXAMPLE.org./">>,[])),
    ?assertMatch({_,#{<<"index">> := 2}},edl_fleet_egress:match(tl(Rules),<<"https://example.org/files/a">>,[])),
    ?assertMatch({_,#{<<"index">> := 3}},edl_fleet_egress:match(Rules,<<>>,[<<"udp://t.example.org:5">>])),
    ?assertEqual(none,edl_fleet_egress:match(Rules,<<"https://noexample.org">>,[])),
    ?assertMatch({error,_},edl_fleet_egress:rules([One#{<<"match">> := #{<<"host_suffix">> => <<"x..y">>}}])).

plan_test() ->
    A = binary:copy(<<"a">>,32),
    B = binary:copy(<<"b">>,32),
    N = #{id => B,name => <<"member">>,labels => #{},protocols => [<<"http">>,<<"ftp">>],
          connected => true,drained => false,capacity => 2,tasks => 0},
    E = #{<<"delegate_to">> => B},
    ?assertEqual(local,edl_fleet_egress:plan(B,<<"http">>,E,none,[N])),
    {ok,Proxy} = edl_fleet_egress:plan(A,<<"http">>,E,{A,null},[N]),
    ?assertMatch(#{<<"delegate_mode">> := <<"proxy">>,<<"delegation_rule">> := null},Proxy),
    ?assert(edl_fleet_egress:valid_placement(Proxy)),
    ?assertMatch({ok,#{<<"fetch_back">> := true}},edl_fleet_egress:plan(A,<<"ftp">>,#{},{B,null},[N])),
    [?assertEqual({error,invalid_delegation},edl_fleet_egress:plan(A,<<"ftp">>,Bad,none,[N])) ||
       Bad <- [E#{<<"delegate_labels">> => #{}},E#{<<"delegate_mode">> => <<"proxy">>},
               E#{<<"fetch_back">> => <<"false">>}]].

tunnel_vectors_test() ->
    {ok,T} = edl_fleet_egress:target(<<"https://EXAMPLE.org/file">>),
    ?assertMatch(#{<<"host">> := <<"example.org">>,<<"port">> := 443},T),
    A = binary:copy(<<"a">>,32),
    B = binary:copy(<<"b">>,32),
    Key = edl_fleet_egress:tunnel(A,B,T),
    ?assertNotEqual(Key,edl_fleet_egress:tunnel(B,A,T)),
    ?assertNotEqual(Key,edl_fleet_egress:tunnel(A,B,T#{<<"port">> := 80})),
    ?assertMatch({ok,<<19:16,0:16,_/binary>>},edl_fleet_data_wire:encode(tunnel_open,T)),
    ?assertEqual({ok,<<20:16,0:16,11:32,"{\"ok\":true}">>},
                 edl_fleet_data_wire:encode(tunnel_ready,#{<<"ok">> => true})),
    ?assertMatch({error,_},edl_fleet_data_wire:encode(tunnel_open,T#{<<"port">> := 0})),
    ?assertMatch({error,_},edl_fleet_egress:target(<<"ftp://example.org/file">>)),
    %% An inventory must never be allowed to impersonate a control grant.
    Row = #{<<"alias">> => Key,<<"key">> => Key,<<"complete">> => true},
    ?assertMatch({error,_},edl_fleet_wire:encode(snapshot,#{<<"shared">> => [Row],<<"data_port">> => 1})).
