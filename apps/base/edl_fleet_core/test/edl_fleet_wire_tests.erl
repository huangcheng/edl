-module(edl_fleet_wire_tests).
-include_lib("eunit/include/eunit.hrl").

vector_test() ->
    Ping = <<4:16,0:16,0:32>>,
    ?assertEqual({ok,Ping},edl_fleet_wire:encode(ping,empty)),
    ?assertEqual({ok,ping,empty,Ping},edl_fleet_wire:decode(<<Ping/binary,Ping/binary>>)),
    ?assertEqual({ok,<<12:16,0:16,2:32,"[]">>},edl_fleet_wire:encode(task_list,[])),
    ?assertEqual(more,edl_fleet_wire:decode(<<12:16,0:16,2:32,"[">>)),
    ?assertEqual({error,invalid_payload},edl_fleet_wire:decode(<<12:16,0:16,2:32,"xx">>)),
    ?assertEqual({error,bad_header},edl_fleet_wire:decode(<<1:16,0:16,65537:32>>)),
    ?assertEqual({error,bad_header},edl_fleet_wire:decode(<<4:16,1:16,0:32>>)),
    ?assertEqual({error,unknown_frame},edl_fleet_wire:decode(<<99:16,0:48>>)),
    ?assertEqual({error,invalid_hello},edl_fleet_wire:hello(#{})),
    ?assertNot(edl_fleet_wire:labels(#{<<"invalid">> => <<0>>})).

native_frame_test() ->
    Frame = <<12:16,1:16,2:32,131,106>>,
    ?assertEqual({ok,Frame},edl_fleet_wire:encode(task_list,[],etf)),
    ?assertEqual({error,bad_header},edl_fleet_wire:decode(Frame)),
    ?assertEqual(more,edl_fleet_wire:decode(<<12:16,1:16,2:32,131>>,etf)),
    ?assertEqual({ok,task_list,[],Frame},edl_fleet_wire:decode(<<Frame/binary,Frame/binary>>,etf)),
    ?assertEqual({ok,ping,empty,<<>>},edl_fleet_wire:decode(<<4:16,0:48>>,etf)),
    R = binary:copy(<<"b">>,32),
    Data = #{<<"ref">> => R,<<"result">> => #{<<"items">> =>
        [true,false,null,1.25,-31,257,1 bsl 63,-(1 bsl 45),[0,1,2],[],<<"data">>]}},
    {ok,<<9:16,1:16,Size:32,Body:Size/binary>> = B} = edl_fleet_wire:encode(op_reply,Data,etf),
    ?assertEqual(term_to_binary(Data,[{minor_version,2}]),Body),
    ?assertEqual({ok,op_reply,Data,<<>>},edl_fleet_wire:decode(B,etf)),
    Mixed = #{<<"ref">> => R,<<"result">> => #{enum => paused,items => [true,null]}},
    {ok,Native} = edl_fleet_wire:encode(op_reply,Mixed,etf),
    {ok,JSON} = edl_fleet_wire:encode(op_reply,Mixed),
    ?assertEqual(edl_fleet_wire:decode(JSON),edl_fleet_wire:decode(Native,etf)),
    Large = #{<<"ref">> => R,<<"result">> => #{items => lists:duplicate(15000,<<"a">>)}},
    {ok,<<9:16,0:16,_/binary>> = Fallback} = edl_fleet_wire:encode(op_reply,Large,etf),
    ?assertEqual(edl_fleet_wire:decode(Fallback),edl_fleet_wire:decode(Fallback,etf)).

native_invalid_test() ->
    Deep = lists:foldl(fun(_,A) -> [A] end,[],lists:seq(1,28)),
    Bad = [<<131,106,106>>,<<131,80,16#FFFFFFFF:32>>,<<131,108,16#FFFFFFFF:32>>,
           <<131,119,1,"x">>,<<131,109,1:32,255>>,<<131,108,0:32,97,0>>,
           <<131,116,2:32,109,1:32,"a",106,109,1:32,"a",106>>],
    %% Put disallowed terms inside a structurally valid reply as well.
    Reject = fun(Body) ->
        F = <<9:16,1:16,(byte_size(Body)):32,Body/binary>>,
        ?assertEqual({error,invalid_payload},edl_fleet_wire:decode(F,etf))
    end,
    lists:foreach(Reject,Bad),
    lists:foreach(fun(V) ->
        Reject(term_to_binary(#{<<"ref">> => binary:copy(<<"b">>,32),
                                <<"result">> => #{<<"v">> => V}},[{minor_version,2}]))
    end,[self(),make_ref(),fun erlang:length/1,{a,b},unexpected,Deep,1 bsl 65,<<255>>]).

web_seed_count_test() ->
    Row = #{<<"id">> => binary:copy(<<"a">>,40),<<"state">> => <<"downloading">>,
            <<"protocol">> => <<"bittorrent">>,<<"web_seed_count">> => 64},
    {ok,B} = edl_fleet_wire:encode(snapshot,Row,etf),
    ?assertEqual({ok,snapshot,Row,<<>>},edl_fleet_wire:decode(B,etf)),
    [?assertNot(edl_fleet_wire:summary(Row#{<<"web_seed_count">> => N})) || N <- [-1,65,false,<<"1">>]].

peer_discovery_test() ->
    Id = binary:copy(<<"a">>,40),
    Base = #{<<"ref">> => binary:copy(<<"b">>,32),<<"action">> => <<"peer_details">>},
    Args = #{<<"id">> => Id,<<"discovery">> => true},
    M = Base#{<<"args">> => Args},
    {ok,<<8:16,0:16,N:32,Data:N/binary>> = Frame} = edl_fleet_wire:encode(op,M),
    ?assertEqual(M,json:decode(Data)),
    ?assertEqual({ok,op,M,<<>>},edl_fleet_wire:decode(Frame)),
    ?assertMatch({ok,_},edl_fleet_wire:encode(op,Base#{<<"args">> => #{<<"id">> => Id}})),
    Counts = M#{<<"args">> := Args#{<<"failure_counts">> => true}},
    {ok,Wire} = edl_fleet_wire:encode(op,Counts),
    ?assertEqual({ok,op,Counts,<<>>},edl_fleet_wire:decode(Wire)),
    [?assertEqual({error,invalid_payload},edl_fleet_wire:encode(op,M#{<<"args">> := Bad})) ||
        Bad <- [Args#{<<"discovery">> := 1},Args#{<<"failure_counts">> => false},
                Args#{<<"other">> => true}]].

placement_test() ->
    P = <<"http">>,
    A = #{id => <<"a">>,name => <<"first">>,tasks => 2,capacity => 4,connected => true,
          drained => false,protocols => [P],labels => #{<<"role">> => <<"mirror">>}},
    B = A#{id := <<"b">>,name := <<"second">>,capacity := 8},
    ?assertEqual({ok,B},edl_fleet_wire:select(#{},P,[A,B])),
    ?assertEqual({ok,A},edl_fleet_wire:select(#{},P,[B#{tasks := 4},A])),
    ?assertEqual({ok,A},edl_fleet_wire:select(<<"first">>,P,[A,B])),
    ?assertEqual({error,node_drained},edl_fleet_wire:select(<<"a">>,P,[A#{drained := true}])),
    ?assertEqual({error,no_node_match},edl_fleet_wire:select(#{<<"role">> => <<"other">>},P,[A,B])),
    ?assertEqual({error,node_not_found},edl_fleet_wire:select(<<"absent">>,P,[A,B])).

rpc_test() ->
    Ref = binary:copy(<<"a">>,32),
    Request = #{<<"ref">> => Ref,<<"action">> => <<"fs_list">>,<<"args">> => #{}},
    {ok,<<8:16,0:16,N:32,Payload:N/binary>> = Frame} = edl_fleet_wire:encode(op,Request),
    Args = #{<<"path">> => <<"/">>,<<"name">> => <<"folder">>},
    Create = Request#{<<"action">> := <<"mkdir">>,<<"args">> := Args},
    {ok,<<8:16,0:16,_:32,_/binary>> = Mkdir} = edl_fleet_wire:encode(op,Create),
    ?assertEqual({ok,op,Create,<<>>},edl_fleet_wire:decode(Mkdir)),
    ?assertEqual({error,invalid_payload},edl_fleet_wire:encode(op,Create#{<<"args">> := Args#{<<"name">> := <<>>}})),
    Choose = Request#{<<"action">> := <<"choose_folder">>},
    {ok,<<8:16,0:16,_:32,_/binary>> = Picker} = edl_fleet_wire:encode(op,Choose),
    ?assertEqual({ok,op,Choose,<<>>},edl_fleet_wire:decode(Picker)),
    ?assertEqual({error,invalid_payload},edl_fleet_wire:encode(op,Choose#{<<"args">> := #{<<"path">> => <<"x">>}})),
    Delete = Request#{<<"action">> := <<"remove_files">>,<<"args">> := #{<<"id">> => Ref}},
    {ok,<<8:16,0:16,L:32,Data:L/binary>> = Removal} = edl_fleet_wire:encode(op,Delete),
    ?assertEqual(Delete,json:decode(Data)),
    ?assertEqual({ok,op,Delete,<<>>},edl_fleet_wire:decode(Removal)),
    ?assertEqual({error,invalid_payload},edl_fleet_wire:encode(op,Delete#{<<"args">> :=
                      #{<<"id">> => Ref,<<"path">> => <<"other">>}})),
    ?assertEqual(Request,json:decode(Payload)),
    ?assertEqual({ok,op,Request,<<>>},edl_fleet_wire:decode(Frame)),
    ?assertEqual({error,invalid_payload},edl_fleet_wire:encode(op,Request#{<<"action">> := <<"invalid">>})),
    ?assertEqual({error,invalid_payload},edl_fleet_wire:encode(op_reply,#{<<"ref">> => Ref,
                       <<"result">> => #{},<<"error">> => <<"invalid">>})),
    ?assertEqual({error,invalid_payload},edl_fleet_wire:encode(snapshot,#{<<"id">> => Ref})).

reconcile_vector_test() ->
    Id = binary:copy(<<"c">>,40),
    Snapshot = #{<<"id">> => Id,<<"protocol">> => <<"http">>,<<"dir">> => <<"downloads">>,
                 <<"state">> => <<"downloading">>,<<"downloaded">> => 23},
    Hash = <<"ec21dead0efc83ce244aeee5dd9612d41720f4cbc73761fd6f326dd4aefec3da">>,
    ?assertEqual(Hash,edl_fleet_wire:spec_digest(Snapshot)),
    ?assertEqual(Hash,edl_fleet_wire:spec_digest(Snapshot#{<<"downloaded">> := 999})),
    ?assertNotEqual(Hash,edl_fleet_wire:spec_digest(Snapshot#{<<"dir">> := <<"other">>})),
    Row = #{<<"id">> => Id,<<"spec_digest">> => Hash,<<"state">> => <<"downloading">>,<<"bytes">> => 23},
    {ok,Packet} = edl_fleet_wire:encode(task_list,[Row]),
    ?assertEqual({ok,task_list,[Row],<<>>},edl_fleet_wire:decode(Packet)),
    [begin
         ?assertEqual({error,invalid_payload},edl_fleet_wire:encode(task_list,Rows))
     end || Rows <- [[Row,Row],[Row#{<<"bytes">> := -1}],[Row#{<<"state">> := <<"unknown">>}],
                     [Row#{<<"spec_digest">> := <<"short">>}]]],
    ?assert(edl_fleet_wire:summary(Snapshot)),
    Waiting = Snapshot#{<<"http_issue">> => <<"429">>,<<"retry_attempt">> => 1,
                         <<"retry_delay">> => 30,<<"active_requests">> => 0,<<"connection_limit">> => 8},
    ?assert(edl_fleet_wire:summary(Waiting)),
    ?assertNot(edl_fleet_wire:summary(Waiting#{<<"http_issue">> := <<"raw message">>})),
    ?assertNot(edl_fleet_wire:summary(Waiting#{<<"retry_delay">> := -1})),
    ?assertNot(edl_fleet_wire:summary(Waiting#{<<"connection_limit">> := 17})),
    ?assertNot(edl_fleet_wire:summary(Snapshot#{<<"node">> => Id})),
    ?assertNot(edl_fleet_wire:summary(Snapshot#{<<"downloaded">> := <<"bad">>})).

directory_vectors_test() ->
    Ref = binary:copy(<<"a">>,32),
    Pin = binary:copy(<<"b">>,64),
    K = <<"sha256:",Pin/binary>>,
    Row = #{<<"alias">> => K,<<"key">> => K,<<"complete">> => true},
    Snapshot = #{<<"shared">> => [Row],<<"data_port">> => 1},
    Request = #{<<"ref">> => Ref,<<"alias">> => K},
    Node = #{<<"node_id">> => Ref,<<"address">> => <<"::1">>,<<"port">> => 2,<<"pin">> => Pin},
    Result = #{<<"ref">> => Ref,<<"key">> => K,<<"nodes">> => [Node]},
    Auth = Request#{<<"peer">> => Ref,<<"pin">> => Pin,<<"key">> => K,<<"purpose">> => <<"share">>},
    lists:foreach(fun({Type,Code,M}) ->
        {ok,<<Code:16,0:16,N:32,Body:N/binary>> = Frame} = edl_fleet_wire:encode(Type,M),
        ?assertEqual(M,json:decode(Body)),
        ?assertEqual({ok,Type,M,<<>>},edl_fleet_wire:decode(Frame))
    end,[{snapshot,10,Snapshot},{peers,15,Request},{peers,15,Result},{authorize,16,Auth},
         {authorize,16,#{<<"ref">> => Ref,<<"result">> => <<"denied">>}}]),
    [?assertEqual({error,invalid_payload},edl_fleet_wire:encode(T,M)) || {T,M} <-
        [{snapshot,Snapshot#{<<"shared">> := [Row,Row]}},
         {snapshot,Snapshot#{<<"data_port">> := 0}},
         {peers,Result#{<<"nodes">> := [Node#{<<"address">> := <<"invalid">>}]}},
         {authorize,Auth#{<<"pin">> := Ref}},{authorize,Auth#{<<"purpose">> := <<"unknown">>}}]].

relay_wire_test() ->
    A = binary:copy(<<"a">>,32),
    B = binary:copy(<<"b">>,32),
    Key = <<"bt:",(binary:copy(<<"c">>,40))/binary>>,
    Open = #{<<"node">> => A,<<"peer">> => B,<<"key">> => Key,<<"ref">> => A},
    {ok,<<24:16,0:16,_/binary>> = Start} = edl_fleet_wire:encode(relay_open,Open),
    ?assertEqual({ok,relay_open,Open,<<>>},edl_fleet_wire:decode(Start)),
    ?assertEqual({error,invalid_payload},edl_fleet_wire:encode(relay_open,Open#{<<"peer">> := A})),
    ?assertEqual({error,invalid_payload},edl_fleet_wire:encode(relay_open,Open#{<<"key">> := A})),
    Root = <<"ed2k:",B/binary>>,
    Swarm = Open#{<<"key">> := Root},
    {ok,<<24:16,0:16,_/binary>> = Request} = edl_fleet_wire:encode(relay_open,Swarm),
    ?assertEqual({ok,relay_open,Swarm,<<>>},edl_fleet_wire:decode(Request)),
    ?assertNot(edl_fleet_wire:artifact(<<Root/binary,"0">>)),
    Ready = #{<<"ref">> => A,<<"node">> => B},
    {ok,<<25:16,0:16,_/binary>> = Frame} = edl_fleet_wire:encode(relay_ready,Ready),
    ?assertEqual({ok,relay_ready,Ready,<<>>},edl_fleet_wire:decode(Frame)),
    Hello = #{<<"proto">> => 1,<<"node_id">> => A,<<"key">> => Key},
    ?assertMatch({ok,<<18:16,0:16,_/binary>>},edl_fleet_data_wire:encode(data_hello,Hello)).

ed2k_controls_test() ->
    Id = binary:copy(<<"a">>,32),
    Peer = [list_to_binary(inet:ntoa({127,0,0,1})),4662],
    Args = #{<<"id">> => Id,<<"peers">> => [Peer]},
    Request = #{<<"ref">> => Id,<<"action">> => <<"add_sources">>,<<"args">> => Args},
    Profile = #{<<"listen_port">> => 0,<<"servers">> => [],<<"kad_bootstrap">> => []},
    lists:foreach(fun(Op) ->
        {ok,<<8:16,0:16,_/binary>> = Frame} = edl_fleet_wire:encode(op,Op),
        ?assertEqual({ok,op,Op,<<>>},edl_fleet_wire:decode(Frame))
    end,[Request,Request#{<<"action">> := <<"set_ed2k">>,<<"args">> := Profile},
          Request#{<<"action">> := <<"get_ed2k">>,<<"args">> := #{}}]),
    [?assertEqual({error,invalid_payload},edl_fleet_wire:encode(op,
        Request#{<<"args">> := Args#{<<"peers">> := Invalid}}))
        || Invalid <- [[],[[<<"host">>,0]],lists:duplicate(257,Peer)]].

installation_hints_test() ->
    H = #{<<"proto">> => 1,<<"node_id">> => binary:copy(<<"a">>,32),
          <<"token">> => binary:copy(<<"b">>,64),<<"name">> => <<"test">>,
          <<"labels">> => #{},<<"protocols">> => [<<"http">>],
          <<"capacity">> => 1,<<"version">> => <<"1">>},
    ?assertMatch({ok,#{install_method := null,platform := null}},edl_fleet_wire:hello(H)),
    ?assertMatch({ok,#{ed2k_controls := false}},edl_fleet_wire:hello(H)),
    ?assertMatch({ok,#{ed2k_controls := true}},edl_fleet_wire:hello(H#{<<"ed2k_controls">> => true})),
    lists:foreach(fun({Method,Platform}) ->
        Report = H#{<<"install_method">> => Method,<<"platform">> => Platform},
        ?assertMatch({ok,#{install_method := Method,platform := Platform}},
                     edl_fleet_wire:hello(Report))
    end,[{M,P} || M <- [<<"native">>,<<"docker">>],
                  P <- [<<"linux">>,<<"macos">>,<<"windows">>,null]]),
    ?assertMatch({ok,#{install_method := null,platform := null}},
                 edl_fleet_wire:hello(H#{<<"install_method">> => [1],<<"platform">> => <<"other">>})).

update_test() ->
    A = #{<<"version">> => <<"1.2.3">>,<<"size">> => 3,<<"offset">> => 0,
          <<"data">> => <<"YWJj">>,<<"sha256">> => binary:copy(<<"b">>,64)},
    M = #{<<"ref">> => binary:copy(<<"a">>,32),<<"action">> => <<"update">>,<<"args">> => A},
    {ok,<<8:16,0:16,_:32,_/binary>> = B} = edl_fleet_wire:encode(op,M),
    ?assertEqual({ok,op,M,<<>>},edl_fleet_wire:decode(B)),
    [?assertEqual({error,invalid_payload},edl_fleet_wire:encode(op,M#{<<"args">> := maps:merge(A,Bad)}))
     || Bad <- [#{<<"offset">> => -1},#{<<"size">> => 2097153},#{<<"data">> => <<"x">>},
                #{<<"sha256">> => <<"bad">>},#{<<"path">> => <<"other">>}]],
    ?assertMatch({error,invalid_payload},edl_fleet_wire:encode(op,M#{<<"other">> => true})).

torrent_parts_test() ->
    R = binary:copy(<<"a">>,32),
    Data = base64:encode(crypto:strong_rand_bytes(84000)),
    Msg = #{<<"ref">> => R,<<"args">> => #{<<"type">> => <<"torrent">>,<<"data">> => Data}},
    ?assertEqual({error,invalid_payload},edl_fleet_wire:encode(task_start,Msg)),
    {ok,Start,Data} = edl_fleet_wire:torrent_start(Msg),
    {60000,First} = edl_fleet_wire:torrent_part(R,Data,0),
    {End,Last} = edl_fleet_wire:torrent_part(R,Data,60000),
    ?assertEqual(byte_size(Data),End),
    [begin
        {ok,<<28:16,0:16,N:32,B:N/binary>> = Frame} = edl_fleet_wire:encode(torrent_part,Part),
        ?assert(N =< 65536),
        ?assertEqual(Part,json:decode(B)),
        ?assertEqual({ok,torrent_part,Part,<<>>},edl_fleet_wire:decode(Frame))
     end || Part <- [First,Last]],
    ?assertEqual(error,edl_fleet_wire:assemble(torrent_part,Last,undefined)),
    {more,S} = edl_fleet_wire:assemble(torrent_part,First,undefined),
    ?assertEqual(error,edl_fleet_wire:assemble(task_start,Start,S)),
    ?assertEqual(error,edl_fleet_wire:assemble(torrent_part,First,S)),
    {more,Complete} = edl_fleet_wire:assemble(torrent_part,Last,S),
    ?assertEqual(error,edl_fleet_wire:assemble(task_start,Start#{<<"ref">> := binary:copy(<<"f">>,32)},Complete)),
    ?assertEqual({ok,Msg},edl_fleet_wire:assemble(task_start,Start,Complete)),
    [?assertEqual({error,invalid_payload},edl_fleet_wire:encode(torrent_part,maps:merge(First,Bad)))
     || Bad <- [#{<<"size">> => 20000001},#{<<"offset">> => 1},#{<<"data">> => <<>>}]].

history_rpc_test() ->
    A = #{<<"id">> => binary:copy(<<"a">>,40),<<"name">> => <<"file">>,
          <<"dir">> => <<"folder">>,<<"size">> => 10},
    M = #{<<"action">> => <<"check_history">>,<<"ref">> => binary:copy(<<"b">>,32),<<"args">> => A},
    {ok,<<8:16,0:16,N:32,Data:N/binary>> = Check} = edl_fleet_wire:encode(op,M),
    ?assertEqual(M,json:decode(Data)),
    ?assertEqual({ok,op,M,<<>>},edl_fleet_wire:decode(Check)),
    Direct = M#{<<"action">> := <<"delete_history">>},
    {ok,<<8:16,0:16,_:32,_/binary>> = DirectFrame} = edl_fleet_wire:encode(op,Direct),
    ?assertEqual({ok,op,Direct,<<>>},edl_fleet_wire:decode(DirectFrame)),
    ?assertEqual({error,invalid_payload},edl_fleet_wire:encode(op,
        Direct#{<<"args">> := A#{<<"path">> => <<"other">>}})),
    R = M#{<<"action">> := <<"remove_history">>},
    Args = A#{<<"proof">> => binary:copy(<<"c">>,64)},
    Remove = R#{<<"args">> := Args},
    {ok,Frame} = edl_fleet_wire:encode(op,Remove),
    ?assertEqual({ok,op,Remove,<<>>},edl_fleet_wire:decode(Frame)),
    [?assertEqual({error,invalid_payload},edl_fleet_wire:encode(op,Bad)) ||
        Bad <- [R,M#{<<"args">> := Args},R#{<<"args">> := Args#{<<"size">> := 0}},
                R#{<<"args">> := Args#{<<"path">> => <<"other">>}},
                R#{<<"args">> := Args#{<<"proof">> := <<"bad">>}}]].
