-module(edl_bt_v2_hash_tests).
-include_lib("eunit/include/eunit.hrl").

proof_test() ->
    Hashes = [crypto:hash(sha256, <<I>>) || I <- lists:seq(0, 4)],
    [A,B,C,D,E] = Hashes,
    Z = <<0:256>>,
    Left = crypto:hash(sha256, [crypto:hash(sha256, [A,B]), crypto:hash(sha256, [C,D])]),
    ZZ = crypto:hash(sha256, [Z,Z]),
    Right = crypto:hash(sha256, [crypto:hash(sha256, [E,Z]), ZZ]),
    Root = crypto:hash(sha256, [Left, Right]),
    ?assertEqual(Root, edl_bt_v2_hash:layer_root(Hashes, 0)),
    ?assertEqual(Root, edl_bt_v2_hash:layer_root(
        [crypto:hash(sha256, [A,B]), crypto:hash(sha256, [C,D]), crypto:hash(sha256, [E,Z])], 1)),
    Proof = edl_bt_v2_hash:proof(Hashes, 0, 4, 2, 2),
    ?assertEqual([E,Z,ZZ,Left], Proof),
    ?assert(edl_bt_v2_hash:verify(Root, 4, 2, 2, Proof)),
    ?assertNot(edl_bt_v2_hash:verify(Root, 4, 2, 2, [Z,Z,ZZ,Left])),
    ?assertEqual(error, edl_bt_v2_hash:proof(Hashes, 0, 1, 2, 2)),
    ?assertEqual(error, edl_bt_v2_hash:proof(Hashes, 0, 0, 2, 3)).

wire_test() ->
    R = <<1:256>>,
    Q = {R,1,4,2,2},
    Header = <<R/binary,1:32,4:32,2:32,2:32>>,
    Hs = [<<I:256>> || I <- lists:seq(1,4)],
    [begin
         ?assertEqual(Bytes, edl_bt_wire:encode(Msg)),
         ?assertEqual({ok, Msg, <<>>}, edl_bt_wire:take(Bytes))
     end || {Msg, Bytes} <- [{{hash_request,Q}, <<49:32,21,Header/binary>>},
                             {{hash_reject,Q}, <<49:32,23,Header/binary>>},
                             {{hashes,Q,Hs}, <<177:32,22,Header/binary,1:256,2:256,3:256,4:256>>}]],
    ?assertMatch({error,_}, edl_bt_wire:take(<<49:32,22,Header/binary>>)),
    ?assertMatch({error,_}, edl_bt_wire:take(<<49:32,21,R/binary,0:32,0:32,3:32,0:32>>)).

metainfo_test() ->
    Data = <<"abc">>,
    Root = crypto:hash(sha256, Data),
    Leaf = #{<<>> => #{<<"length">> => 3, <<"pieces root">> => Root}},
    Info = #{<<"name">> => <<"a">>, <<"meta version">> => 2, <<"piece length">> => 16384,
             <<"file tree">> => #{<<"a">> => Leaf}},
    Parse = fun(I) -> edl_bt_metainfo:parse(edl_bt_bencode:encode_bin(
                          #{<<"info">> => I, <<"piece layers">> => #{}})) end,
    {ok, V2} = Parse(Info),
    ?assertEqual(crypto:hash(sha256, edl_bt_bencode:encode_bin(Info)), maps:get(info_hash_v2, V2)),
    Mixed = Info#{<<"pieces">> => crypto:hash(sha,Data), <<"length">> => 3},
    {ok, #{hybrid := true, info_hash_v2 := Full, info_hash := Old}} = Parse(Mixed),
    ?assertEqual(crypto:hash(sha256, edl_bt_bencode:encode_bin(Mixed)), Full),
    ?assertEqual(crypto:hash(sha, edl_bt_bencode:encode_bin(Mixed)), Old),
    {ok, Multi} = Parse(Info#{<<"file tree">> => #{<<"a">> => Leaf, <<"b">> => Leaf}}),
    ?assertEqual([{[<<"a">>],3,0},{[<<"b">>],3,16384}], maps:get(files, Multi)),
    ?assertEqual(3, edl_bt_metainfo:piece_size(Multi, 0)),
    ?assertEqual([1], edl_bt_metainfo:piece_files(Multi, 1)),
    [?assertMatch({error,_}, Parse(Bad)) || Bad <- [
       Mixed#{<<"length">> => 4}, Info#{<<"piece length">> => 16385},
       Info#{<<"file tree">> => #{<<"..">> => Leaf}},
       Info#{<<"file tree">> => #{<<"a">> => #{<<>> => #{<<"length">> => 1}}}},
       Info#{<<"file tree">> => #{<<"a">> => #{<<>> => #{<<"length">> => 20000,
                                                         <<"pieces root">> => Root}}}}]].

malformed_tree_test() ->
    Root = crypto:hash(sha256, <<"abc">>),
    Leaf = fun(H,N) -> #{<<>> => #{<<"length">> => N, <<"pieces root">> => H}} end,
    Deep = lists:foldl(fun(_,T) -> #{<<"dir">> => T} end, Leaf(Root,3), lists:seq(1,65)),
    Parse = fun(Tree) ->
        Info = #{<<"meta version">> => 2, <<"name">> => <<"bad">>, <<"piece length">> => 16384,
                 <<"file tree">> => Tree},
        edl_bt_metainfo:parse(edl_bt_bencode:encode_bin(
            #{<<"info">> => Info, <<"piece layers">> => #{Root => <<0:256>>}}))
    end,
    [?assertMatch({error,_},Parse(Tree)) || Tree <- [Deep, #{<<"a">> => Leaf(<<0:248>>,3)},
        #{<<"a">> => Leaf(Root,17000)}, #{<<"a">> => Leaf(Root,3), <<"b">> => Leaf(Root,4)}]].
