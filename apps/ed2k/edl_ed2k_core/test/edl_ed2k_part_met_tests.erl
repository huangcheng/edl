-module(edl_ed2k_part_met_tests).
-include_lib("eunit/include/eunit.hrl").

classic_test() ->
    Root = edl_md4:hash(<<"abc">>),
    F = #{hash=>Root,size=>3,mtime=>42,name=><<"abc">>,gaps=>[{1,3}]},
    Header = <<16#e0,42:32/little,Root/binary,0:16,5:32/little>>,
    Names = <<2,1,0,1,3,0,"abc",3,1,0,2,3,0,0,0,3,1,0,8,1,0,0,0>>,
    Data = <<Header/binary,Names/binary,3,2,0,9,$0,1,0,0,0,3,2,0,10,$0,3,0,0,0>>,
    ?assertEqual({ok,Data},edl_ed2k_part_met:encode(F)),
    ?assertMatch({ok,#{name:= <<"abc">>,gaps:=[{1,3}],hash:=Root}},edl_ed2k_part_met:decode(Data)),
    [begin
         ?assertEqual({error,invalid_part_met},edl_ed2k_part_met:decode(Bad))
     end || Bad <- [<<>>,<<16#e1,0:200>>,<<Data/binary,1>>,binary:part(Data,0,byte_size(Data)-1),
                    binary:replace(Data,<<"abc">>,<<"../">>),
                    <<Header/binary,Names/binary,3,2,0,9,$0,1,0,0,0,3,2,0,10,$0,4,0,0,0>>,
                    <<16#e0,0:32,Root/binary,0:16,65537:32/little>>]],
    ?assertMatch({error,_},edl_ed2k_part_met:encode(F#{gaps=>[{1,2},{1,3}]})).

split_test() ->
    Parts = <<1:128,2:128>>,
    Root = edl_md4:hash(Parts),
    Tags = <<2:32/little,2,1,0,1,3,0,"abc",3,1,0,2,9728001:32/little>>,
    Header = <<16#e1,1,42:32/little,Root/binary,Tags/binary>>,
    Current = <<Header/binary,0,Parts/binary,0>>,
    Legacy = <<16#e1,0:32,Root/binary,2:16/little,Parts/binary,Tags/binary>>,
    [?assertMatch({ok,#{split:=true,hashset:={<<1:128>>,<<2:128>>},name:= <<"abc">>}},
                  edl_ed2k_part_met:decode(B)) || B <- [Current,Legacy]],
    ?assertMatch({ok,#{mtime:=42,hashset:=undefined}},edl_ed2k_part_met:decode(Header)),
    [?assertEqual({error,invalid_part_met},edl_ed2k_part_met:decode(B)) ||
        B <- [<<Header/binary,0,1:128>>,<<Current/binary,0>>,<<Legacy/binary,1>>,
              <<Header/binary,0,2:128,1:128,0>>]].

large_and_hashset_test() ->
    S = 16#100000001,
    F = #{size=>S,mtime=>0,name=><<"a">>,hash=><<1:128>>,aich=><<5:160>>,gaps=>[{2,S}]},
    {ok,<<16#e2,_/binary>> = Data} = edl_ed2k_part_met:encode(F),
    ?assertMatch({ok,#{size:=S,aich:= <<5:160>>,gaps:=[{2,S}]}},edl_ed2k_part_met:decode(Data)),
    H = <<2:128>>,
    Root = edl_md4:hash(<<H/binary,(edl_md4:hash(<<>>))/binary>>),
    Exact = F#{size=>9728000,hash=>Root,hashset=>{H},gaps=>[]},
    {ok,B} = edl_ed2k_part_met:encode(Exact),
    ?assertMatch({ok,#{hashset:={H}}},edl_ed2k_part_met:decode(B)),
    ?assertMatch({error,_},edl_ed2k_part_met:decode(binary:replace(B,H,<<3:128>>))).
