-module(edl_path_tests).
-include_lib("eunit/include/eunit.hrl").

valid_component_test() ->
    [?assert(edl_path:valid_component(C)) || C <- [<<"a">>, <<"a.bin">>, <<"clip..2024.mp4">>, <<"..hidden">>,
                                                 <<"中文">>, <<"-">>, <<"a b">>]],
    [?assertNot(edl_path:valid_component(C)) || C <- [<<".">>, <<"..">>, <<>>, <<"a/b">>, <<"a\\b">>,
                                                    <<"a", 0, "b">>, <<"a:b">>, <<".">>, <<"a.">>, <<"a ">>]].

windows_device_names_test() ->
    [?assertNot(edl_path:valid_component(C))
     || C <- [<<"NUL">>, <<"nul">>, <<"nul.txt">>, <<"CON">>, <<"con.bin">>, <<"PRN">>, <<"AUX">>, <<"aux.log">>,
              <<"COM1">>, <<"com9.dat">>, <<"LPT1">>, <<"lpt9">>, <<"data.bin:hidden">>]],
    %% ordinary names that merely contain a device word are fine
    [?assert(edl_path:valid_component(C)) || C <- [<<"console.log">>, <<"nulx">>, <<"COM10">>, <<"COM">>]].

safe_name_test() ->
    ?assertEqual({ok, <<"a.bin">>}, edl_path:safe_name(<<"a.bin">>)),
    ?assertEqual({error, invalid_name}, edl_path:safe_name(<<"../x">>)),
    ?assertEqual({error, invalid_name}, edl_path:safe_name(<<"..">>)),
    ?assertEqual({error, invalid_name}, edl_path:safe_name(<<>>)).
