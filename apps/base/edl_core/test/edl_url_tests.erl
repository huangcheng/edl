-module(edl_url_tests).
-include_lib("eunit/include/eunit.hrl").

scheme_is_case_insensitive_test() ->
    ?assertEqual({ok, <<"http">>}, edl_url:scheme(<<"http://h/x">>)),
    ?assertEqual({ok, <<"http">>}, edl_url:scheme(<<"HTTP://h/x">>)),
    ?assertEqual({ok, <<"https">>}, edl_url:scheme(<<"Https://h">>)),
    ?assertEqual({ok, <<"ftp">>}, edl_url:scheme(<<"FTP://h/f">>)),
    ?assertEqual({ok, <<"magnet">>}, edl_url:scheme(<<"magnet:?xt=urn:btih:abc">>)),
    ?assertEqual(error, edl_url:scheme(<<"not a url">>)),
    ?assertEqual(error, edl_url:scheme(<<"//h/x">>)).

canonical_lowercases_scheme_and_host_test() ->
    {ok, A} = edl_url:canonical(<<"HTTP://Host.Example/f">>),
    {ok, B} = edl_url:canonical(<<"http://host.example/f">>),
    ?assertEqual(A, B).

canonical_drops_default_port_and_fragment_test() ->
    {ok, Base} = edl_url:canonical(<<"http://h/f?q=1">>),
    ?assertEqual({ok, Base}, edl_url:canonical(<<"http://h:80/f?q=1">>)),
    ?assertEqual({ok, Base}, edl_url:canonical(<<"http://h/f?q=1#frag">>)),
    {ok, S} = edl_url:canonical(<<"https://h/f">>),
    ?assertEqual({ok, S}, edl_url:canonical(<<"https://h:443/f">>)),
    {ok, F} = edl_url:canonical(<<"ftp://h/f">>),
    ?assertEqual({ok, F}, edl_url:canonical(<<"ftp://h:21/f">>)).

canonical_keeps_non_default_port_userinfo_and_path_test() ->
    {ok, A} = edl_url:canonical(<<"http://h:8080/f">>),
    ?assertEqual({ok, <<"http://h:8080/f">>}, {ok, A}),
    {ok, B} = edl_url:canonical(<<"ftp://user:pw@H/P?a=b">>),
    ?assertEqual({ok, <<"ftp://user:pw@h/P?a=b">>}, {ok, B}),
    ?assertEqual(error, edl_url:canonical(<<"http://">>)),
    ?assertEqual(error, edl_url:canonical(<<"/relative">>)).
