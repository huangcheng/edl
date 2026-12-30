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
    ?assertEqual({ok, <<"ftps://h/f">>}, edl_url:canonical(<<"FTPS://H:21/f">>)),
    {ok, F} = edl_url:canonical(<<"ftp://h/f">>),
    ?assertEqual({ok, F}, edl_url:canonical(<<"ftp://h:21/f">>)).

canonical_keeps_non_default_port_userinfo_and_path_test() ->
    {ok, A} = edl_url:canonical(<<"http://h:8080/f">>),
    ?assertEqual({ok, <<"http://h:8080/f">>}, {ok, A}),
    {ok, B} = edl_url:canonical(<<"ftp://user:pw@H/P?a=b">>),
    ?assertEqual({ok, <<"ftp://user:pw@h/P?a=b">>}, {ok, B}),
    ?assertEqual(error, edl_url:canonical(<<"http://">>)),
    ?assertEqual(error, edl_url:canonical(<<"/relative">>)).

redact_test() ->
    ?assertEqual(<<"ftp://h/f">>, edl_url:redact(<<"ftp://user:secret@h/f">>)),
    ?assertEqual(<<"http://h:8080/f?q=1">>, edl_url:redact(<<"http://u:p@h:8080/f?q=1">>)),
    ?assertEqual(<<"http://h/f">>, edl_url:redact(<<"http://h/f">>)),
    %% unparseable URLs still lose their credentials, even with "@" in the password
    ?assertEqual(<<"ftp://h/f a">>, edl_url:redact(<<"ftp://u:s c@h/f a">>)),
    ?assertEqual(<<"ftp://h/f a">>, edl_url:redact(<<"ftp://u:p@ss@h/f a">>)),
    ?assertEqual(<<"ftp://h/x?email=a@b">>, edl_url:redact(<<"ftp://h/x?email=a@b">>)),
    %% the fragment is not part of the authority: its "@" is left alone
    ?assertEqual(<<"ftp://h#a@b x">>, edl_url:redact(<<"ftp://u:p@h#a@b x">>)),
    %% invalid UTF-8 bytes never raise
    ?assertEqual(<<"ftp://h/", 255>>, edl_url:redact(<<"ftp://u:p@h/", 255>>)),
    ?assertEqual(<<"notaurl">>, edl_url:redact(<<"notaurl">>)).
