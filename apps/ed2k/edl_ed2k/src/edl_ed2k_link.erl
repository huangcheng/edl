%% eDonkey2000 link parsing and encoding.
%% File link:  ed2k://|file|name|size|md4root|/ (optional h=AICH, p=, sources)
%% Server link: ed2k://|server|host|port|/
-module(edl_ed2k_link).
-export([parse/1, encode/1]).

-spec parse(binary()) -> {ok, map()} | {error, term()}.
parse(<<"ed2k://|file|", Rest/binary>>) ->
    case binary:split(Rest, <<"|">>, [global]) of
        [Name, SizeBin, Hash | Opts] ->
            case {binary_to_integer(SizeBin), edl_hex:decode(Hash)} of
                {Size, {ok, HashBin}} when byte_size(HashBin) =:= 16 ->
                    {ok, #{type => file, name => Name, size => Size,
                           hash => HashBin,
                           aich => opt_aich(Opts),
                           sources => opt_sources(Opts)}};
                _ ->
                    {error, bad_file_link}
            end;
        _ ->
            {error, bad_file_link}
    end;
parse(<<"ed2k://|server|", Rest/binary>>) ->
    case binary:split(Rest, <<"|">>, [global]) of
        [Host, PortBin, _] ->
            try {ok, #{type => server, host => Host,
                       port => binary_to_integer(PortBin)}}
            catch _:_ -> {error, bad_server_link} end;
        _ ->
            {error, bad_server_link}
    end;
parse(_) ->
    {error, not_an_ed2k_link}.

-spec encode(map()) -> binary().
encode(#{type := file, name := Name, size := Size, hash := Hash}) ->
    HashHex = edl_hex:encode(Hash),
    <<"ed2k://|file|", Name/binary, $|, (integer_to_binary(Size))/binary,
      $|, HashHex/binary, "|/">>;
encode(#{type := server, host := Host, port := Port}) ->
    <<"ed2k://|server|", Host/binary, $|, (integer_to_binary(Port))/binary, "|/">>;
encode(_) ->
    erlang:error(bad_ed2k_link).

opt_aich([<<"h=", AICH/binary>> | _]) -> AICH;
opt_aich([_ | Rest]) -> opt_aich(Rest);
opt_aich([]) -> undefined.

opt_sources(Opts) ->
    [P || <<"sources,", P/binary>> <- Opts].
