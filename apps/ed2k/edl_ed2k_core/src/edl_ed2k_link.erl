%% eDonkey2000 link parsing and encoding.
%% File link:  ed2k://|file|name|size|md4root|/ (optional h=AICH, p=, sources)
%% Server link: ed2k://|server|host|port|/
%%
%% Links are pasted by users, so parsing never raises: a non-numeric or
%% oversized size, a malformed hash, a path-hostile name or a missing
%% terminator yields {error, bad_file_link}.
-module(edl_ed2k_link).
-export([parse/1, encode/1]).

-define(MAX_SIZE, 16#FFFFFFFFFFFFFFFF).

-spec parse(binary()) -> {ok, map()} | {error, term()}.
parse(<<"ed2k://|file|", Rest/binary>>) ->
    case binary:split(Rest, <<"|">>, [global]) of
        [Name, SizeBin, Hash | Opts] when Opts =/= [] ->
            case {lists:last(Opts) =:= <<"/">>, size_or_error(SizeBin), edl_hex:decode(Hash),
                  edl_path:safe_name(Name)} of
                {true, {ok, Size}, {ok, HashBin}, {ok, Name}} when byte_size(HashBin) =:= 16 ->
                    {ok, #{type => file, name => Name, size => Size,
                           hash => HashBin,
                           aich => opt_aich(lists:droplast(Opts)),
                           sources => opt_sources(lists:droplast(Opts))}};
                _ ->
                    {error, bad_file_link}
            end;
        _ ->
            {error, bad_file_link}
    end;
parse(<<"ed2k://|server|", Rest/binary>>) ->
    case binary:split(Rest, <<"|">>, [global]) of
        [Host, PortBin, <<"/">>] ->
            case size_or_error(PortBin) of
                {ok, Port} when Port > 0, Port =< 65535 ->
                    {ok, #{type => server, host => Host, port => Port}};
                _ ->
                    {error, bad_server_link}
            end;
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

size_or_error(Bin) when is_binary(Bin), byte_size(Bin) > 0, byte_size(Bin) =< 20 ->
    case lists:all(fun(C) -> C >= $0 andalso C =< $9 end, binary_to_list(Bin)) of
        true ->
            case binary_to_integer(Bin) of
                N when N =< ?MAX_SIZE -> {ok, N};
                _ -> error
            end;
        false ->
            error
    end;
size_or_error(_) ->
    error.

opt_aich([<<"h=", AICH/binary>> | _]) -> AICH;
opt_aich([_ | Rest]) -> opt_aich(Rest);
opt_aich([]) -> undefined.

opt_sources(Opts) ->
    [P || <<"sources,", P/binary>> <- Opts].
