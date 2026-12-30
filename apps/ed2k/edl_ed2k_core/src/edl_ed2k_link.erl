%% eDonkey2000 link parsing and encoding.
%% File link:  ed2k://|file|name|size|md4root|/ (optional h=AICH, p=, sources)
%% Server link: ed2k://|server|host|port|/
%%
%% Links are pasted by users, so parsing never raises: a non-numeric or
%% oversized size, a malformed hash, a path-hostile name or a missing
%% terminator yields {error, bad_file_link}.
-module(edl_ed2k_link).
-export([parse/1, encode/1, download/1]).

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

%% aMule ED2KLink.cpp (file fields). Keep parse/1's textual AICH and
%% sources for callers displaying links. Only validated binary values may
%% reach a download. The wire status and hashset counts are uint16.
-spec download(binary()) -> {ok, map()} | {error, bad_file_link}.
download(Link) when is_binary(Link), byte_size(Link) =< 4194304 ->
    try
        {ok, #{type := file, size := Size, hash := Hash, name := Name} = File} = parse(Link),
        %% aMule include/protocol/ed2k/Constants.h, MAX_FILE_SIZE
        true = Size > 0 andalso Size =< 16#4000000000,
        true = edl_path:valid_component(<<Name/binary, ".part">>),
        Fields = binary:split(Link, <<"|">>, [global]),
        [_, _, _, _, _ | Options] = Fields,
        Aich = case [A || <<"h=", A/binary>> <- Options] of
                   [] -> undefined;
                   [A] when byte_size(A) =:= 32 ->
                       << <<(base32(C)):5>> || <<C>> <= A >>
               end,
        Parts = case [P || <<"p=", P/binary>> <- Options] of
                    [] -> undefined;
                    [P] ->
                        Hashes = [part_hash(H) || H <- binary:split(P, <<":">>, [global])],
                        {ok, Expected} = edl_ed2k_hash:validate_hashset(Hash, Size, Hashes),
                        list_to_tuple(Expected)
                end,
        Sources = lists:append([binary:split(S, <<",">>, [global]) ||
                                   S <- maps:get(sources, File)]),
        true = length(Sources) =< 500,
        {ok, #{hash => Hash, size => Size, name => Name, aich => Aich,
               hashset => Parts, peers => [source(S) || S <- Sources]}}
    catch
        error:_ -> {error, bad_file_link}
    end;
download(_) -> {error, bad_file_link}.

part_hash(<<Hex:32/binary>>) ->
    {ok, Hash} = edl_hex:decode(Hex),
    Hash.

base32(C) when C >= $A, C =< $Z -> C - $A;
base32(C) when C >= $a, C =< $z -> C - $a;
base32(C) when C >= $2, C =< $7 -> C - $2 + 26.

%% Direct IPv4 sources. Do not silently discard obfuscation requirements.
source(Source) ->
    [Host, PortBin] = binary:split(Source, <<":">>, [global]),
    {ok, Ip} = inet:parse_ipv4strict_address(binary_to_list(Host)),
    {ok, Port} = size_or_error(PortBin),
    true = Port > 0 andalso Port =< 65535,
    {Ip, Port}.
