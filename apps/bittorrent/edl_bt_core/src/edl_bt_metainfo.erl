%% .torrent metainfo parsing (BitTorrent v1, BEP-3).
%%
%% The parsed metainfo is a map:
%%   #{info_hash  => binary(),          %% 20-byte SHA-1 of the raw `info` dict
%%     name       => binary(),
%%     piece_length => pos_integer(),
%%     total_size => non_neg_integer(),
%%     piece_count => non_neg_integer(),
%%     hashes     => [binary()],        %% 20-byte SHA-1 per piece, in order
%%     files      => [{[binary()], non_neg_integer(), non_neg_integer()}],
%%                  %% {path components relative to `name`, file length,
%%                  %%  absolute offset}; single-file torrents use []
%%     announce   => binary() | undefined,
%%     announce_list => [binary()],     %% flattened tiers
%%     private    => boolean(),
%%     info_raw   => binary()}          %% exact `info` byte span (BEP-9 serving)
%%
%% `info_hash` is computed over the exact byte span of the `info` dict in
%% the source file, never over a re-encoded copy (BEP-3).
%%
%% All path components, including the top-level `name`, are validated as
%% plain names before the metainfo is handed to storage: a torrent must
%% never be able to write outside its download directory.
-module(edl_bt_metainfo).

-export([parse/1, from_info/2, piece_size/2, announce_urls/1, info_hash_hex/1,
         valid_component/1, piece_files/2]).

-spec parse(binary()) -> {ok, map()} | {error, term()}.
parse(Bin) when is_binary(Bin) ->
    case top_dict(Bin) of
        {ok, Top, {InfoStart, InfoEnd}} ->
            InfoBin = binary:part(Bin, InfoStart, InfoEnd - InfoStart),
            build(crypto:hash(sha, InfoBin), Top, InfoBin);
        {ok, _Top, undefined} ->
            {error, {missing_key, <<"info">>}};
        {error, _Reason} = Err ->
            Err
    end;
parse(_) ->
    {error, not_a_binary}.

%% Build a metainfo from the raw `info` dict exchanged over ut_metadata
%% (BEP-9): the info_hash is the SHA-1 of exactly these bytes and the
%% trackers come from the magnet link. Nothing else is trusted.
-spec from_info(binary(), [binary()]) -> {ok, map()} | {error, term()}.
from_info(InfoBin, Trackers) when is_binary(InfoBin), is_list(Trackers) ->
    case edl_bt_bencode:decode(InfoBin) of
        {ok, Info, <<>>} when is_map(Info) ->
            Top = case Trackers of
                      [] -> #{<<"info">> => Info};
                      _ -> #{<<"info">> => Info, <<"announce-list">> => [[T] || T <- Trackers]}
                  end,
            build(crypto:hash(sha, InfoBin), Top, InfoBin);
        _ ->
            {error, invalid_info}
    end.

-spec piece_size(map(), non_neg_integer()) -> pos_integer().
piece_size(MI, Index) ->
    edl_bt_piece:size_at(maps:get(piece_length, MI), maps:get(total_size, MI), Index).

%% Zero-based indices of the files that overlap a piece.
-spec piece_files(map(), non_neg_integer()) -> [non_neg_integer()].
piece_files(MI, Index) ->
    PL = maps:get(piece_length, MI),
    Start = Index * PL,
    End = Start + edl_bt_piece:size_at(PL, maps:get(total_size, MI), Index),
    Files = maps:get(files, MI),
    Indexed = lists:zip(lists:seq(0, length(Files) - 1), Files),
    [Idx || {Idx, {_Path, Len, Off}} <- Indexed,
            Off < End, Off + Len > Start].

-spec announce_urls(map()) -> [binary()].
announce_urls(MI) ->
    case maps:get(announce_list, MI) of
        [] -> case maps:get(announce, MI) of undefined -> []; U -> [U] end;
        List -> List
    end.

-spec info_hash_hex(map()) -> binary().
info_hash_hex(MI) ->
    edl_hex:encode(maps:get(info_hash, MI)).

%% A path component must be a non-empty plain name: no ".", "..",
%% separators or NUL (plus the Windows device/ADS rules in edl_path).
%% Exported so storage can re-check untrusted names.
-spec valid_component(binary()) -> boolean().
valid_component(C) ->
    edl_path:valid_component(C).

%%-----------------------------------------------------------------------------
%% Internal
%%-----------------------------------------------------------------------------

top_dict(Bin) ->
    case byte_size(Bin) > 0 andalso binary:at(Bin, 0) =:= $d of
        true -> top_dict(Bin, 1, #{}, undefined, undefined);
        false -> {error, not_a_dict}
    end.

top_dict(Bin, Pos, Map, InfoSpan, PrevKey) ->
    case Pos < byte_size(Bin) of
        false ->
            {error, {unexpected_end, Pos}};
        true ->
            case binary:at(Bin, Pos) of
                $e ->
                    {ok, Map, InfoSpan};
                _ ->
                    case edl_bt_bencode:decode_at(Bin, Pos) of
                        {ok, Key, P1} when is_binary(Key) ->
                            case PrevKey =:= undefined orelse Key > PrevKey of
                                true ->
                                    case edl_bt_bencode:decode_at(Bin, P1) of
                                        {ok, Val, P2} ->
                                            Span = case Key of
                                                <<"info">> -> {P1, P2};
                                                _ -> InfoSpan
                                            end,
                                            top_dict(Bin, P2, maps:put(Key, Val, Map), Span, Key);
                                        {error, _Reason} = Err ->
                                            Err
                                    end;
                                false ->
                                    {error, {unsorted_or_duplicate_key, Pos}}
                            end;
                        {ok, _Key, _P1} ->
                            {error, {non_string_key, Pos}};
                        {error, _Reason} = Err ->
                            Err
                    end
            end
    end.

build(InfoHash, Top, InfoBin) ->
    case maps:get(<<"info">>, Top, undefined) of
        Info when is_map(Info) ->
            case maps:find(<<"meta version">>, Info) of
                {ok, V} ->
                    %% BitTorrent v2 / hybrid metafiles (BEP-52) are a later milestone.
                    {error, {unsupported_meta_version, V}};
                error ->
                    build_v1(InfoHash, Info, Top, InfoBin)
            end;
        Other ->
            {error, {invalid_info, Other}}
    end.

build_v1(InfoHash, Info, Top, InfoBin) ->
    PieceLength = maps:get(<<"piece length">>, Info, 0),
    Pieces = maps:get(<<"pieces">>, Info, <<>>),
    Name = maps:get(<<"name">>, Info, <<>>),
    case valid_header(PieceLength, Pieces, Name) of
        ok -> build_files(InfoHash, Info, Top, PieceLength, Pieces, Name, InfoBin);
        {error, _Reason} = Err -> Err
    end.

%% Largest piece length accepted. Real metafiles use at most 16 MiB; the
%% bound keeps a crafted value from driving piece-sized allocations in the
%% behavior layer (zero-filled reads, piece buffers).
-define(MAX_PIECE_LENGTH, (128 bsl 20)).

valid_header(PL, Pieces, Name)
    when is_integer(PL), PL > 0, PL =< ?MAX_PIECE_LENGTH,
         is_binary(Pieces), is_binary(Name), Name =/= <<>> ->
    case byte_size(Pieces) rem 20 =:= 0 andalso valid_component(Name) of
        true -> ok;
        false -> {error, {invalid_info, {name, Name}, {pieces, byte_size(Pieces)}}}
    end;
valid_header(PL, Pieces, Name) ->
    {error, {invalid_info, {piece_length, PL}, {pieces, Pieces}, {name, Name}}}.

build_files(InfoHash, Info, Top, PL, Pieces, Name, InfoBin) ->
    case files_from_info(Info, Name) of
        {ok, Files, Total} ->
            PieceCount = edl_bt_piece:count(Total, PL),
            case PieceCount * 20 =:= byte_size(Pieces) of
                true ->
                    Hashes = [binary:part(Pieces, I * 20, 20) || I <- lists:seq(0, PieceCount - 1)],
                    {ok, #{
                        info_hash => InfoHash,
                        name => Name,
                        piece_length => PL,
                        total_size => Total,
                        piece_count => PieceCount,
                        hashes => Hashes,
                        files => Files,
                        announce => announce_value(Top),
                        announce_list => announce_list(Top),
                        private => maps:get(<<"private">>, Info, 0) =:= 1,
                        info_raw => InfoBin
                    }};
                false ->
                    {error, {piece_count_mismatch, PieceCount, byte_size(Pieces)}}
            end;
        {error, _Reason} = Err ->
            Err
    end.

files_from_info(Info, Name) ->
    case maps:find(<<"length">>, Info) of
        {ok, Len} when is_integer(Len), Len >= 0 ->
            case valid_component(Name) of
                true -> {ok, [{[], Len, 0}], Len};
                false -> {error, {invalid_name, Name}}
            end;
        _ ->
            multi_files(Info)
    end.

multi_files(Info) ->
    case maps:get(<<"files">>, Info, undefined) of
        undefined ->
            {error, {missing_key, <<"length">>}};
        FileList when is_list(FileList) ->
            multi_files(FileList, 0, [], 0);
        Other ->
            {error, {invalid_files, Other}}
    end.

multi_files([], _Offset, Acc, Total) ->
    {ok, lists:reverse(Acc), Total};
multi_files([F | Rest], Offset, Acc, Total) when is_map(F) ->
    case maps:get(<<"length">>, F, undefined) of
        Len when is_integer(Len), Len >= 0 ->
            case maps:get(<<"path">>, F, undefined) of
                Path when is_list(Path), Path =/= [] ->
                    case all_valid_components(Path) of
                        true ->
                            multi_files(Rest, Offset + Len, [{Path, Len, Offset} | Acc], Total + Len);
                        false ->
                            {error, {invalid_path, Path}}
                    end;
                Other ->
                    {error, {invalid_path, Other}}
            end;
        Other ->
            {error, {invalid_file_length, Other}}
    end;
multi_files([Other | _], _Offset, _Acc, _Total) ->
    {error, {invalid_file, Other}}.

all_valid_components(Path) ->
    lists:all(fun valid_component/1, Path).

announce_value(Top) ->
    case maps:get(<<"announce">>, Top, undefined) of
        Url when is_binary(Url) -> Url;
        _ -> undefined
    end.

announce_list(Top) ->
    case maps:get(<<"announce-list">>, Top, undefined) of
        Tiers when is_list(Tiers) ->
            [Url || Tier <- Tiers, is_list(Tier), Url <- Tier, is_binary(Url)];
        _ ->
            case announce_value(Top) of
                undefined -> [];
                Url -> [Url]
            end
    end.
