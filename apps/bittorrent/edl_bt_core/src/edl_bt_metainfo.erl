%% .torrent metainfo parsing (BEP-3 and BEP-52).
%%
%% The parsed metainfo is a map:
%%   #{info_hash  => binary(),          %% v1 SHA-1 or first 20 bytes of v2 SHA-256
%%     name       => binary(),
%%     piece_length => pos_integer(),
%%     total_size => non_neg_integer(),
%%     piece_count => non_neg_integer(),
%%     hashes     => [binary() | tuple()], %% v1 digest or v2 verification descriptor
%%     files      => [{[binary()], non_neg_integer(), non_neg_integer()}],
%%                  %% {path components relative to `name`, file length,
%%                  %%  absolute offset}; single-file torrents use []
%%     announce   => binary() | undefined,
%%     announce_list => [binary()],     %% flattened tiers
%%     announce_tiers => [[binary()]], %% BEP-12 in metainfo order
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

-export([parse/1, from_info/2, from_info/3, v2_view/1, piece_size/2, announce_urls/1, info_hash_hex/1,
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
from_info(InfoBin, Trackers) ->
    case from_info(InfoBin, Trackers, #{}) of
        {need_layers, _, _} -> {error, missing_piece_layers};
        Result -> Result
    end.

from_info(InfoBin, Trackers, Layers) when is_binary(InfoBin), is_list(Trackers) ->
    case edl_bt_bencode:decode(InfoBin) of
        {ok, Info, <<>>} when is_map(Info) ->
            Top = case Trackers of
                      [] -> #{<<"info">> => Info};
                      _ -> #{<<"info">> => Info, <<"announce-list">> => [[T] || T <- Trackers]}
                  end,
            build(crypto:hash(sha, InfoBin), Top#{magnet => true, <<"piece layers">> => Layers}, InfoBin);
        _ ->
            {error, invalid_info}
    end.

%% A btmh-only magnet may retrieve hybrid metadata. The validated v1
%% layout includes pad files and uses the full padded wire piece size.
%% In the v2 swarm every file ends at its last real byte.
v2_view(#{hybrid := true, info_hash_v2 := V2, hashes := Hashes, files := Files,
          padding := Pads} = MI) ->
    Real = [F || {I,F} <- lists:enumerate(0, Files), not maps:is_key(I, Pads)],
    (maps:remove(padding, MI))#{info_hash => edl_bt_v2_hash:truncate(V2), hybrid => false,
        files => Real, total_size => lists:sum([N || {_,N,_} <- Real]),
        piece_sizes => piece_sizes(Hashes),
        hashes => [{v2,H,W,N,undefined} || {v2,H,W,N,_} <- Hashes]};
v2_view(MI) -> MI.

%% Workers share this binary instead of copying a tuple entry per piece.
piece_sizes(Geometry) ->
    << <<N:32>> || {v2,_,_,N,_} <- Geometry >>.

-spec piece_size(map(), non_neg_integer()) -> pos_integer().
piece_size(#{piece_sizes := Sizes}, Index) when Index >= 0, Index * 4 < byte_size(Sizes) ->
    <<_:(Index * 32), Size:32, _/binary>> = Sizes,
    Size;
piece_size(MI, Index) ->
    edl_bt_piece:size_at(maps:get(piece_length, MI), maps:get(total_size, MI), Index).

%% Zero-based indices of the files that overlap a piece.
-spec piece_files(map(), non_neg_integer()) -> [non_neg_integer()].
piece_files(MI, Index) ->
    PL = maps:get(piece_length, MI),
    Start = Index * PL,
    End = Start + piece_size(MI, Index),
    Files = maps:get(files, MI),
    Indexed = lists:zip(lists:seq(0, length(Files) - 1), Files),
    [Idx || {Idx, {_Path, Len, Off}} <- Indexed,
            Off < End, Off + Len > Start].

-spec announce_urls(map()) -> [binary()].
announce_urls(#{announce_tiers := _, announce_list := Urls}) -> Urls;
announce_urls(MI) ->
    case maps:get(announce_list, MI) of
        [] -> case maps:get(announce, MI) of undefined -> []; U -> [U] end;
        List -> List
    end.

-spec info_hash_hex(map()) -> binary().
info_hash_hex(#{info_hash_v2 := Hash, hybrid := false}) -> edl_hex:encode(Hash);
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
            Result = case maps:find(<<"meta version">>, Info) of
                {ok, 2} when is_map_key(<<"file tree">>, Info) ->
                    build_v2(InfoHash, Info, Top, InfoBin);
                {ok, V} ->
                    {error, {unsupported_meta_version, V}};
                error ->
                    build_v1(InfoHash, Info, Top, InfoBin)
            end,
            case Result of
                {ok, MI} -> {ok, MI#{web_seeds => edl_bt_web_seed:parse(Top)}};
                _ -> Result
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
                    Tiers = announce_tiers(Top),
                    {ok, #{
                        info_hash => InfoHash,
                        name => Name,
                        piece_length => PL,
                        total_size => Total,
                        piece_count => PieceCount,
                        hashes => Hashes,
                        files => Files,
                        announce => announce_value(Top),
                        announce_list => lists:append(Tiers),
                        announce_tiers => Tiers,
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

announce_tiers(Top) ->
    %% BEP-12 ignores announce whenever announce-list is present,
    %% including a list with no usable tiers.
    case maps:find(<<"announce-list">>, Top) of
        {ok,Tiers} when is_list(Tiers) ->
            [Urls || Tier <- Tiers, is_list(Tier),
                     Urls <- [[U || U <- Tier, is_binary(U), byte_size(U) > 0]], Urls =/= []];
        {ok,_} -> [];
        error ->
            case announce_value(Top) of
                undefined -> [];
                <<>> -> [];
                Url -> [[Url]]
            end
    end.

%% BEP-52. Keep actual payload size separate from aligned offsets. The
%% piece layer is outside the hashed dictionary, so validate it before
%% exposing any digest to storage or scheduling.
build_v2(Sha1, Info, Top, Raw) ->
    try
        #{<<"piece length">> := PL, <<"name">> := Name, <<"file tree">> := Tree} = Info,
        true = valid_component(Name) andalso is_integer(PL) andalso PL >= 16384
               andalso PL =< ?MAX_PIECE_LENGTH andalso (PL band (PL - 1)) =:= 0,
        {Leaves, _} = walk(Tree, [], {[], 0}),
        Ordered = lists:reverse(Leaves),
        Total = lists:sum([N || {_, N, _} <- Ordered]),
        Count = lists:sum([edl_bt_piece:count(N, PL) || {_, N, _} <- Ordered]),
        true = Total > 0 andalso Total < 1 bsl 64 andalso Count =< 1048576,
        RootSizes = lists:usort([{R,N} || {_,N,R} <- Ordered, N > 0]),
        true = length(RootSizes) =:= map_size(maps:from_list(RootSizes)),
        Layers = maps:get(<<"piece layers">>, Top),
        true = is_map(Layers) andalso lists:all(fun(B) -> is_binary(B) andalso
                                                byte_size(B) =< 1048576 end, maps:values(Layers)),
        {Files, _} = lists:mapfoldl(fun({Path, N, _}, Offset) ->
            {{Path, N, Offset}, Offset + PL * edl_bt_piece:count(N, PL)}
        end, 0, Ordered),
        Specs = maps:from_list([{Root, edl_bt_piece:count(N, PL)} ||
                                  {_, N, Root} <- Ordered, N > PL]),
        true = lists:all(fun(N) -> N =< 32768 end, maps:values(Specs)),
        case maps:is_key(magnet, Top) andalso
             lists:any(fun(R) -> not maps:is_key(R, Layers) end, maps:keys(Specs)) of
            true -> throw({need_layers, {edl_bt_v2_hash:height(PL div 16384), Specs},
                           maps:get(<<"private">>, Info, 0) =:= 1});
            false -> ok
        end,
        Groups = [layer(Root, N, PL, Layers) || {_, N, Root} <- Ordered, N > 0],
        Verified = maps:from_list([{R, Hs} || {R, Hs, _} <- Groups]),
        Geometry = lists:append([Pieces || {_, _, Pieces} <- Groups]),
        V2 = crypto:hash(sha256, Raw),
        Tiers = announce_tiers(Top),
        Common = #{meta_version => 2, info_hash_v2 => V2, piece_layers => Verified,
                   file_tree => Ordered, piece_length => PL, piece_count => Count,
                   name => Name, announce => announce_value(Top),
                   announce_list => lists:append(Tiers), announce_tiers => Tiers,
                   private => maps:get(<<"private">>, Info, 0) =:= 1, info_raw => Raw},
        case maps:is_key(<<"pieces">>, Info) of
            false ->
                true = not maps:is_key(<<"files">>, Info) andalso not maps:is_key(<<"length">>, Info),
                {Title, Paths} = case Files of
                    [{[Single], Len, 0}] -> {Single, [{[], Len, 0}]};
                    _ -> {Name, Files}
                end,
                {ok, Common#{info_hash => edl_bt_v2_hash:truncate(V2), hybrid => false,
                             name => Title, files => Paths, total_size => Total,
                             piece_sizes => piece_sizes(Geometry),
                             hashes => Geometry}};
            true ->
                {ok, #{piece_count := Count} = V1} = build_v1(Sha1, Info, Top, Raw),
                Pads = check_hybrid(Info, Files, V1, PL),
                Dual = [{v2, H, W, N, Old} || {{v2,H,W,N,_}, Old} <-
                              lists:zip(Geometry, maps:get(hashes, V1))],
                {ok, (maps:merge(V1, Common))#{hybrid => true, padding => Pads, hashes => Dual}}
        end
    catch
        throw:{need_layers, _, _} = Need -> Need;
        error:_ -> {error, invalid_v2_metainfo}
    end.

walk(#{<<>> := #{<<"length">> := N} = Attr} = Leaf, [_ | _] = Path, {Acc, Count})
  when map_size(Leaf) =:= 1, Count < 4096, is_integer(N), N >= 0, N < 1 bsl 64 ->
    Root = maps:get(<<"pieces root">>, Attr, undefined),
    true = case N of
               0 -> Root =:= undefined;
               _ -> is_binary(Root) andalso byte_size(Root) =:= 32
           end,
    {[{lists:reverse(Path), N, Root} | Acc], Count + 1};
walk(Node, Path, Acc) when is_map(Node), map_size(Node) > 0, length(Path) < 64 ->
    lists:foldl(fun({Name, Child}, State) ->
        true = valid_component(Name),
        walk(Child, [Name | Path], State)
    end, Acc, lists:sort(maps:to_list(Node))).

layer(Root, N, PL, Layers) ->
    Count = edl_bt_piece:count(N, PL),
    Base = edl_bt_v2_hash:height(PL div 16384),
    Hs = case Count of
             1 -> [Root];
             _ ->
                 Bytes = maps:get(Root, Layers),
                 true = byte_size(Bytes) =:= Count * 32,
                 List = [H || <<H:32/binary>> <= Bytes],
                 Root = edl_bt_v2_hash:layer_root(List, Base),
                 List
         end,
    Width = case Count of
                1 -> 1 bsl edl_bt_v2_hash:height(edl_bt_piece:count(N, 16384));
                _ -> PL div 16384
            end,
    {Root, Hs, [{v2,H,Width,min(PL, N - I * PL),undefined} || {I,H} <- lists:enumerate(0, Hs)]}.

check_hybrid(#{<<"length">> := N, <<"name">> := Name}, [{[Name], N, 0}], _, _) -> #{};
check_hybrid(#{<<"files">> := Entries} = Info, Files, V1, PL) ->
    false = maps:is_key(<<"length">>, Info),
    Indexed = lists:enumerate(0, lists:zip(Entries, maps:get(files, V1))),
    Pads = maps:from_list([{I,true} || {I,{Entry,{_,Len,Off}}} <- Indexed,
        binary:match(maps:get(<<"attr">>, Entry, <<>>), <<"p">>) =/= nomatch,
        Len > 0, Len < PL, (Off + Len) rem PL =:= 0]),
    Files = [F || {I,{_,F}} <- Indexed, not maps:is_key(I, Pads)],
    Pads.
