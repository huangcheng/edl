%% Piece storage: maps pieces onto files on disk.
%%
%% Layout follows the metainfo: single-file torrents land directly in
%% <dir>/<name>; multi-file torrents recreate the internal directory tree.
%% Files are created (empty) when the storage is opened, opened lazily for
%% I/O, and never truncated -- resuming re-verifies existing content.
%%
%% State: #{dir, metainfo, files => [{Idx, Path, Length, Offset}], fds => #{}}
-module(edl_bt_storage).

-export([new/2, write_piece/3, read_piece/2, close/1]).

-spec new(map(), binary()) -> map().
new(MI, Dir) ->
    Name = maps:get(name, MI),
    Files = maps:get(files, MI),
    Indexed = [{Idx, filename:join([Dir, Name | Comps]), Len, Off}
               || {Idx, {Comps, Len, Off}}
                      <- lists:zip(lists:seq(0, length(Files) - 1), Files)],
    State = #{dir => Dir, metainfo => MI, files => Indexed, fds => #{}},
    ok = create_layout(Indexed),
    State.

-spec write_piece(map(), non_neg_integer(), binary()) -> {ok, map()}.
write_piece(State, Index, Data) ->
    Slices = slices(State, Index),
    State2 = lists:foldl(
        fun({Idx, FileOff, DataOff, Len}, Acc) ->
            {Fd, Acc2} = fd_rw(Acc, Idx),
            ok = file:pwrite(Fd, FileOff, binary:part(Data, DataOff, Len)),
            Acc2
        end,
        State,
        Slices),
    {ok, State2}.

-spec read_piece(map(), non_neg_integer()) -> {ok, binary()}.
read_piece(State, Index) ->
    Slices = slices(State, Index),
    IoData = [read_range(State, Idx, FileOff, Len)
              || {Idx, FileOff, _DataOff, Len} <- Slices],
    {ok, iolist_to_binary(IoData)}.

-spec close(map()) -> ok.
close(#{fds := Fds}) ->
    lists:foreach(fun({_Idx, Fd}) -> file:close(Fd) end, maps:to_list(Fds)),
    ok.

%%-----------------------------------------------------------------------------
%% Internal
%%-----------------------------------------------------------------------------

%% Pieces may span file boundaries; compute the overlapping file slices in
%% file order. Element: {FileIdx, FileOffset, PieceDataOffset, Length}.
slices(#{metainfo := MI, files := Files}, Index) ->
    PL = maps:get(piece_length, MI),
    Total = maps:get(total_size, MI),
    PieceSize = edl_bt_piece:size_at(PL, Total, Index),
    Off = Index * PL,
    [{Idx, Start - FOff, Start - Off, End - Start}
     || {Idx, _Path, FLen, FOff} <- Files,
        Start <- [erlang:max(Off, FOff)],
        End <- [erlang:min(Off + PieceSize, FOff + FLen)],
        Start < End].

create_layout(Files) ->
    lists:foreach(
        fun({_Idx, Path, _Len, _Off}) ->
            ok = filelib:ensure_dir(Path),
            %% [append] creates missing files and never truncates existing ones
            {ok, Fd} = file:open(Path, [append, raw, binary]),
            ok = file:close(Fd)
        end,
        Files).

fd_rw(#{files := Files, fds := Fds} = State, Idx) ->
    case maps:find(Idx, Fds) of
        {ok, Fd} ->
            {Fd, State};
        error ->
            {Idx, Path, _Len, _Off} = lists:keyfind(Idx, 1, Files),
            ok = filelib:ensure_dir(Path),
            {ok, Fd} = file:open(Path, [read, write, raw, binary]),
            {Fd, State#{fds := maps:put(Idx, Fd, Fds)}}
    end.

%% Read a byte range from one file; missing files/regions read as zeros so
%% hash-checking a partially downloaded torrent just fails those pieces.
read_range(#{files := Files, fds := Fds}, Idx, FileOff, Len) ->
    Opened = case maps:find(Idx, Fds) of
        {ok, Fd} -> {ok, Fd, false};
        error ->
            {Idx, Path, _, _} = lists:keyfind(Idx, 1, Files),
            case file:open(Path, [read, raw, binary]) of
                {ok, Fd} -> {ok, Fd, true};
                {error, _} -> error
            end
    end,
    case Opened of
        {ok, ReadFd, IsTemporary} ->
            Data = case file:pread(ReadFd, FileOff, Len) of
                {ok, Bin} -> pad(Bin, Len);
                eof -> zeros(Len);
                {error, _} -> zeros(Len)
            end,
            case IsTemporary of
                true -> _ = file:close(ReadFd);
                false -> ok
            end,
            Data;
        error ->
            zeros(Len)
    end.

pad(Bin, Len) when byte_size(Bin) >= Len -> Bin;
pad(Bin, Len) -> <<Bin/binary, (zeros(Len - byte_size(Bin)))/binary>>.

zeros(N) ->
    binary:copy(<<0>>, N).
