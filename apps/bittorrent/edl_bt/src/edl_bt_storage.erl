%% Piece storage: maps pieces onto files on disk.
%%
%% Layout follows the metainfo: single-file torrents land directly in
%% <dir>/<name>; multi-file torrents recreate the internal directory tree.
%% Files are created (empty) when the storage is opened, opened lazily for
%% I/O, and never truncated -- resuming re-verifies existing content.
%%
%% State:
%%   #{dir, metainfo, files => tuple(), offsets => tuple(),
%%     fds => #{}, fd_order => []}
%%
%% File lookups use a tuple plus a binary search over the (sorted) file
%% offsets, and open descriptors are bounded with a small LRU so a huge
%% multi-file torrent cannot exhaust the process fd limit.
-module(edl_bt_storage).

-export([new/2, write_piece/3, read_piece/2, read_block/4, close/1]).

-define(MAX_FDS, 64).

-spec new(map(), binary()) -> {ok, map()} | {error, term()}.
new(MI, Dir) ->
    Name = maps:get(name, MI),
    case edl_bt_metainfo:valid_component(Name) of
        true ->
            Files = maps:get(files, MI),
            Indexed = [{Idx, filename:join([Dir, Name | Comps]), Len, Off}
                       || {Idx, {Comps, Len, Off}}
                              <- lists:zip(lists:seq(0, length(Files) - 1), Files)],
            case create_layout(Indexed) of
                ok ->
                    Entries = list_to_tuple(Indexed),
                    {ok, #{dir => Dir, metainfo => MI, files => Entries,
                           fds => #{}, fd_order => []}};
                {error, _Reason} = Err ->
                    Err
            end;
        false ->
            {error, {invalid_name, Name}}
    end.

-spec write_piece(map(), non_neg_integer(), binary()) -> {ok, map()} | {error, term()}.
write_piece(State, Index, Data) ->
    case piece_range(State, Index) of
        {ok, Off, Size} when byte_size(Data) =:= Size ->
            Slices = slices_range(State, Off, Off + Size),
            write_slices(State, Slices, Data);
        {ok, _Off, Size} ->
            {error, {bad_piece_size, byte_size(Data), Size}};
        {error, _Reason} = Err ->
            Err
    end.

-spec read_piece(map(), non_neg_integer()) -> {ok, binary()} | {error, term()}.
read_piece(State, Index) ->
    case piece_range(State, Index) of
        {ok, Off, Size} ->
            read_slices(State, slices_range(State, Off, Off + Size));
        {error, _Reason} = Err ->
            Err
    end.

%% Read only the requested byte range of a piece; upload serving must not
%% pull a whole multi-megabyte piece from disk for a 16 KiB block.
-spec read_block(map(), non_neg_integer(), non_neg_integer(), pos_integer()) ->
    {ok, binary()} | {error, term()}.
read_block(State, Index, Begin, Length) when Begin >= 0, Length > 0 ->
    case piece_range(State, Index) of
        {ok, Off, Size} when Begin + Length =< Size ->
            read_slices(State, slices_range(State, Off + Begin, Off + Begin + Length));
        {ok, _Off, _Size} ->
            {error, bad_block_range};
        {error, _Reason} = Err ->
            Err
    end;
read_block(_State, _Index, _Begin, _Length) ->
    {error, bad_block_range}.

-spec close(map()) -> ok.
close(#{fds := Fds}) ->
    lists:foreach(fun({_Idx, Fd}) -> _ = file:close(Fd) end, maps:to_list(Fds)),
    ok.

%%-----------------------------------------------------------------------------
%% Internal
%%-----------------------------------------------------------------------------

piece_range(#{metainfo := MI}, Index) ->
    Count = maps:get(piece_count, MI),
    case Index >= 0 andalso Index < Count of
        true ->
            PL = maps:get(piece_length, MI),
            Total = maps:get(total_size, MI),
            Size = edl_bt_piece:size_at(PL, Total, Index),
            {ok, Index * PL, Size};
        false ->
            {error, {bad_piece_index, Index}}
    end.

%% Pieces may span file boundaries; compute the overlapping file slices in
%% file order. Element: {FileIdx, FileOffset, DataOffset, Length}.
slices_range(#{files := Entries}, Start, End) ->
    First = first_overlap(Entries, Start, 1, tuple_size(Entries)),
    slices_from(Entries, First, Start, End, []).

first_overlap(_Entries, _Start, Lo, Hi) when Lo > Hi ->
    Lo;
first_overlap(Entries, Start, Lo, Hi) ->
    Mid = (Lo + Hi) div 2,
    {_, _, FLen, FOff} = element(Mid, Entries),
    case FOff + FLen > Start of
        true -> first_overlap(Entries, Start, Lo, Mid - 1);
        false -> first_overlap(Entries, Start, Mid + 1, Hi)
    end.

slices_from(_Entries, I, _Start, _End, Acc) when I > tuple_size(_Entries) ->
    lists:reverse(Acc);
slices_from(Entries, I, Start, End, Acc) ->
    {Idx, _Path, FLen, FOff} = element(I, Entries),
    case FOff < End of
        false ->
            lists:reverse(Acc);
        true ->
            S = erlang:max(Start, FOff),
            E = erlang:min(End, FOff + FLen),
            case S < E of
                true ->
                    slices_from(Entries, I + 1, Start, End,
                                [{Idx, S - FOff, S - Start, E - S} | Acc]);
                false ->
                    slices_from(Entries, I + 1, Start, End, Acc)
            end
    end.

create_layout(Files) ->
    lists:foldl(
        fun({_Idx, Path, _Len, _Off}, ok) ->
            case filelib:ensure_dir(Path) of
                ok ->
                    %% [append] creates missing files and never truncates existing ones
                    case file:open(Path, [append, raw, binary]) of
                        {ok, Fd} -> file:close(Fd);
                        {error, _Reason} = Err -> Err
                    end;
                {error, _Reason} = Err ->
                    Err
            end;
           (_Other, Acc) ->
            Acc
        end,
        ok,
        Files).

write_slices(State, Slices, Data) ->
    write_slices(State, Slices, Data, []).

write_slices(State, [], _Data, _Acc) ->
    {ok, State};
write_slices(State0, [{Idx, FileOff, DataOff, Len} | Rest], Data, Acc) ->
    case fd_rw(State0, Idx) of
        {ok, Fd, State1} ->
            case file:pwrite(Fd, FileOff, binary:part(Data, DataOff, Len)) of
                ok -> write_slices(State1, Rest, Data, Acc);
                {error, _Reason} = Err -> Err
            end;
        {error, _Reason} = Err ->
            Err
    end.

read_slices(State, Slices) ->
    read_slices(State, Slices, []).

read_slices(_State, [], Acc) ->
    {ok, iolist_to_binary(lists:reverse(Acc))};
read_slices(State, [{Idx, FileOff, _DataOff, Len} | Rest], Acc) ->
    case read_file_range(State, Idx, FileOff, Len) of
        {ok, Bin} -> read_slices(State, Rest, [Bin | Acc]);
        {error, _Reason} = Err -> Err
    end.

%% Open descriptors are cached in a bounded LRU: a torrent with thousands
%% of files must not keep every fd open.
fd_rw(#{files := Entries, fds := Fds, fd_order := Order} = State, Idx) ->
    case maps:find(Idx, Fds) of
        {ok, Fd} ->
            {ok, Fd, State#{fd_order := touch(Idx, Order)}};
        error ->
            {Idx, Path, _Len, _Off} = element(Idx + 1, Entries),
            case filelib:ensure_dir(Path) of
                ok ->
                    case file:open(Path, [read, write, raw, binary]) of
                        {ok, Fd} ->
                            State1 = State#{fds := maps:put(Idx, Fd, Fds),
                                            fd_order := [Idx | Order]},
                            {ok, Fd, evict(State1)};
                        {error, _Reason} = Err ->
                            Err
                    end;
                {error, _Reason} = Err ->
                    Err
            end
    end.

touch(Idx, Order) ->
    [Idx | lists:delete(Idx, Order)].

evict(#{fds := Fds, fd_order := Order} = State) when length(Order) > ?MAX_FDS ->
    [Victim | Rest] = lists:reverse(Order),
    case maps:take(Victim, Fds) of
        {Fd, Fds2} ->
            _ = file:close(Fd),
            State#{fds := Fds2, fd_order := lists:reverse(Rest)};
        error ->
            State#{fd_order := lists:reverse(Rest)}
    end;
evict(State) ->
    State.

%% Read a byte range from one file; missing files/regions read as zeros so
%% hash-checking a partially downloaded torrent just fails those pieces.
read_file_range(#{files := Entries, fds := Fds}, Idx, FileOff, Len) ->
    Opened = case maps:find(Idx, Fds) of
        {ok, Fd} -> {ok, Fd, false};
        error ->
            {Idx, Path, _, _} = element(Idx + 1, Entries),
            case file:open(Path, [read, raw, binary]) of
                {ok, Fd} -> {ok, Fd, true};
                {error, _Reason} -> error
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
            {ok, Data};
        error ->
            {ok, zeros(Len)}
    end.

pad(Bin, Len) when byte_size(Bin) >= Len -> Bin;
pad(Bin, Len) -> <<Bin/binary, (zeros(Len - byte_size(Bin)))/binary>>.

zeros(N) ->
    binary:copy(<<0>>, N).
