%% Piece storage: maps pieces onto files on disk.
%%
%% Layout follows the metainfo: single-file torrents land directly in
%% <dir>/<name>; multi-file torrents recreate the internal directory tree.
%% new/2 is pure -- it validates every path component and computes the
%% layout; create_layout/1 performs the disk work (creating empty files)
%% and is run by the torrent's hash-check worker. Files are opened lazily
%% for I/O and never truncated -- resuming re-verifies existing content.
%%
%% Reads come in two flavours: read_block_zero_fill/4 (resume hash-checking,
%% where missing data simply fails the hash) and read_block/4 (serving
%% peers, where an unreadable file is an error and must never be sent as
%% zeros). Cached descriptors belong to the process that opened them: raw
%% fds are owner-checked since OTP 25, so a worker must use an fd-less view
%% of the state (fds => #{}) and open its own.
%%
%% State:
%%   #{dir, metainfo, files => tuple(), owner => pid(),
%%     fds => #{}, fd_order => []}
%%
%% File lookups use a tuple plus a binary search over the (sorted) file
%% offsets, and open descriptors are bounded with a small LRU so a huge
%% multi-file torrent cannot exhaust the process fd limit.
-module(edl_bt_storage).

-export([close/1, create_layout/1, select/4, new/2, touched/2, read_block/4, read_block_cached/4, read_block_zero_fill/4,
         read_piece/2, write_piece/3]).

-define(MAX_FDS, 64).

%% Pure: validate the name and every path component (the parser already
%% did; storage re-checks because it is the last line of defence) and
%% compute the layout without touching the filesystem.
-spec new(map(), binary()) -> {ok, map()} | {error, term()}.
new(MI, Dir) ->
    Name = maps:get(name, MI),
    Files = maps:get(files, MI),
    case edl_bt_metainfo:valid_component(Name)
        andalso lists:all(fun({Comps, _, _}) ->
                                  lists:all(fun edl_bt_metainfo:valid_component/1, Comps)
                          end, Files) of
        true ->
            Indexed = [{Idx, filename:join([Dir, Name | Comps]), Len, Off}
                       || {Idx, {Comps, Len, Off}}
                              <- lists:zip(lists:seq(0, length(Files) - 1), Files)],
            %% Transfer workers need only the layout. In particular, keep
            %% Merkle layers and all other piece digests out of reader copies.
            Layout = maps:with([piece_count, piece_length, total_size, piece_sizes, padding,
                                files, name, info_hash], MI),
            {ok, #{dir => Dir, metainfo => Layout, files => list_to_tuple(Indexed),
                   owner => self(), fds => #{}, fd_order => []}};
        false ->
            {error, {invalid_name, Name}}
    end.

%% BEP 3 treats all files as one byte stream. Keep unselected fragments of
%% shared pieces in a private part file, never under their torrent names.
%% Only boundary pieces need slots, even for a very large omitted file.
select(Layout,_,all,_) -> Layout;
select(#{files := Entries,metainfo := MI} = Layout,Priorities,Mask,PartFile) ->
    PL = maps:get(piece_length,MI),
    Pads = maps:get(padding,MI,#{}),
    Skipped = maps:filter(fun(I,P) -> P =:= skip andalso not is_map_key(I,Pads) end,Priorities),
    Pieces = lists:usort([N || {I,_,Len,Off} <- tuple_to_list(Entries), Len > 0,
                               is_map_key(I,Skipped),N <- [Off div PL,(Off+Len-1) div PL],
                               edl_bt_piece:get(Mask,N)]),
    Slots = maps:from_list(lists:zip(Pieces,lists:seq(0,length(Pieces)-1))),
    Layout#{omitted => Skipped,part_file => PartFile,slots => Slots,selected => Mask}.

%% Create only selected files. Keep any existing files intact.
-spec create_layout(map()) -> ok | {error, term()}.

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

%% Whole-piece read for callers that treat missing data as zeros.
-spec read_piece(map(), non_neg_integer()) -> {ok, binary()} | {error, term()}.
read_piece(State, Index) ->
    case piece_range(State, Index) of
        {ok, Off, Size} ->
            read_slices(State, slices_range(State, Off, Off + Size), zeros);
        {error, _Reason} = Err ->
            Err
    end.

%% Read a block for upload serving; an unreadable file is an error, never
%% a zero-filled block that would corrupt the remote peer.
-spec read_block(map(), non_neg_integer(), non_neg_integer(), pos_integer()) ->
    {ok, binary()} | {error, term()}.
read_block(State, Index, Begin, Length) when Begin >= 0, Length > 0 ->
    case piece_range(State, Index) of
        {ok, Off, Size} when Begin + Length =< Size ->
            read_slices(State, slices_range(State, Off + Begin, Off + Begin + Length), error);
        {ok, _Off, _Size} ->
            {error, bad_block_range};
        {error, _Reason} = Err ->
            Err
    end;
read_block(_State, _Index, _Begin, _Length) ->
    {error, bad_block_range}.

%% Read a block for serving from a long-lived reader: the calling process
%% owns the descriptor cache and gets the state back to keep for its next
%% read (the same bounded LRU as writes), so a seeding torrent does not
%% open and close a descriptor per block.
-spec read_block_cached(map(), non_neg_integer(), non_neg_integer(), pos_integer()) ->
          {ok, binary(), map()} | {error, term(), map()}.
read_block_cached(State, Index, Begin, Length) when Begin >= 0, Length > 0 ->
    case piece_range(State, Index) of
        {ok, Off, Size} when Begin + Length =< Size ->
            read_slices_cached(State, slices_range(State, Off + Begin, Off + Begin + Length), error, []);
        {ok, _Off, _Size} ->
            {error, bad_block_range, State};
        {error, Reason} ->
            {error, Reason, State}
    end;
read_block_cached(State, _Index, _Begin, _Length) ->
    {error, bad_block_range, State}.

%% Read a block for resume hash-checking; missing files or regions read as
%% zeros so a partially downloaded torrent just fails those pieces.
-spec read_block_zero_fill(map(), non_neg_integer(), non_neg_integer(), pos_integer()) ->
    {ok, binary()} | {error, term()}.
read_block_zero_fill(State, Index, Begin, Length) when Begin >= 0, Length > 0 ->
    case piece_range(State, Index) of
        {ok, Off, Size} when Begin + Length =< Size ->
            read_slices(State, slices_range(State, Off + Begin, Off + Begin + Length), zeros);
        {ok, _Off, _Size} ->
            {error, bad_block_range};
        {error, _Reason} = Err ->
            Err
    end;
read_block_zero_fill(_State, _Index, _Begin, _Length) ->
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
            Size = edl_bt_metainfo:piece_size(MI, Index),
            {ok, Index * PL, Size};
        false ->
            {error, {bad_piece_index, Index}}
    end.

touched(State, Index) ->
    {ok,Off,Size} = piece_range(State,Index),
    [I || {I,_,_,_} <- slices_range(State,Off,Off+Size)].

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

create_layout(#{files := Entries, metainfo := MI, owner := Owner} = Layout) ->
    Excluded = maps:merge(maps:get(padding,MI,#{}),maps:get(omitted,Layout,#{})),
    Prepared = case Layout of
        #{slots := Slots,part_file := Path} when map_size(Slots) > 0 -> filelib:ensure_dir(Path);
        _ -> ok
    end,
    case Prepared of
        ok -> create_layout(Owner,[E || {I,_,_,_} = E <- tuple_to_list(Entries), not maps:is_key(I,Excluded)]);
        Error -> Error
    end.

create_layout(_,[]) ->
    ok;
create_layout(Owner,[{_Idx, Path, _Len, _Off} | Rest]) ->
    case filelib:ensure_dir(Path) of
        ok ->
            %% [append] creates missing files and never truncates existing ones
            case edl_output:open(Owner,Path, [append, raw, binary]) of
                {ok, Fd} -> _ = file:close(Fd), create_layout(Owner,Rest);
                {error, _Reason} = Err -> Err
            end;
        {error, _Reason} = Err ->
            Err
    end.

write_slices(State, Slices, Data) ->
    write_slices(State, Slices, Data, []).

write_slices(State, [], _Data, _Acc) ->
    {ok, State};
write_slices(#{metainfo := #{padding := Pads}} = S, [{I,_,_,_} | Rest], Data, Acc)
  when is_map_key(I, Pads) ->
    write_slices(S, Rest, Data, Acc);
write_slices(#{omitted := Skip} = S,[{I,Off,Start,Len}|Rest],Data,Acc) when is_map_key(I,Skip) ->
    case part_io(S,I,Off,{write,binary:part(Data,Start,Len)}) of
        ok -> write_slices(S,Rest,Data,Acc);
        Error -> Error
    end;
write_slices(State0, [{Idx, FileOff, DataOff, Len} | Rest], Data, Acc) ->
    case fd_rw(State0, Idx) of
        {ok, Fd, Temporary, State1} ->
            Result = file:pwrite(Fd, FileOff, binary:part(Data, DataOff, Len)),
            case Temporary of
                true -> _ = file:close(Fd);
                false -> ok
            end,
            case Result of
                ok -> write_slices(State1, Rest, Data, Acc);
                {error, _Reason} = Err -> Err
            end;
        {error, _Reason} = Err ->
            Err
    end.

part_io(#{part_file := Path,slots := Slots,files := Entries,
          metainfo := #{piece_length := PL}},I,Off,Op) ->
    {_,_,_,Start} = element(I+1,Entries),
    Pos = Start+Off,
    case maps:find(Pos div PL,Slots) of
        error -> {error,enoent};
        {ok,Slot} ->
            Modes = case Op of {write,_} -> [read,write]; _ -> [read] end,
            case file:open(Path,[binary,raw|Modes]) of
                {ok,Fd} ->
                    At = Slot*PL + (Pos rem PL),
                    try
                        case Op of
                            {write,Bin} -> file:pwrite(Fd,At,Bin);
                            {read,N} -> file:pread(Fd,At,N)
                        end
                    after file:close(Fd) end;
                Error -> Error
            end
    end.

read_slices(State, Slices, Missing) ->
    read_slices(State, Slices, Missing, []).

read_slices_cached(State, [], _Missing, Acc) ->
    {ok, iolist_to_binary(lists:reverse(Acc)), State};
read_slices_cached(State, [{Idx, FileOff, _DataOff, Len} | Rest], Missing, Acc) ->
    case read_file_range_cached(State, Idx, FileOff, Len, Missing) of
        {{ok, Bin}, State1} -> read_slices_cached(State1, Rest, Missing, [Bin | Acc]);
        {{error, Reason}, State1} -> {error, Reason, State1}
    end.

read_file_range_cached(#{omitted := Skip} = S,I,Off,Len,Missing) when is_map_key(I,Skip) ->
    {read_file_range(S,I,Off,Len,Missing),S};
read_file_range_cached(#{metainfo := #{padding := Pads}} = S, I, _, Len, _) when is_map_key(I, Pads) ->
    {{ok, <<0:(8*Len)>>}, S};
read_file_range_cached(#{files := Entries, fds := Fds, fd_order := Order, owner := Owner} = State, Idx, FileOff, Len, Missing) ->
    {Idx, Path, _, _} = element(Idx + 1, Entries),
    case {Owner =:= self(), maps:find(Idx, Fds)} of
        {true, {ok, Fd}} ->
            pread(Fd, FileOff, Len, Missing, State#{fd_order := touch(Idx, Order)});
        {true, error} ->
            case file:open(Path, [read, raw, binary]) of
                {ok, Fd} ->
                    State1 = State#{fds := maps:put(Idx, Fd, Fds), fd_order := [Idx | Order]},
                    pread(Fd, FileOff, Len, Missing, evict(State1));
                {error, Reason} ->
                    {missing(Len, Missing, Reason), State}
            end;
        {false, _} ->
            %% not the owner of the cache: read through a temporary
            %% descriptor and leave the state's descriptors alone
            case file:open(Path, [read, raw, binary]) of
                {ok, Fd} ->
                    {Result, _Same} = pread(Fd, FileOff, Len, Missing, State),
                    _ = file:close(Fd),
                    {Result, State};
                {error, Reason} ->
                    {missing(Len, Missing, Reason), State}
            end
    end.

pread(Fd, FileOff, Len, Missing, State) ->
    case file:pread(Fd, FileOff, Len) of
        {ok, Bin} -> {pad(Bin, Len, Missing), State};
        eof -> {missing(Len, Missing), State};
        {error, Reason} -> {missing(Len, Missing, Reason), State}
    end.

read_slices(_State, [], _Missing, Acc) ->
    {ok, iolist_to_binary(lists:reverse(Acc))};
read_slices(State, [{Idx, FileOff, _DataOff, Len} | Rest], Missing, Acc) ->
    case read_file_range(State, Idx, FileOff, Len, Missing) of
        {ok, Bin} -> read_slices(State, Rest, Missing, [Bin | Acc]);
        {error, _Reason} = Err -> Err
    end.

%% Open descriptors are cached in a bounded LRU: a torrent with thousands
%% of files must not keep every fd open.
fd_rw(#{files := Entries, fds := Fds, fd_order := Order, owner := Owner} = State, Idx) ->
    %% a cached raw fd is only usable by the process that opened it
    Cached = case maps:find(Idx, Fds) of
                 {ok, CachedFd} ->
                     case maps:get(owner, State, undefined) =:= self() of
                         true -> {ok, CachedFd};
                         false -> error
                     end;
                 error ->
                     error
             end,
    case Cached of
        {ok, Fd} ->
            %% the owner reuses its cached descriptor
            {ok, Fd, false, State#{fd_order := touch(Idx, Order)}};
        error when Owner =:= self() ->
            %% the owner caches a new descriptor
            {Idx, Path, _Len, _Off} = element(Idx + 1, Entries),
            case filelib:ensure_dir(Path) of
                ok ->
                    case edl_output:open(Owner,Path, [read, write, raw, binary]) of
                        {ok, Fd} ->
                            State1 = State#{fds := maps:put(Idx, Fd, Fds),
                                            fd_order := [Idx | Order]},
                            {ok, Fd, false, evict(State1)};
                        {error, _Reason} = Err ->
                            Err
                    end;
                {error, _Reason} = Err ->
                    Err
            end;
        error ->
            %% any other process (a write worker) opens and closes its own
            %% descriptor; raw fds are owner-checked and must not be shared
            {Idx, Path, _Len, _Off} = element(Idx + 1, Entries),
            case filelib:ensure_dir(Path) of
                ok ->
                    case edl_output:open(Owner,Path, [read, write, raw, binary]) of
                        {ok, Fd} -> {ok, Fd, true, State};
                        {error, _Reason} = Err -> Err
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

%% Read a byte range from one file. A cached fd is used only by the
%% process that opened it; any other caller opens a temporary one.
%% Missing/short data is zero-filled for hash-checking (Missing = zeros)
%% and reported as {error, eof} when serving (Missing = error).
read_file_range(#{omitted := Skip} = S,I,Off,Len,Missing) when is_map_key(I,Skip) ->
    case part_io(S,I,Off,{read,Len}) of
        {ok,Bin} -> pad(Bin,Len,Missing);
        eof -> missing(Len,Missing);
        {error,Reason} -> missing(Len,Missing,Reason)
    end;
read_file_range(#{metainfo := #{padding := Pads}}, I, _, Len, _) when is_map_key(I, Pads) ->
    {ok, <<0:(8*Len)>>};
read_file_range(#{files := Entries, fds := Fds, owner := Owner} = _State, Idx, FileOff, Len, Missing) ->
    Opened = case maps:find(Idx, Fds) of
                 {ok, Fd} when Owner =:= self() -> {ok, Fd, false};
                 _ -> open_temporary(Entries, Idx)
             end,
    case Opened of
        {ok, ReadFd, IsTemporary} ->
            Read = case file:pread(ReadFd, FileOff, Len) of
                       {ok, Bin} -> pad(Bin, Len, Missing);
                       eof -> missing(Len, Missing);
                       {error, Reason} -> missing(Len, Missing, Reason)
                   end,
            case IsTemporary of
                true -> _ = file:close(ReadFd);
                false -> ok
            end,
            Read;
        error ->
            missing(Len, Missing, enoent)
    end.

open_temporary(Entries, Idx) ->
    {Idx, Path, _, _} = element(Idx + 1, Entries),
    case file:open(Path, [read, raw, binary]) of
        {ok, Fd} -> {ok, Fd, true};
        {error, _Reason} -> error
    end.

%% A short read (fewer bytes than the piece expects) is zero-filled for
%% hash-checking and an error when serving.
pad(Bin, Len, _Missing) when byte_size(Bin) >= Len -> {ok, Bin};
pad(Bin, Len, zeros) -> {ok, <<Bin/binary, (zeros(Len - byte_size(Bin)))/binary>>};
pad(_Bin, _Len, error) -> {error, eof}.

missing(Len, zeros) -> {ok, zeros(Len)};
missing(_Len, error) -> {error, eof}.

missing(Len, zeros, _Reason) -> {ok, zeros(Len)};
missing(_Len, error, Reason) -> {error, Reason}.

zeros(N) ->
    binary:copy(<<0>>, N).
