%% Per-download storage worker: owns the `<dir>/<name>.part` file.
%%
%% All disk work runs here, never in the download coordinator: block writes
%% at their file offsets, MD4 part verification, the resume read of existing
%% parts, and the final rename of the verified `.part` file to `<dir>/<name>`.
%% The file is opened with pwrite/2 (raw, binary) so blocks can arrive in any
%% order.
%%
%% `hash_existing/2` hashes the complete parts already on disk in this
%% process and reports `{edl_ed2k_hashed, Store, [{PartIndex, MD4}]}` to the
%% caller; the caller decides which of them match an accepted hashset.
-module(edl_ed2k_store).
-include_lib("kernel/include/file.hrl").
-behaviour(gen_server).

-export([start_link/1, read/3, write/3, verify_part/3, verify_part_async/4, hash_existing/2,
         finalize/1, finalize_fetch/2, close/1, paths/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-record(state, {
    fd = undefined :: file:io_device() | undefined,
    output_owner,
    part_path :: binary(),
    final_path :: binary(),
    size :: non_neg_integer(),
    aich = undefined,
    roots = #{},
    finalized = false :: boolean()
}).

%% Opts: #{dir => binary(), name => binary(), size => non_neg_integer()}
-spec start_link(map()) -> {ok, pid()} | {error, term()}.
start_link(Opts) ->
    gen_server:start_link(?MODULE, Opts#{output_owner => self()}, []).

%% Upload peers read through the existing storage descriptor so that
%% a rename or path replacement cannot redirect a partial upload.
read(Store, Offset, Len) ->
    gen_server:call(Store, {read, Offset, Len}, 5000).

%% Write Data at Offset (bytes are bounds-checked against the file size).
-spec write(pid(), non_neg_integer(), binary()) -> ok | {error, term()}.
write(Store, Offset, Data) ->
    gen_server:call(Store, {write, Offset, Data}, 30000).

%% MD4 of one part from disk; a part that is not completely on disk is a
%% mismatch (it cannot match a hash of full part bytes).
-spec verify_part(pid(), non_neg_integer(), binary()) -> {ok, match | mismatch} | {error, term()}.
verify_part(Store, Index, ExpectedMd4) ->
    gen_server:call(Store, {verify_part, Index, ExpectedMd4}, 60000).

%% Verify a part in the worker without blocking the caller: the result
%% arrives as {edl_ed2k_verified, Store, Index, Result}.
-spec verify_part_async(pid(), non_neg_integer(), binary(), pid()) -> ok.
verify_part_async(Store, Index, ExpectedMd4, Notify) ->
    gen_server:cast(Store, {verify_part_async, Index, ExpectedMd4, Notify}).

%% Start hashing the complete parts currently on disk; the result arrives as
%% `{edl_ed2k_hashed, Store, [{Index, Md4}]}`.
-spec hash_existing(pid(), pid()) -> ok.
hash_existing(Store, Notify) ->
    gen_server:cast(Store, {hash_existing, Notify}).

%% Close the file and rename `<name>.part` to `<name>`.
-spec finalize(pid()) -> ok | {error, term()}.
finalize(Store) ->
    gen_server:call(Store, finalize, 30000).

-spec close(pid()) -> ok.
close(Store) ->
    %% bounded: a store stuck hashing an existing .part is killed rather than
    %% blocking the caller forever
    try gen_server:stop(Store, normal, 5000) of
        _ -> ok
    catch
        exit:{timeout, _} -> exit(Store, kill), ok;
        _:_ -> ok
    end.

-spec paths(pid()) -> {binary(), binary()}.
paths(Store) ->
    gen_server:call(Store, paths).

%% --- gen_server --------------------------------------------------------------

init(Opts) ->
    Dir = maps:get(dir, Opts),
    Size = maps:get(size, Opts),
    case edl_path:safe_name(maps:get(name, Opts)) of
        {ok, Name} ->
            %% the suffixed .part component must fit NAME_MAX as well
            PartName = <<Name/binary, ".part">>,
            case edl_path:valid_component(PartName) of
                true ->
                    PartPath = filename:join(Dir, PartName),
                    FinalPath = filename:join(Dir, Name),
                    {ok, #state{output_owner = maps:get(output_owner,Opts),part_path = PartPath, final_path = FinalPath, size = Size,
                                finalized = maps:get(finalized,Opts,false),
                                aich = maps:get(aich, Opts, undefined)}};
                false ->
                    {stop, invalid_name}
            end;
        {error, _} ->
            {stop, invalid_name}
    end.

handle_call({read, Offset, Len}, _, #state{fd = Fd, size = Size} = S)
  when Fd =/= undefined, is_integer(Offset), Offset >= 0, is_integer(Len),
       Len > 0, Len =< 3*184320, Offset+Len =< Size ->
    {reply, file:pread(Fd, Offset, Len), S};
handle_call({write, Offset, Data}, _From, S) when is_integer(Offset), Offset >= 0, is_binary(Data) ->
    case Offset + byte_size(Data) =< S#state.size of
        false ->
            {reply, {error, out_of_range}, S};
        true ->
            case ensure_open(S) of
                {ok, Fd} ->
                    {reply, file:pwrite(Fd, Offset, Data), S#state{fd = Fd}};
                {error, _} = E ->
                    {reply, E, S}
            end
    end;
handle_call({verify_part, Index, Expected}, _From, S)
  when is_integer(Index), Index >= 0, is_binary(Expected), byte_size(Expected) =:= 16 ->
    case part_bounds(Index, S#state.size) of
        error ->
            {reply, {error, bad_part}, S};
        {ok, Offset, Len} ->
            case ensure_open(S) of
                {ok, Fd} ->
                    S1 = S#state{fd = Fd},
                    {Result, S2} = verify(Fd, Index, Offset, Len, Expected, S1),
                    {reply, Result, S2};
                {error, _} = E ->
                    {reply, E, S}
            end
    end;
handle_call(finalize, _From, S) ->
    case valid_root(S) of
        true -> finalize_file(S);
        false -> {reply, {error, aich_mismatch}, S}
    end;
handle_call(paths, _From, S) ->
    {reply, {S#state.part_path, S#state.final_path}, S};
handle_call(_Req, _From, S) ->
    {reply, {error, unknown_call}, S}.

handle_cast({verify_part_async, Index, Expected, Notify}, S) ->
    case part_bounds(Index, S#state.size) of
        error ->
            Notify ! {edl_ed2k_verified, self(), Index, {error, bad_part}},
            {noreply, S};
        {ok, Offset, Len} ->
            case ensure_open(S) of
                {ok, Fd} ->
                    S1 = S#state{fd = Fd},
                    {Result, S2} = verify(Fd, Index, Offset, Len, Expected, S1),
                    Notify ! {edl_ed2k_verified, self(), Index, Result},
                    {noreply, S2};
                {error, _} = E ->
                    Notify ! {edl_ed2k_verified, self(), Index, E},
                    {noreply, S}
            end
    end;
%% Recheck a restored seed without opening the final file for writing.
handle_cast({hash_existing, Notify}, #state{finalized = true,final_path = Path,size = Size} = S) ->
    {Hashes,Next} = try
        {ok,#file_info{type = regular,links = 1,size = Size}} = file:read_link_info(Path),
        {ok,Fd} = file:open(Path,[read,binary,raw]),
        try hash_existing_loop(Fd,S#state{roots = #{}},0,[]) after file:close(Fd) end
    catch _:_ -> {[],S} end,
    Notify ! {edl_ed2k_hashed,self(),Hashes},
    {noreply,Next};
handle_cast({hash_existing, Notify}, S) ->
    case ensure_open(S) of
        {ok, Fd} ->
            {Hashes, S1} = hash_existing_loop(Fd, S, 0, []),
            Notify ! {edl_ed2k_hashed, self(), Hashes},
            {noreply, S1#state{fd = Fd}};
        {error, _} ->
            Notify ! {edl_ed2k_hashed, self(), []},
            {noreply, S}
    end;
handle_cast(_Msg, S) ->
    {noreply, S}.

handle_info(_Info, S) ->
    {noreply, S}.

terminate(_Reason, S) ->
    close_fd(S#state.fd),
    ok.

code_change(_OldVsn, S, _Extra) ->
    {ok, S}.

%% --- helpers -----------------------------------------------------------------

ensure_open(#state{finalized = true}) ->
    {error, finalized};
ensure_open(S = #state{fd = undefined}) ->
    _ = filelib:ensure_dir(S#state.part_path),
    try edl_output:open(S#state.output_owner,S#state.part_path, [raw, binary, read, write]) of
        {ok, Fd} -> {ok, Fd};
        {error, Reason} -> {error, Reason}
    catch
        error:Reason -> {error, Reason}
    end;
ensure_open(S) ->
    {ok, S#state.fd}.

%% file:truncate/1 cuts at the current position, so seek first
truncate_fd(Fd, Size) ->
    case file:position(Fd, Size) of
        {ok, _} -> _ = file:truncate(Fd), ok;
        {error, _} -> ok
    end.

close_fd(undefined) ->
    ok;
close_fd(Fd) ->
    _ = try file:close(Fd) catch _:_ -> ok end,
    ok.

%% Part geometry from the file size (data part count, aMule rule).
part_bounds(Index, Size) ->
    PartSize = edl_ed2k_hash:part_size(),
    Count = edl_ed2k_hash:part_count(Size),
    case Index < Count of
        true ->
            Offset = Index * PartSize,
            {ok, Offset, min(PartSize, Size - Offset)};
        false ->
            error
    end.

%% Calculate both digests from the same read, including during resume.
record_root(#state{aich = undefined} = S, _, _) -> S;
record_root(S, Index, Data) ->
    Count = edl_ed2k_hash:part_count(S#state.size),
    Root = edl_ed2k_hash:aich_part(Data, Index, Count),
    S#state{roots = (S#state.roots)#{Index => Root}}.

verify(Fd, Index, Offset, Len, Expected, S) ->
    case read_exact(Fd, Offset, Len) of
        {ok, Data} ->
            case edl_md4:hash(Data) =:= Expected of
                true -> {{ok, match}, record_root(S, Index, Data)};
                false -> {{ok, mismatch}, S}
            end;
        short -> {{ok, mismatch}, S};
        {error, _} = E -> {E, S}
    end.

hash_existing_loop(Fd, S, Index, Acc) ->
    case part_bounds(Index, S#state.size) of
        error ->
            {lists:reverse(Acc), S};
        {ok, Offset, Len} ->
            case read_exact(Fd, Offset, Len) of
                {ok, Data} ->
                    hash_existing_loop(Fd, record_root(S, Index, Data), Index + 1,
                                       [{Index, edl_md4:hash(Data)} | Acc]);
                _ -> {lists:reverse(Acc), S}
            end
    end.

read_exact(Fd, Offset, Len) ->
    read_exact(Fd, Offset, Len, []).

read_exact(_Fd, _Offset, 0, Acc) ->
    {ok, iolist_to_binary(lists:reverse(Acc))};
read_exact(Fd, Offset, Len, Acc) ->
    case file:pread(Fd, Offset, Len) of
        {ok, Data} when byte_size(Data) =:= Len ->
            {ok, iolist_to_binary(lists:reverse([Data | Acc]))};
        {ok, Data} when byte_size(Data) > 0 ->
            read_exact(Fd, Offset + byte_size(Data), Len - byte_size(Data), [Data | Acc]);
        eof ->
            short;
        {ok, <<>>} ->
            short;
        {error, Reason} ->
            {error, Reason}
    end.

valid_root(#state{aich = undefined}) -> true;
valid_root(#state{size = Size, aich = Expected, roots = Roots}) ->
    Count = edl_ed2k_hash:part_count(Size),
    map_size(Roots) =:= Count andalso
        edl_ed2k_hash:aich_assemble([maps:get(I, Roots) || I <- lists:seq(0, Count - 1)]) =:= Expected.

%% A fleet manifest authenticates bytes relative to the executor. The
%% owner must independently check the original link before renaming.
%% Called in the monitored fetch verifier, never the session process.
finalize_fetch(Path,#{size := Size,hash := Hash,name := Name,aich := Aich} = Spec) ->
    try
        Size = filelib:file_size(Path),
        S = #state{size=Size,aich=Aich,part_path=Path,output_owner=maps:get(output_owner,Spec,self()),
                   final_path=filename:join(filename:dirname(Path),Name)},
        {ok,Fd} = file:open(Path,[read,binary,raw]),
        {Chunks,Checked} = try hash_existing_loop(Fd,S,0,[]) after file:close(Fd) end,
        #{root := Hash} = edl_ed2k_hash:assemble(Size,[H || {_,H} <- Chunks]),
        true = valid_root(Checked),
        {reply,Result,_} = finalize_file(Checked),
        Result
    catch _:_ -> {error,invalid_content} end.

finalize_file(#state{finalized = true} = S) -> {reply,ok,S};
finalize_file(S) ->
    %% every part was verified: trim any stale bytes past the file size
    %% before the file takes its final name
    S1 = case S#state.fd of
             undefined -> S;
             Fd -> truncate_fd(Fd, S#state.size), close_fd(Fd), S#state{fd = undefined}
         end,
    S2 = S1#state{finalized = true},
    case file:read_link_info(S#state.final_path,[raw]) =/= {error,enoent} andalso
         not edl_destination:replace_allowed(S#state.output_owner,S#state.final_path) of
        true ->
            {reply, {error, already_exists}, S2};
        false ->
            Result = file:rename(S#state.part_path, S#state.final_path),
            case Result of
                ok -> edl_output:renamed(S#state.output_owner,S#state.part_path,S#state.final_path);
                _ -> ok
            end,
            {reply,Result,S2}
    end.
