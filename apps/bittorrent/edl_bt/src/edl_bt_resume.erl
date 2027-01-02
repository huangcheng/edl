%% Local fast resume for unchanged layouts. This is an optional hint, never
%% a source of file ownership or paths. All calls run in disk workers.
-module(edl_bt_resume).
-include_lib("kernel/include/file.hrl").
-export([stamps/1,written/2,load/3,save/5]).

-define(MAX_BYTES, 262144).
-define(MAX_FILES, 4096).

%% The stamp set does not include the shared-piece part file. Recheck it
%% even if all destination paths happen to exist from a different selection.
stamps(#{omitted := _}) -> disabled;
stamps(#{files := Files} = Storage) when tuple_size(Files) =< ?MAX_FILES ->
    snapshot(Storage,lists:seq(0,tuple_size(Files)-1));
stamps(_) -> disabled.

written(#{omitted := _},_) -> disabled;
written(#{files := Files} = Storage,I) when tuple_size(Files) =< ?MAX_FILES ->
    snapshot(Storage,edl_bt_storage:touched(Storage,I));
written(_,_) -> disabled.

snapshot(#{files := Files,metainfo := MI},Indexes) ->
    try
        true = application:get_env(edl_bt,fast_resume,true),
        Pads = maps:get(padding,MI,#{}),
        maps:from_list([{I,stamp(element(I+1,Files))} || I <- Indexes,not is_map_key(I,Pads)])
    catch _:_ -> disabled end.

stamp({_,Path,Limit,_}) ->
    {ok,#file_info{type=regular,links=1,major_device=Dev,inode=Inode,
                   size=Size,mtime=M,ctime=C}} = file:read_link_info(Path,[raw,{time,posix}]),
    true = Size =< Limit,
    {Dev,Inode,Size,M,C}.

%% Bound disk usage even when torrents are never opened again. Colliding
%% slots can only lose a cache hit: the full identity authenticates the data.
location(Dir,#{metainfo := MI,files := Files},Stamps) ->
    Layout = {maps:get(info_hash,MI),maps:get(piece_count,MI),maps:get(piece_length,MI),
              maps:get(piece_sizes,MI,undefined),Files},
    <<Slot,_/binary>> = Id = crypto:hash(sha256,term_to_binary(Layout)),
    Root = filename:join(Dir,<<"bt-resume">>),
    Name = edl_hex:encode(<<Slot>>),
    Guard = digest(Files,Stamps),
    {Root,Name,<<"bt-resume-v1",Id/binary,Guard/binary>>}.

%% File times can have whole-second granularity. Bind small files in full,
%% and sample the head, middle and tail of larger files as an extra guard.
digest(Files,Stamps) ->
    Ctx = crypto:hash_init(sha256),
    End = lists:foldl(fun({I,Stamp},Acc) ->
        Entry = {_,Path,_,_} = element(I+1,Files),
        Stamp = stamp(Entry),
        {_,_,Size,_,_} = Stamp,
        {ok,F} = file:open(Path,[read,raw,binary]),
        try
            Ranges = case Size of
                0 -> [];
                _ when Size =< 12288 -> [{0,Size}];
                _ -> [{0,4096},{Size div 2 - 2048,4096},{Size-4096,4096}]
            end,
            Data = [begin {ok,B} = file:pread(F,Off,N), N = byte_size(B), B end
                    || {Off,N} <- Ranges],
            Stamp = stamp(Entry),
            crypto:hash_update(Acc,[term_to_binary({I,Stamp}),Data])
        after file:close(F) end
    end,Ctx,lists:sort(maps:to_list(Stamps))),
    crypto:hash_final(End).

save(Dir,#{metainfo := #{piece_count := Count}} = Storage,Stamps,Have,Bytes)
  when is_map(Stamps), Have > 0, Count =< 1048576 ->
    try
        {Root,Name,AAD} = location(Dir,Storage,Stamps),
        ok = filelib:ensure_path(Root),
        {ok,#file_info{type=directory}} = file:read_link_info(Root,[raw]),
        Bits = base64:encode(binary:encode_unsigned(Have)),
        ok = edl_checkpoint:save(Root,Name,AAD,?MAX_BYTES,#{bits => Bits,bytes => Bytes})
    catch _:_ -> miss end;
save(_,_,_,_,_) -> miss.

load(Dir,#{metainfo := #{piece_count := Count,total_size := Total}} = Storage,Stamps)
  when is_map(Stamps), Count =< 1048576 ->
    try
        {Root,Name,AAD} = location(Dir,Storage,Stamps),
        {ok,#file_info{type=directory}} = file:read_link_info(Root,[raw]),
        #{<<"bits">> := Bits,<<"bytes">> := Bytes} = edl_checkpoint:load(Root,Name,AAD,?MAX_BYTES),
        Raw = base64:decode(Bits),
        true = byte_size(Raw) =< (Count+7) div 8,
        Have = binary:decode_unsigned(Raw),
        true = Have > 0 andalso Have bsr Count =:= 0,
        true = is_integer(Bytes) andalso Bytes > 0 andalso Bytes =< Total,
        Stamps = stamps(Storage),
        {ok,Have,Bytes}
    catch _:_ -> miss end;
load(_,_,_) -> miss.
