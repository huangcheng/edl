%% Offline migration, run from the operator's Erlang shell. Both paths
%% are explicit local choices. No path from a remote RPC is accepted.
%% The native gap map is not a proof of downloaded data. An imported
%% file goes through the normal storage worker's hash check on add.
-module(edl_ed2k_met).
-include_lib("kernel/include/file.hrl").
-export([import/2,export/3]).

import(Path,Dir) ->
    guarded(fun() ->
        {Met,Data} = pair(Path),
        F = read(Met,4194304),
        Bin = try file:read(F,4194305) after file:close(F) end,
        {ok,Record} = case Bin of
            {ok,B} -> edl_ed2k_part_met:decode(B);
            _ -> error
        end,
        #{name := Name,size := Size} = Record,
        Target = filename:join(Dir,<<Name/binary,".part">>),
        absent(filename:join(Dir,Name)),
        create(Target,fun(To) ->
            case Record of
                #{split := true} -> import_split(filename:rootname(Data),To,Size);
                _ -> copy(Data,To,0,Size)
            end,
            ok = file:sync(To),
            {ok,edl_ed2k_part_met:file_link(Record)}
        end)
    end).

%% PartFileConvert.cpp maps <prefix>.<one-based index>.part to
%% (index-1)*PARTSIZE. Only probe bounded sibling names, one file at a time.
import_split(Prefix,To,Size) ->
    Step = edl_ed2k_hash:part_size(),
    Count = edl_ed2k_hash:part_count(Size),
    Found = lists:foldl(fun(I,Acc) ->
        Off = (I-1)*Step,
        Suffix = integer_to_binary(I),
        Names = lists:usort([<<Prefix/binary,".",(binary:copy(<<"0">>,max(0,W-byte_size(Suffix))))/binary,
                               Suffix/binary,".part">> || W <- [1,2,3,4]]),
        case [P || P <- Names,file:read_link_info(P)=/={error,enoent}] of
            [] -> Acc;
            [One] -> copy(One,To,Off,min(Step,Size-Off)),true;
            _ -> throw(duplicate_part)
        end
    end,false,lists:seq(1,Count)),
    Found orelse throw(missing_parts).

copy(Path,To,Offset,Limit) ->
    From = read(Path,Limit),
    try
        {ok,Offset} = file:position(To,Offset),
        {ok,_} = file:copy(From,To,Limit)
    after file:close(From) end.

export(Link,Dir,Path) ->
    guarded(fun() ->
        {Met,Data} = pair(Path),
        absent(Met),
        {ok,#{name := Name,size := Size,hash := Root,hashset := Set} = File} = edl_ed2k_link:download(Link),
        PartSize = edl_ed2k_hash:part_size(),
        Expected = case Set of
            undefined when Size<PartSize -> {Root};
            undefined -> throw(hashset_required);
            _ -> Set
        end,
        From = read(filename:join(Dir,<<Name/binary,".part">>),Size),
        try
            create(Data,fun(To) ->
                Gaps = copy_parts(From,To,Size,Expected,0,[]),
                ok = file:sync(To),
                {ok,#file_info{mtime = Time}} = file:read_file_info(Data,[{time,posix}]),
                {ok,Bin} = edl_ed2k_part_met:encode(File#{mtime => Time,gaps => Gaps}),
                create(Met,fun(Out) -> ok = file:write(Out,Bin),ok = file:sync(Out) end)
            end)
        after file:close(From) end
    end).

guarded(F) ->
    try F()
    catch throw:Reason -> {error,Reason}; _:_ -> {error,invalid_part_met} end.

pair(Path) ->
    Bin = unicode:characters_to_binary(Path),
    true = filename:extension(Bin)=:= <<".met">>,
    Data = filename:rootname(Bin),
    true = filename:extension(Data)=:= <<".part">>,
    {Bin,Data}.

absent(P) ->
    case file:read_link_info(P) of {error,enoent} -> ok; _ -> throw(destination_exists) end.

read(P,Max) ->
    {ok,#file_info{type = regular,size = N}} = file:read_link_info(P),
    true = N=<Max,
    {ok,F} = file:open(P,[read,binary,raw]),
    F.

create(Path,Fun) ->
    case file:open(Path,[binary,raw,write,exclusive]) of
        {ok,F} ->
            try
                try Fun(F) after ok = file:close(F) end
            catch C:R:Stack ->
                file:delete(Path),
                erlang:raise(C,R,Stack)
            end;
        {error,eexist} -> throw(destination_exists);
        _ -> throw(write_failed)
    end.

copy_parts(_,_,_,Set,I,Acc) when I=:=tuple_size(Set) -> lists:reverse(Acc);
copy_parts(In,Out,Size,Set,I,Acc) ->
    Part = edl_ed2k_hash:part_size(),
    Off = I*Part,
    N = min(Part,Size-Off),
    Result = case file:pread(In,Off,N) of
        {ok,B} when byte_size(B)=:=N ->
            case edl_md4:hash(B)=:=element(I+1,Set) of
                true -> ok = file:pwrite(Out,Off,B),Acc;
                false -> [{Off,Off+N}|Acc]
            end;
        {error,_} -> throw(read_failed);
        _ -> [{Off,Off+N}|Acc]
    end,
    copy_parts(In,Out,Size,Set,I+1,Result).
