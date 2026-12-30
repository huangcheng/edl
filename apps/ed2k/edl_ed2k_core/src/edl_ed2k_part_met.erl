%% aMule PartFile.cpp LoadPartFile / SavePartFile, DataFileVersion.h,
%% FileTags.h and protocol/ed2k/Constants.h. Old-style tags use a uint16
%% name length, including named gap pairs. The end is exclusive on disk.
-module(edl_ed2k_part_met).
-export([decode/1,encode/1,file_link/1]).

-define(OLD_MAX,4290048000).
-define(MAX,16#4000000000).
-define(MAX_TAGS,65536).

decode(Bin) when is_binary(Bin),byte_size(Bin)=<4194304 ->
    try
        {V,Time,Hash,Inline,<<Count:32/little,Body/binary>>} = header(Bin),
        true = Count=< ?MAX_TAGS,
        {ok,Tags,TailData} = edl_ed2k_wire:decode_tags(Body,Count),
        [Sz] = values(2,Tags),
        Size = integer(Sz),
        true = Size>0 andalso Size=< ?MAX andalso (V=:=16#e2 orelse Size=< ?OLD_MAX),
        %% SavePartFile emits a Unicode name followed by its legacy
        %% fallback. A fallback must never override the selected name.
        [{str,Raw}|Tail] = values(1,Tags),
        true = length(Tail)=<1,
        Name = case Raw of <<16#ef,16#bb,16#bf,U/binary>> -> U; _ -> Raw end,
        Aich = case values(16#27,Tags) of [] -> undefined; [{str,A}] -> A end,
        Parts = parts(V,Inline,TailData,Size),
        Hashes = [H || <<H:16/binary>> <= Parts],
        Link = make_link(Name,Size,Hash,Hashes,Aich),
        {ok,File} = edl_ed2k_link:download(Link),
        Name = maps:get(name,File),
        Meta = File#{mtime => Time,gaps => gaps(Tags,Size)},
        case V of
            16#e1 -> {ok,Meta#{split => true}};
            _ -> {ok,Meta}
        end
    catch _:_ -> {error,invalid_part_met} end;
decode(_) -> {error,invalid_part_met}.

%% aMule PartFile.cpp LoadPartFile. The 0.48 split header has a
%% zero dword and an inline hashset. Other E1 files seek to byte 2
%% for the date, followed by the root and tags, without a part count.
header(<<16#e1,Probe:32/little,_/binary>> = Bin) when Probe=/=0 ->
    <<16#e1,_,Time:32/little,Hash:16/binary,Tags/binary>> = Bin,
    {16#e1,Time,Hash,<<>>,Tags};
header(<<V,Time:32/little,Hash:16/binary,N:16/little,Parts:(16*N)/binary,Tags/binary>>)
  when V=:=16#e0; V=:=16#e1; V=:=16#e2 ->
    {V,Time,Hash,Parts,Tags}.

%% The hybrid tail starts with a skipped byte. Only accept a complete
%% hashset and validate it against the root in edl_ed2k_link:download/1.
parts(_,Inline,<<>>,_) -> Inline;
parts(16#e1,<<>>,<<_,Rest/binary>>,Size) ->
    N = 16*edl_ed2k_hash:hashset_count(Size),
    <<Hashes:N/binary,Trailing/binary>> = Rest,
    true = byte_size(Trailing)=<1,
    Hashes.

values(Id,Tags) -> [V || {<<I>>,V} <- Tags,Id=:=I].

integer({T,N}) when T=:=u8; T=:=u16; T=:=u32; T=:=u64 -> N.

gaps(Tags,Size) ->
    Pairs = [{{K,index(I)},integer(Value)} ||
                {<<K,I/binary>>,Value} <- Tags,K=:=9 orelse K=:=10],
    Index = maps:from_list(Pairs),
    true = length(Pairs)=:=map_size(Index),
    Ranges = lists:sort([{Start,maps:get({10,I},Index)} || {{9,I},Start} <- Pairs]),
    true = length(Ranges)*2=:=length(Pairs),
    check_ranges(Ranges,Size,0),
    Ranges.

index(B) when byte_size(B)>0,byte_size(B)=<10 ->
    true = lists:all(fun(C) -> C>=$0 andalso C=<$9 end,binary_to_list(B)),
    binary_to_integer(B).

check_ranges([],_,_) -> ok;
check_ranges([{Start,End}|Rest],Size,Prev) when is_integer(Start),is_integer(End),
    Start>=Prev,Start<End,End=<Size -> check_ranges(Rest,Size,End).

make_link(Name,Size,Hash,Hashes,Aich) ->
    nomatch = binary:match(Name,<<"|">>),
    Prefix = edl_ed2k_link:encode(#{type=>file,name=>Name,size=>Size,hash=>Hash}),
    Parts = case Hashes of
        [] -> [];
        _ -> [<<"p=">>,lists:join(<<":">>,[edl_hex:encode(H) || H <- Hashes]),<<"|">>]
    end,
    Tree = case Aich of
        undefined -> [];
        <<_:32/binary>> ->
            nomatch = binary:match(Aich,<<"|">>),
            [<<"h=">>,Aich,<<"|">>]
    end,
    iolist_to_binary([binary:part(Prefix,0,byte_size(Prefix)-1),Parts,Tree,<<"/">>]).

hashes(#{hashset := Tuple,size := Size}) when is_tuple(Tuple) ->
    edl_ed2k_hash:answer_hashset(Size,tuple_to_list(Tuple));
hashes(_) -> [].

aich(#{aich := <<_:160>> = Raw}) ->
    Alphabet = <<"ABCDEFGHIJKLMNOPQRSTUVWXYZ234567">>,
    << <<(binary:at(Alphabet,I))>> || <<I:5>> <= Raw >>;
aich(_) -> undefined.

file_link(#{name := Name,size := Size,hash := Hash} = F) ->
    make_link(Name,Size,Hash,hashes(F),aich(F)).

encode(#{name := Name,size := Size,hash := <<_:128>> = Hash,
         gaps := Gaps,mtime := Time} = F) ->
    try
        true = is_integer(Time) andalso Time>=0 andalso Time=<16#ffffffff,
        true = is_integer(Size) andalso Size>0 andalso Size=< ?MAX,
        true = is_list(Gaps) andalso length(Gaps)=<32765,
        check_ranges(Gaps,Size,0),
        {ok,_} = edl_ed2k_link:download(file_link(F)),
        {V,T} = case Size>?OLD_MAX of true -> {16#e2,u64}; false -> {16#e0,u32} end,
        Hashes = hashes(F),
        Missing = lists:sum([E-S || {S,E} <- Gaps]),
        Tree = case aich(F) of undefined -> []; A -> [{16#27,{str,A}}] end,
        GapTags = lists:append([[{<<9,I/binary>>,{T,S}},{<<10,I/binary>>,{T,E}}]
                        || {J,{S,E}} <- lists:enumerate(0,Gaps),I <- [integer_to_binary(J)]]),
        Text = case lists:all(fun(C) -> C<128 end,binary_to_list(Name)) of
            true -> Name;
            false -> <<16#ef,16#bb,16#bf,Name/binary>>
        end,
        Tags = [{1,{str,Text}},{2,{T,Size}},{8,{T,Size-Missing}}] ++ Tree ++ GapTags,
        {ok,<<V,Time:32/little,Hash/binary,(length(Hashes)):16/little,
              (iolist_to_binary(Hashes))/binary,(length(Tags)):32/little,
              (edl_ed2k_wire:encode_tags(Tags))/binary>>}
    catch _:_ -> {error,invalid_part_met} end;
encode(_) -> {error,invalid_part_met}.
