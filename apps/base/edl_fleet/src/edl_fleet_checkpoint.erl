%% Local authenticated files. Keep source data out of task ledgers and
%% bind each purpose to a separate key and associated data.
-module(edl_fleet_checkpoint).
-include_lib("kernel/include/file.hrl").
-export([save/5,load/4,remove/2]).

remove(Dir,Name) ->
    case file:delete(filename:join(Dir,<<Name/binary,".bin">>)) of
        {error,enoent} -> ok;
        Other -> Other
    end.

save(Dir,Name,AAD,Limit,Rows) ->
    Key = key(Dir,Name,true),
    IV = crypto:strong_rand_bytes(12),
    Plain = json:encode(Rows),
    true = iolist_size(Plain)+28 =< Limit,
    {Data,Tag} = crypto:crypto_one_time_aead(aes_256_gcm,Key,IV,Plain,AAD,16,true),
    File = filename:join(Dir,<<Name/binary,".bin">>),
    Tmp = <<File/binary,".",(edl_hex:encode(crypto:strong_rand_bytes(8)))/binary>>,
    try
        ok = write_private(Tmp,<<IV/binary,Tag/binary,Data/binary>>),
        file:rename(Tmp,File)
    after file:delete(Tmp) end.

write_private(Path,Data) ->
    {ok,F} = file:open(Path,[write,exclusive,raw,binary]),
    try
        ok = file:change_mode(Path,8#600),
        ok = file:write(F,Data),
        file:sync(F)
    after file:close(F) end.

key(Dir,Name,Create) ->
    Path = filename:join(Dir,<<Name/binary,".key">>),
    case file:read_link_info(Path,[raw]) of
        {error,enoent} when Create ->
            K = crypto:strong_rand_bytes(32),
            ok = write_private(Path,K),
            K;
        {ok,#file_info{type=regular,links=1,size=32}} ->
            {ok,<<K:32/binary>>} = file:read_file(Path),
            K
    end.

load(Dir,Name,AAD,Limit) ->
    Path = filename:join(Dir,<<Name/binary,".bin">>),
    {ok,#file_info{type=regular,links=1,size=Size}} = file:read_link_info(Path,[raw]),
    true = Size =< Limit,
    {ok,F} = file:open(Path,[read,raw,binary]),
    {ok,<<IV:12/binary,Tag:16/binary,Data/binary>>} =
        try file:read(F,Size) after file:close(F) end,
    Plain = crypto:crypto_one_time_aead(aes_256_gcm,key(Dir,Name,false),IV,Data,AAD,Tag,false),
    json:decode(Plain).
