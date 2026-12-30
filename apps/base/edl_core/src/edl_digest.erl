%% Run only in a file worker. A single pass checks the caller's digest
%% and optionally produces the fleet manifest for the same bytes.
-module(edl_digest).
-export([sha256/2]).

sha256(Fd,Collect) -> digest(Fd,crypto:hash_init(sha256),Collect,[]).

digest(Fd,Context,Collect,Acc) ->
    case file:read(Fd,1048576) of
        {ok,Bytes} ->
            Next = case Collect of true -> [crypto:hash(sha256,Bytes)|Acc]; false -> Acc end,
            digest(Fd,crypto:hash_update(Context,Bytes),Collect,Next);
        {error,Reason} -> error({digest_read,Reason});
        eof -> {crypto:hash_final(Context),iolist_to_binary(lists:reverse(Acc))}
    end.
