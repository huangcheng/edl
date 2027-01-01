%% Optional control-side restart material. The member ledger always stays
%% free of source data. Bind the ciphertext to this controller, assignment,
%% destination and egress policy so it cannot be moved between records.
-module(edl_fleet_replay).
-export([key/0, seal/4, open/4, active/1]).

key() ->
    case application:get_env(edl_fleet,replay_key_file,undefined) of
        undefined -> disabled;
        Path ->
            try
                {ok,F} = file:open(Path,[read,raw,binary]),
                {ok,<<K:32/binary>>} = try file:read(F,33) after file:close(F) end,
                K
            catch _:_ -> error(invalid_replay_key) end
    end.

active(#{<<"state">> := State} = D) ->
    not maps:is_key(placement,D) andalso
        lists:member(State,[<<"connecting">>,<<"metadata">>,<<"checking">>,<<"downloading">>]).

aad({Node,Task},Digest) ->
    Policy = term_to_binary(edl_fleet_registry:rules(),[deterministic]),
    json:encode([<<"fleet-start-v1">>,edl_fleet_registry:local_id(),Node,Task,Digest,
                 binary:encode_hex(crypto:hash(sha256,Policy))]).

seal(Key,Assignment,#{digest := Digest,<<"dir">> := Dir} = D,Args)
  when is_binary(Key),not is_map_key(<<"fleet_role">>,Args),not is_map_key(<<"http_headers">>,Args),
       not is_map_key(<<"torrent_size">>,Args) ->
    %% Pin the original resolved destination even when the member's
    %% default directory has changed since the initial assignment.
    Start = Args#{<<"dir">> => Dir},
    case active(D) andalso fits(Start) of
        true ->
            IV = crypto:strong_rand_bytes(12),
            {Cipher,Tag} = crypto:crypto_one_time_aead(aes_256_gcm,Key,IV,json:encode(Start),
                                                       aad(Assignment,Digest),16,true),
            D#{replay => base64:encode(<<IV/binary,Tag/binary,Cipher/binary>>)};
        false -> D
    end;
seal(_,_,D,_) -> D.

open(Key,Assignment,Digest,Encoded) when is_binary(Key) ->
    try
        <<IV:12/binary,Tag:16/binary,Cipher/binary>> = base64:decode(Encoded),
        Plain = crypto:crypto_one_time_aead(aes_256_gcm,Key,IV,Cipher,
                                             aad(Assignment,Digest),Tag,false),
        Args = json:decode(Plain),
        true = fits(Args) andalso not maps:is_key(<<"fleet_role">>,Args)
            andalso not maps:is_key(<<"http_headers">>,Args) andalso not maps:is_key(<<"torrent_size">>,Args),
        {ok,Args}
    catch _:_ -> error end;
open(_,_,_,_) -> error.

fits(#{<<"remember_credentials">> := _}) -> false;
fits(#{<<"type">> := <<"url">>,<<"data">> := Url} = Args) ->
    case uri_string:parse(Url) of
        #{userinfo := _} -> false;
        _ -> fits_frame(Args)
    end;
fits(Args) -> fits_frame(Args).

fits_frame(Args) ->
    Frame = #{<<"ref">> => binary:copy(<<"0">>,32),<<"args">> => Args},
    case edl_fleet_wire:encode(task_start,Frame) of
        {ok,_} -> true;
        _ -> false
    end.
