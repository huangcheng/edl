%% docs/FLEET.md section 13.1. Reserved types remain errors until a
%% handler can enforce their payload contract. No atom creation from JSON.
-module(edl_fleet_wire).
-export([encode/2,encode/3,decode/1,decode/2,hello/1,labels/1,hex/2,artifact/1,select/3,task_id/1,summary/1,spec_digest/1,
         torrent_start/1,torrent_part/3,assemble/3]).

-define(MAX,65536).
-define(PART,60000).
-define(MAX_TORRENT,20000000).
-define(TYPES,[{hello,1},{admitted,2},{rejected,3},{ping,4},{pong,5},
               {task_start,6},{op,8},{op_reply,9},{snapshot,10},{event,11},
               {task_list,12},{drain,13},{undrain,14},{peers,15},{authorize,16},{error,17},{relay_open,24},{relay_ready,25},{torrent_part,28}]).

encode(Type,Payload) -> encode(Type,Payload,json).

encode(Type,Payload,Codec) ->
    case lists:keyfind(Type,1,?TYPES) of
        false -> {error,unknown_frame};
        {_,N} ->
            try
                {Flags,B} = body(Payload,Codec),
                case byte_size(B) =< ?MAX andalso valid(Type,Payload) of
                    true -> {ok,<<N:16,Flags:16,(byte_size(B)):32,B/binary>>};
                    false -> {error,invalid_payload}
                end
            catch error:_ -> {error,invalid_payload} end
    end.

body(empty,_) -> {0,<<>>};
body(Payload,etf) ->
    %% Inventory and paged responses are sized for JSON. A near-limit
    %% frame can still fit the established budget in the original format.
    case edl_fleet_etf:encode(Payload) of
        B when byte_size(B) =< ?MAX -> {1,B};
        _ -> body(Payload,json)
    end;
body(Payload,json) -> {0,iolist_to_binary(json:encode(Payload))}.

decode(B) -> decode(B,json).

decode(<<_:16,F:16,N:32,_/binary>>,Codec)
  when N > ?MAX; F > 1; F =:= 1, Codec =/= etf; F =:= 1, N =:= 0 -> {error,bad_header};
decode(<<N:16,Flags:16,Len:32,Data/binary>>,_) ->
    case lists:keyfind(N,2,?TYPES) of
        false -> {error,unknown_frame};
        _ when byte_size(Data) < Len -> more;
        {Type,_} ->
            <<Body:Len/binary,Rest/binary>> = Data,
            try
                P = case {Flags,Body} of
                    {0,<<>>} -> empty;
                    {0,_} -> json:decode(Body);
                    {1,_} -> edl_fleet_etf:decode(Body)
                end,
                case valid(Type,P) of
                    true -> {ok,Type,P,Rest};
                    false -> {error,invalid_payload}
                end
            catch error:_ -> {error,invalid_payload} end
    end;
decode(B,_) when is_binary(B) -> more;
decode(_,_) -> {error,invalid_frame}.

valid(T,empty) -> lists:member(T,[ping,pong,drain,undrain]);
valid(hello,P) -> is_map(P);
valid(admitted,#{<<"session_id">> := Id,<<"heartbeat_interval">> := I,<<"heartbeat_timeout">> := T}) ->
    text(Id,64) andalso is_integer(I) andalso I > 0 andalso is_integer(T) andalso T > I andalso T =< 300;
valid(rejected,#{<<"reason">> := Reason}) -> text(Reason,64);
valid(error,#{<<"code">> := Code,<<"message">> := Msg}) -> text(Code,64) andalso text(Msg,256);
valid(torrent_part,#{<<"ref">> := R,<<"offset">> := Offset,<<"size">> := Size,
                     <<"data">> := Data} = M) ->
    map_size(M) =:= 4 andalso hex(R,32) andalso is_integer(Size) andalso Size > 0
        andalso Size =< ?MAX_TORRENT andalso is_integer(Offset) andalso Offset >= 0
        andalso Offset < Size andalso Offset rem ?PART =:= 0 andalso is_binary(Data)
        andalso byte_size(Data) =:= min(?PART,Size-Offset)
        andalso re:run(Data,<<"^[a-zA-Z0-9+/=]+$">>,[dollar_endonly,{capture,none}]) =:= match;
valid(task_start,#{<<"ref">> := R, <<"args">> := M}) ->
    hex(R,32) andalso is_map(M);
valid(op,#{<<"ref">> := R,<<"action">> := <<"update">>,
           <<"args">> := #{<<"version">> := V,<<"sha256">> := H,<<"size">> := Size,
                           <<"offset">> := Offset,<<"data">> := Chunk} = Args} = M) ->
    map_size(M) =:= 3 andalso map_size(Args) =:= 5 andalso hex(R,32) andalso hex(H,64)
        andalso text(V,32) andalso is_integer(Size) andalso Size > 0 andalso Size =< 2097152
        andalso is_integer(Offset) andalso Offset >= 0 andalso Offset < Size
        andalso Offset rem 45000 =:= 0 andalso is_binary(Chunk)
        andalso byte_size(Chunk) =:= 4*((min(45000,Size-Offset)+2) div 3);
valid(op,#{<<"ref">> := R,<<"action">> := <<"add_sources">>,
           <<"args">> := #{<<"id">> := Id,<<"peers">> := Peers} = A} = M) ->
    map_size(M) =:= 3 andalso map_size(A) =:= 2 andalso hex(R,32) andalso hex(Id,32)
        andalso is_list(Peers) andalso Peers =/= [] andalso length(Peers) =< 256
        andalso lists:all(fun([H,P]) -> text(H,15) andalso is_integer(P) andalso P>0 andalso P=<65535;
                             (_) -> false end,Peers);
valid(op,#{<<"ref">> := R,<<"action">> := Action,<<"args">> := A} = M)
  when Action =:= <<"get_ed2k">>; Action =:= <<"set_ed2k">> ->
    map_size(M) =:= 3 andalso hex(R,32) andalso is_map(A) andalso
        case Action of
            <<"get_ed2k">> -> map_size(A) =:= 0;
            <<"set_ed2k">> -> map_size(A) =:= 3
        end;
valid(op,#{<<"ref">> := R,<<"action">> := <<"mkdir">>,
           <<"args">> := #{<<"path">> := P,<<"name">> := N} = A} = M) ->
    map_size(M) =:= 3 andalso map_size(A) =:= 2 andalso hex(R,32)
        andalso text(P,4096) andalso text(N,255);
valid(op,#{<<"ref">> := R,<<"action">> := <<"choose_folder">>,<<"args">> := A} = M) ->
    map_size(M) =:= 3 andalso is_map(A) andalso map_size(A) =:= 0 andalso hex(R,32);
valid(op,#{<<"ref">> := R,<<"action">> := Action,<<"args">> := #{<<"id">> := Id} = A} = M)
  when Action =:= <<"peer_network">>; Action =:= <<"peer_details">> ->
    map_size(M) =:= 3 andalso hex(R,32) andalso task_id(Id) andalso
        (map_size(A) =:= 1 orelse A =:= #{<<"id">> => Id, <<"discovery">> => true}
        orelse A =:= #{<<"id">> => Id, <<"discovery">> => true, <<"failure_counts">> => true}
        orelse A =:= #{<<"id">> => Id, <<"discovery">> => true, <<"failure_counts">> => true,
                       <<"ed2k_controls">> => true}
        orelse A =:= #{<<"id">> => Id, <<"discovery">> => true, <<"failure_counts">> => true,
                       <<"ed2k_controls">> => true, <<"discovery_health">> => true});
valid(op,#{<<"ref">> := R,<<"action">> := Action,
           <<"args">> := #{<<"id">> := Id,<<"dir">> := Dir,<<"name">> := Name,
                           <<"size">> := Size} = A} = M)
  when Action =:= <<"check_history">>; Action =:= <<"remove_history">>; Action =:= <<"delete_history">> ->
    map_size(M) =:= 3 andalso hex(R,32) andalso hex(Id,40) andalso text(Dir,4096)
        andalso text(Name,255) andalso bytes(Size) andalso Size > 0 andalso
        case Action of
            <<"check_history">> -> map_size(A) =:= 4;
            <<"delete_history">> -> map_size(A) =:= 4;
            <<"remove_history">> -> map_size(A) =:= 5 andalso hex(maps:get(<<"proof">>,A,null),64)
        end;
valid(op,#{<<"ref">> := R,<<"action">> := <<"remove_files">>,<<"args">> := #{<<"id">> := Id} = A}) ->
    map_size(A) =:= 1 andalso hex(R,32) andalso task_id(Id);
valid(op,#{<<"ref">> := R, <<"action">> := Action, <<"args">> := M}) ->
    hex(R,32) andalso is_map(M) andalso
    lists:member(Action,[<<"fs_list">>,<<"pause">>,<<"resume">>,<<"remove">>,
                         <<"files">>,<<"set_files">>,<<"limits">>,<<"keep_both">>,<<"overwrite">>]);
valid(op_reply,#{<<"ref">> := R, <<"error">> := E} = M) ->
    map_size(M) =:= 2 andalso hex(R,32) andalso text(E,64);
valid(op_reply,#{<<"ref">> := R, <<"result">> := Result} = M) ->
    map_size(M) =:= 2 andalso hex(R,32) andalso is_map(Result);
valid(relay_open,#{<<"ref">> := R,<<"node">> := I,<<"peer">> := P,<<"key">> := K} = M) ->
    map_size(M) =:= 4 andalso hex(R,32) andalso hex(I,32) andalso hex(P,32)
    andalso I =/= P andalso artifact(K);
valid(relay_ready,#{<<"ref">> := R,<<"node">> := I} = M) ->
    map_size(M) =:= 2 andalso hex(R,32) andalso hex(I,32);
valid(relay_ready,#{<<"ref">> := R,<<"peer">> := P,<<"pin">> := H} = M) ->
    map_size(M) =:= 3 andalso hex(R,32) andalso hex(P,32) andalso hex(H,64);
valid(snapshot,#{<<"shared">> := Rows,<<"data_port">> := Port} = M) ->
    map_size(M) =:= 2 andalso port(Port) andalso is_list(Rows) andalso length(Rows) =< 256 andalso
    lists:all(fun(#{<<"alias">> := A,<<"key">> := K,<<"complete">> := C} = Row) ->
                      map_size(Row) =:= 3 andalso not is_tunnel(A) andalso pair(A,K) andalso is_boolean(C);
                 (_) -> false end,Rows) andalso
    length(Rows) =:= length(lists:usort([maps:get(<<"alias">>,R) || R <- Rows]));
valid(peers,#{<<"ref">> := R,<<"alias">> := A} = M) ->
    map_size(M) =:= 2 andalso hex(R,32) andalso artifact(A);
valid(peers,#{<<"ref">> := R,<<"key">> := Key,<<"nodes">> := Nodes} = M) ->
    map_size(M) =:= 3 andalso hex(R,32) andalso is_list(Nodes) andalso length(Nodes) =< 64 andalso
    ((Key =:= null andalso Nodes =:= []) orelse artifact(Key)) andalso
    lists:all(fun(#{<<"node_id">> := I,<<"address">> := A,<<"port">> := P,<<"pin">> := H} = N) ->
                      map_size(N) =:= 4 andalso hex(I,32) andalso hex(H,64) andalso port(P)
                      andalso is_binary(A) andalso byte_size(A) =< 45 andalso
                      element(1,inet:parse_strict_address(binary_to_list(A))) =:= ok;
                 (_) -> false end,Nodes);
valid(authorize,#{<<"ref">> := R,<<"peer">> := I,<<"pin">> := H,
                  <<"alias">> := A,<<"key">> := K,<<"purpose">> := Purpose} = M) ->
    map_size(M) =:= 6 andalso hex(R,32) andalso hex(I,32) andalso hex(H,64)
    andalso pair(A,K)
    andalso lists:member(Purpose,[<<"share">>,<<"fetch_back">>,<<"tunnel">>]);
valid(authorize,#{<<"ref">> := R,<<"result">> := Result} = M) ->
    map_size(M) =:= 2 andalso hex(R,32) andalso
    lists:member(Result,[<<"member">>,<<"owner">>,<<"denied">>]);
valid(event,#{<<"type">> := <<"delegate_lost">>,<<"node">> := N,<<"id">> := Id} = M) ->
    map_size(M) =:= 3 andalso hex(N,32) andalso task_id(Id);
valid(event,#{<<"type">> := <<"node_revoked">>,<<"node">> := Id} = M) ->
    map_size(M) =:= 2 andalso hex(Id,32);
valid(snapshot,Data) -> summary(Data);
valid(event,#{<<"type">> := Type, <<"id">> := Id}) ->
    task_id(Id) andalso lists:member(Type,[<<"download_added">>,<<"download_removed">>,
        <<"download_completed">>,<<"state_changed">>,<<"download_failed">>,<<"piece_verified">>]);
valid(task_list,#{<<"tasks">> := Rows,<<"removed">> := Removed} = Inventory) ->
    map_size(Inventory) =:= 2 andalso is_list(Rows) andalso valid(task_list,Rows) andalso
        is_list(Removed) andalso length(Removed) =< 256 andalso lists:all(fun task_id/1,Removed);
valid(task_list,Rows) when is_list(Rows),length(Rows) =< 256 ->
    lists:all(fun(#{<<"id">> := Id, <<"state">> := State, <<"bytes">> := B,
                    <<"spec_digest">> := Digest} = M) ->
                      map_size(M) =:= 4 andalso task_id(Id) andalso state(State)
                      andalso bytes(B) andalso hex(Digest,64);
                 (_) -> false end,Rows) andalso
    length(Rows) =:= length(lists:usort([maps:get(<<"id">>,M) || M <- Rows]));
valid(_,_) -> false.

artifact(<<"tunnel:",Key/binary>>) -> hex(Key,64);
artifact(<<"fetch:",Id/binary>>) -> hex(Id,40) orelse hex(Id,32);
artifact(<<"ed2k:",Hash/binary>>) -> hex(Hash,32);
artifact(<<"bt:",Hash/binary>>) -> hex(Hash,40);
artifact(Key) -> edl_fleet_manifest:valid_key(Key).

pair(<<"tunnel:",_/binary>> = A,A) -> artifact(A);
pair(<<"fetch:",_/binary>> = A,K) -> artifact(A) andalso edl_fleet_manifest:valid_key(K);
pair(<<"ed2k:",_/binary>> = A,A) -> artifact(A);
pair(<<"bt:",_/binary>> = A,A) -> artifact(A);
pair(A,K) -> edl_fleet_manifest:valid_key(A) andalso edl_fleet_manifest:valid_key(K).

is_tunnel(<<"tunnel:",_/binary>>) -> true;
is_tunnel(_) -> false.

port(N) -> is_integer(N) andalso N >= 1 andalso N =< 65535.

task_id(Id) -> hex(Id,32) orelse hex(Id,40) orelse hex(Id,64).

%% Task IDs already bind the canonical URL or content hash. Include
%% the destination in the identity, excluding mutable progress and limits.
spec_digest(#{<<"id">> := Id, <<"protocol">> := Protocol} = M) ->
    Bytes = json:encode([Protocol,Id,maps:get(<<"dir">>,M,null)]),
    binary:encode_hex(crypto:hash(sha256,Bytes),lowercase).

state(S) ->
    lists:member(S,[<<"connecting">>,<<"metadata">>,<<"checking">>,<<"downloading">>,<<"seeding">>,
                    <<"completed">>,<<"paused">>,<<"error">>]).

bytes(N) -> is_integer(N) andalso N >= 0 andalso N < (1 bsl 64).

summary(#{<<"id">> := Id, <<"protocol">> := P, <<"state">> := State} = M) ->
    task_id(Id) andalso state(State) andalso
    lists:member(P,[<<"http">>,<<"ftp">>,<<"ed2k">>,<<"bittorrent">>]) andalso
    maps:fold(fun(K,V,Acc) -> Acc andalso field(K,V) end,true,M);
summary(_) -> false.

field(K,_) when K =:= <<"id">>; K =:= <<"protocol">>; K =:= <<"state">> -> true;
field(<<"web_seed_count">>,N) -> is_integer(N) andalso N >= 0 andalso N =< 64;
field(<<"review_files">>,B) -> is_boolean(B);
field(<<"restartable">>,B) -> is_boolean(B);
field(<<"collision">>,B) -> B =:= <<"ask">> orelse B =:= <<"skip">>;
field(<<"dir">>,B) -> is_binary(B) andalso byte_size(B) =< 8192;
field(<<"name">>,B) -> is_binary(B) andalso byte_size(B) =< 8192;
field(<<"info_hash">>,B) -> hex(B,40) orelse hex(B,64);
field(<<"info_hash_v2">>,B) -> hex(B,64);
field(<<"progress">>,N) -> is_number(N) andalso N >= 0 andalso N =< 1;
field(<<"connection_limit">>,N) -> is_integer(N) andalso N >= 1 andalso N =< 16;
field(<<"active_requests">>,N) -> bytes(N) andalso N =< 16;
field(<<"retry_attempt">>,N) -> is_integer(N) andalso N >= 1 andalso N =< 10;
field(<<"retry_delay">>,N) -> is_integer(N) andalso N >= 1 andalso N =< 86400;
field(<<"http_issue">>,<<A,B,C>>) when A >= $1, A =< $5,B >= $0,B =< $9,C >= $0,C =< $9 -> true;
field(<<"http_issue">>,B) ->
    lists:member(B,[<<"timeout">>,<<"network">>,<<"storage">>,<<"checksum">>,
                    <<"range">>,<<"worker">>,<<"failed">>]);
field(<<"sources">>,M) when is_map(M) ->
    maps:without([<<"total">>,<<"connected">>,<<"dropped">>],M) =:= #{} andalso
    lists:all(fun bytes/1,maps:values(M));
field(K,N) ->
    lists:member(K,[<<"pieces">>,<<"have">>,<<"downloaded">>,<<"uploaded">>,<<"left">>,
                    <<"total_size">>,<<"peers">>,<<"fleet_peers">>,<<"download_limit">>,<<"upload_limit">>,
                    <<"announce_interval">>,<<"metadata_size">>,<<"metadata_pieces">>,
                    <<"metadata_have">>,<<"parts">>,<<"parts_have">>,<<"upload_rate">>,
                    <<"download_rate">>,<<"chunks">>,<<"mirrors">>,<<"done">>,<<"meta_version">>])
    andalso bytes(N).

hello(#{<<"proto">> := 1,<<"token">> := Token,<<"node_id">> := Id,<<"name">> := Name,
        <<"labels">> := Labels,<<"protocols">> := Protocols,<<"capacity">> := Capacity,
        <<"version">> := V} = Hello) ->
    Known = [<<"bittorrent">>,<<"ed2k">>,<<"http">>,<<"https">>,<<"ftp">>],
    case hex(Id,32) andalso hex(Token,64) andalso text(Name,64) andalso labels(Labels)
        andalso is_integer(Capacity) andalso Capacity >= 1 andalso Capacity =< 64
        andalso text(V,32) andalso is_list(Protocols) andalso Protocols =/= []
        andalso length(Protocols) =< length(Known) andalso Protocols -- Known =:= [] of
        true -> {ok,#{id => Id,name => Name,labels => Labels,capacity => Capacity,
                      version => V,protocols => Protocols,
                      install_method => reported(Hello,<<"install_method">>,[<<"native">>,<<"docker">>]),
                      platform => reported(Hello,<<"platform">>,[<<"windows">>,<<"macos">>,<<"linux">>]),
                      review_files => maps:get(<<"review_files">>,Hello,false) =:= true,
                      collision => maps:get(<<"collision">>,Hello,false) =:= true,
                      local_queue => maps:get(<<"local_queue">>,Hello,false) =:= true,
                      update_handoff => maps:get(<<"update_handoff">>,Hello,false) =:= true,
                      paused_torrents => maps:get(<<"paused_torrents">>,Hello,false) =:= true,
                      auto_update => maps:get(<<"auto_update">>,Hello,false) =:= true,
                      host_filesystem => maps:get(<<"host_filesystem">>,Hello,false) =:= true,
                      choose_folder => maps:get(<<"choose_folder">>,Hello,false) =:= true,
                      ed2k_controls => maps:get(<<"ed2k_controls">>,Hello,false) =:= true,
                      peer_details => maps:get(<<"peer_details">>,Hello,false) =:= true,
                      discovery_health => maps:get(<<"discovery_health">>,Hello,false) =:= true,
                      failure_counts => maps:get(<<"failure_counts">>,Hello,false) =:= true,
                      peer_discovery => maps:get(<<"peer_discovery">>,Hello,false) =:= true,
                      peer_network => maps:get(<<"peer_network">>,Hello,false) =:= true,
                      torrent_parts => maps:get(<<"torrent_parts">>,Hello,false) =:= true,
                      http_headers => maps:get(<<"http_headers">>,Hello,false) =:= true,
                      delete_history => maps:get(<<"delete_history">>,Hello,false) =:= true,
                      history_files => maps:get(<<"history_files">>,Hello,false) =:= true,
                      remove_files => maps:get(<<"remove_files">>,Hello,false) =:= true}};
        false -> {error,invalid_hello}
    end;
hello(_) -> {error,invalid_hello}.

%% Treat absent or unfamiliar hints as unknown, including older snapshots.
reported(Hello,Key,Allowed) ->
    Value = maps:get(Key,Hello,null),
    case lists:member(Value,Allowed) of true -> Value; false -> null end.

hex(B,N) when byte_size(B) =:= N ->
    lists:all(fun(C) -> (C >= $0 andalso C =< $9) orelse (C >= $a andalso C =< $f) end,binary_to_list(B));
hex(_,_) -> false.

text(B,Max) when is_binary(B), byte_size(B) > 0, byte_size(B) =< Max ->
    case unicode:characters_to_list(B) of
        L when is_list(L) -> lists:all(fun(C) -> C >= 32 andalso (C < 127 orelse C > 159) end,L);
        _ -> false
    end;
text(_,_) -> false.

labels(M) when is_map(M),map_size(M) =< 32 ->
    lists:all(fun({K,V}) -> text(K,64) andalso text(V,64) end,maps:to_list(M));
labels(_) -> false.

%% Always resolve an exact ID before a display name. Duplicate names are
%% ambiguous. Compare utilization with cross-products for stable ties.
select(Key,Protocol,Nodes) when is_binary(Key) ->
    Matches = case [N || #{id := I} = N <- Nodes,I =:= Key] of
        [] -> [N || #{name := Name} = N <- Nodes,Name =:= Key];
        Exact -> Exact
    end,
    case Matches of
        [] -> {error,node_not_found};
        [N] -> eligible(N,Protocol);
        _ -> {error,ambiguous_id}
    end;
select(Labels,Protocol,Nodes) when is_map(Labels) ->
    Candidates = [N || #{labels := L} = N <- Nodes,maps:with(maps:keys(Labels),L) =:= Labels,
                       eligible(N,Protocol) =:= {ok,N}],
    case lists:sort(fun less/2,Candidates) of
        [] -> {error,no_node_match};
        [Best|_] -> {ok,Best}
    end;
select(_,_,_) -> {error,invalid_selector}.

eligible(#{connected := false},_) -> {error,node_offline};
eligible(#{drained := true},_) -> {error,node_drained};
eligible(#{tasks := N,capacity := C},_) when N >= C -> {error,no_node_match};
eligible(#{protocols := Ps} = N,P) ->
    case lists:member(P,Ps) of true -> {ok,N}; false -> {error,protocol_unsupported} end.

less(#{tasks := A,capacity := C,id := I},#{tasks := B,capacity := D,id := J}) ->
    {A*D,I} =< {B*C,J}.

%% A large torrent is sent as contiguous parts followed by one small
%% task_start. Only the final frame can dispatch work. The parts belong
%% exclusively to this session and are never persisted for replay.
torrent_start(#{<<"args">> := #{<<"type">> := <<"torrent">>,<<"data">> := Data} = Args} = M)
  when is_binary(Data), byte_size(Data) > 0, byte_size(Data) =< ?MAX_TORRENT ->
    Start = M#{<<"args">> := Args#{<<"data">> := <<>>,<<"torrent_size">> => byte_size(Data)}},
    case encode(task_start,maps:remove(delegated,Start)) of
        {ok,_} -> {ok,Start,Data};
        _ -> error
    end;
torrent_start(_) -> error.

torrent_part(R,Data,Offset) ->
    N = min(?PART,byte_size(Data)-Offset),
    {Offset+N,#{<<"ref">> => R,<<"size">> => byte_size(Data),<<"offset">> => Offset,
                <<"data">> => binary:part(Data,Offset,N)}}.

assemble(torrent_part,#{<<"ref">> := R,<<"size">> := Size,<<"offset">> := 0} = M,undefined) ->
    assemble(torrent_part,M,{R,Size,0,[]});
assemble(torrent_part,#{<<"ref">> := R,<<"size">> := Size,<<"offset">> := Offset,<<"data">> := D},
         {R,Size,Offset,Parts}) ->
    {more,{R,Size,Offset+byte_size(D),[D|Parts]}};
assemble(task_start,#{<<"ref">> := R,<<"args">> := #{<<"type">> := <<"torrent">>,
         <<"data">> := <<>>,<<"torrent_size">> := Size} = Args} = M,{R,Size,Size,Parts}) ->
    Data = iolist_to_binary(lists:reverse(Parts)),
    {ok,M#{<<"args">> := maps:remove(<<"torrent_size">>,Args#{<<"data">> := Data})}};
assemble(_,_,_) -> error.
