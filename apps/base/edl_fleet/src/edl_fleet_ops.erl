%% Node-side execution. Only an authenticated control session can call
%% these operations. Never accept arbitrary terms, module names or atoms.
-module(edl_fleet_ops).
-export([execute/2, snapshots/0, unpack/2, start_args/3, protocol/2, errors/0, file_request/1]).

protocol(<<"torrent">>,_) -> <<"bittorrent">>;
protocol(<<"magnet">>,_) -> <<"bittorrent">>;
protocol(<<"url">>,<<"ed2k:",_/binary>>) -> <<"ed2k">>;
protocol(<<"url">>,URL) ->
    case edl_url:scheme(URL) of
        {ok,<<"ftps">>} -> <<"ftp">>;
        {ok,P} -> P;
        _ -> invalid
    end;
protocol(_,_) -> invalid.

start_args(Type,Value,Opts) ->
    Peers = [[list_to_binary(inet:ntoa(IP)),Port] || {IP,Port} <- maps:get(seed_peers,Opts,[])],
    Data = case Type of <<"torrent">> -> base64:encode(Value); _ -> Value end,
    Extra = case maps:find(checksum,Opts) of
        {ok,Digest} -> #{<<"checksum">> => <<"sha256:",(binary:encode_hex(Digest,lowercase))/binary>>};
        error -> #{}
    end,
    HTTP = case maps:find(mirrors,Opts) of
        {ok,URLs} -> Extra#{<<"mirrors">> => URLs};
        error -> Extra
    end,
    Options = case maps:find(seed_to_fleet,Opts) of
        {ok,Seed} -> HTTP#{<<"seed_to_fleet">> => Seed};
        error -> HTTP
    end,
    Tuned = maps:fold(fun(Key,N,Acc) -> Acc#{atom_to_binary(Key) => N} end,
                      Options,maps:with([connections,max_retries,http_headers,remember_credentials,collision,review_files],Opts)),
    WithRole = case maps:get(fleet_role,Opts,undefined) of
        undefined -> Tuned;
        {Role,Id} -> Tuned#{<<"fleet_role">> => [atom_to_binary(Role),Id]}
    end,
    WithRole#{<<"type">> => Type, <<"data">> => Data, <<"peers">> => Peers,
      <<"dir">> => maps:get(dir,Opts,null)}.

execute(#{<<"ref">> := Ref, <<"args">> := Args} = Request,Capacity) ->
    Action = maps:get(<<"action">>,Request,<<"start">>),
    Result = try run(Action,Args,Capacity)
             catch _:_ -> {error,invalid_request} end,
    Response = case Result of
        {ok,Map} -> #{<<"ref">> => Ref, <<"result">> => Map};
        {error,{engine_unavailable,_}} -> fail(Ref,node_unavailable);
        {error,Reason} ->
            case lists:member(Reason,errors()) of
                true -> fail(Ref,Reason);
                false -> fail(Ref,invalid_request)
            end
    end,
    case edl_fleet_wire:encode(op_reply,Response) of
        {ok,_} -> Response;
        _ -> fail(Ref,too_large)
    end.

errors() -> [selection_busy,selection_required,review_unavailable,invalid_sources,source_limit,ed2k_unavailable,discovery_failed,task_changed,collision_unavailable,update_unavailable,delete_failed,invalid_request,invalid_path,outside_roots,not_found,rate_limited,too_large,
             delete_busy,delete_unowned,delete_shared,delete_changed,delete_denied,
             already_exists,unsupported,invalid_limits,invalid_url,node_drained,
             node_unavailable,no_node_match,invalid_torrent,invalid_magnet].

fail(Ref,E) -> #{<<"ref">> => Ref, <<"error">> => atom_to_binary(E)}.

run(<<"get_ed2k">>,_,_) -> edl_ed2k_discovery:settings();
run(<<"set_ed2k">>,Args,_) -> edl_ed2k_discovery:configure(Args);
run(<<"update">>,Args,_) -> edl_fleet_pause:part(Args);
run(<<"mkdir">>,#{<<"path">> := Path,<<"name">> := Name},_) ->
    edl_fleet_fs:create(Path,Name);
run(<<"choose_folder">>,M,_) when map_size(M) =:= 0 -> edl_fleet_picker:choose();
run(<<"fs_list">>,M,_) ->
    case edl_fleet_fs:browse(maps:get(<<"path">>,M,undefined),maps:get(<<"host">>,M,false)) of
        {ok,#{entries := Rows} = Result} ->
            %% Leave room for the envelope. A long directory may hit the
            %% frame limit before the configured entry cap.
            Entries = fit(Rows, 64000 - iolist_size(json:encode(Result#{entries := []})), []),
            {ok,Result#{entries := Entries,truncated := maps:get(truncated,Result) orelse Entries =/= Rows}};
        Other -> Other
    end;
run(<<"start">>,#{<<"type">> := Type, <<"data">> := Data, <<"peers">> := Peers,
                  <<"dir">> := Dir} = Request,Capacity) when is_binary(Data),is_list(Peers),length(Peers) =< 256 ->
    {ok,Tasks} = edl_engine:list(),
    Active = [T || #{state := State} = T <- Tasks,not lists:member(State,[paused,error,completed,seeding])],
    case length(Active) < Capacity andalso length(Tasks) < 256 of
        false -> {error,no_node_match};
        true ->
            {ok,HTTP} = edl_http_chunks:options(Request#{<<"url">> => Data}),
            true = not maps:is_key(http_headers,HTTP) orelse Type =:= <<"url">>,
            true = map_size(HTTP) =:= 0 orelse lists:member(protocol(Type,Data),[<<"http">>,<<"https">>])
                orelse (protocol(Type,Data)=:= <<"ftp">> andalso map_size(maps:with([mirrors,connections,max_retries],HTTP)) =:= 0),
            Policy = maps:get(<<"collision">>,Request,undefined),
            true = Policy =:= undefined orelse edl_destination:valid(Policy),
            Review = maps:get(<<"review_files">>,Request,false),
            true = Review =:= false orelse (Review =:= true andalso protocol(Type,Data) =:= <<"bittorrent">>),
            Base0 = HTTP#{seed_peers => lists:map(fun peer/1,Peers),collision => Policy,review_files => Review},
            Base = case maps:find(<<"fleet_role">>,Request) of
                {ok,[<<"proxy">>,Exec]} when Type =:= <<"url">> ->
                    true = edl_fleet_wire:hex(Exec,32),
                    {ok,_} = edl_fleet_egress:target(Data),
                    #{managed := true} = edl_fleet_share:config(),
                    Base0#{tunnel => {edl_fleet_tunnel,Exec}};
                error -> Base0;
                {ok,[Role,Remote]} when Type =:= <<"url">> ->
                    true = edl_fleet_wire:hex(Remote,32),
                    #{managed := true} = edl_fleet_share:config(),
                    Proto = case protocol(Type,Data) of
                        <<"ftp">> -> ftp;
                        <<"ed2k">> -> ed2k;
                        P when P =:= <<"http">>; P =:= <<"https">> -> http
                    end,
                    case Role of
                        <<"executor">> -> Base0#{offer => {edl_fleet_data,Remote},seed_to_fleet => false};
                        <<"owner">> -> Base0#{fetch_from => {edl_fleet_data,Remote},
                                              protocol => Proto,seed_to_fleet => false}
                    end;
                {ok,[Role,Remote]} when Type =:= <<"torrent">> ->
                    true = edl_fleet_wire:hex(Remote,32),
                    #{managed := true} = edl_fleet_share:config(),
                    [R] = [K || K <- [owner,executor],atom_to_binary(K) =:= Role],
                    Base0#{fleet_role => {R,Remote}}
            end,
            Opts = case Dir of
                null -> Base;
                B when is_binary(B),byte_size(B)>0,byte_size(B)=<4096 -> Base#{dir => B}
            end,
            case start(Type,Data,Opts) of
                {ok,Id} -> status(Id);
                Error -> Error
            end
    end;
run(Action,#{<<"id">> := Id,<<"dir">> := Dir,<<"name">> := Name,<<"size">> := Size} = M,_)
  when Action =:= <<"check_history">>; Action =:= <<"remove_history">>; Action =:= <<"delete_history">> ->
    Proof = case Action of
        <<"check_history">> when map_size(M) =:= 4 -> inspect;
        <<"delete_history">> when map_size(M) =:= 4 -> delete;
        <<"remove_history">> when map_size(M) =:= 5 -> maps:get(<<"proof">>,M)
    end,
    case edl_fleet_fs:history_dir(Dir) of
        false -> {error,delete_failed};
        true ->
            case edl_engine:history_file(Id,Dir,Name,Size,Proof) of
                {ok,Tag} -> {ok,#{<<"proof">> => Tag}};
                ok -> {ok,#{<<"history_removed">> => Id}};
                _ -> {error,delete_failed}
            end
    end;
run(Action,#{<<"id">> := Id} = M,_) ->
    true = edl_fleet_wire:task_id(Id),
    case Action of
        Choice when Choice =:= <<"keep_both">>; Choice =:= <<"overwrite">> ->
            changed(edl_destination:resolve(Id,Choice),Id);
        <<"pause">> -> changed(edl_engine:pause(Id),Id);
        <<"resume">> -> changed(edl_engine:resume(Id),Id);
        <<"remove_files">> when map_size(M) =:= 1 ->
            case edl_engine:remove_files(Id) of
                ok -> {ok,#{<<"files_removed">> => Id}};
                Error -> Error
            end;
        <<"remove">> ->
            case edl_engine:remove(Id) of
                ok -> {ok,#{<<"removed">> => Id}};
                Error -> Error
            end;
        <<"add_sources">> ->
            edl_engine:add_sources(Id,lists:map(fun peer/1,maps:get(<<"peers">>,M)));
        <<"peer_network">> -> network_reply(M,edl_engine:peer_network(Id));
        <<"peer_details">> -> network_reply(M,edl_engine:peer_details(Id));
        <<"files">> -> files(edl_engine:get_files(Id),M);
        <<"set_files">> ->
            0 = maps:get(<<"offset">>,M,0),
            Changes = file_changes(M),
            files(edl_engine:set_files(Id,Changes),M);
        <<"limits">> ->
            L = maps:from_list([{K,maps:get(atom_to_binary(K),M)} || K <- [up,down],
                                maps:is_key(atom_to_binary(K),M)]),
            true = lists:all(fun(V) -> is_integer(V) andalso V >= 0 end,maps:values(L)),
            changed(edl_engine:set_limits(Id,L),Id)
    end.

fit([],_,Acc) -> lists:reverse(Acc);
fit([Row|Rest],Budget,Acc) ->
    case Budget-iolist_size(json:encode(Row))-1 of
        N when N >= 0 -> fit(Rest,N,[Row|Acc]);
        _ -> lists:reverse(Acc)
    end.

peer([Host,Port]) when is_binary(Host),is_integer(Port),Port>0,Port=<65535 ->
    {ok,IP} = inet:parse_address(binary_to_list(Host)),
    {IP,Port}.

start(<<"url">>,Data,Opts) -> edl_engine:add_url(Data,Opts);
start(<<"magnet">>,Data,Opts) -> edl_engine:add_magnet(Data,Opts);
start(<<"torrent">>,Data,Opts) -> edl_engine:add(base64:decode(Data),Opts).

%% Older controllers require an exact set of response keys.
network_reply(#{<<"discovery_health">> := true},Result) -> Result;
network_reply(Args,{ok,#{protocol := bittorrent,discovery := #{health := _} = D} = View}) ->
    network_reply(Args,{ok,View#{discovery := maps:remove(health,D)}});
network_reply(#{<<"ed2k_controls">> := true},Result) -> Result;
network_reply(_,{ok,#{protocol := ed2k} = View}) -> {ok,maps:remove(discovery,View)};
network_reply(#{<<"failure_counts">> := true},Result) -> Result;
network_reply(#{<<"discovery">> := true},{ok,#{discovery := D} = View}) ->
    {ok,View#{discovery := maps:without([failures,rotations],D)}};
network_reply(#{<<"discovery">> := true},Result) -> Result;
network_reply(_,{ok,View}) -> {ok,maps:remove(discovery,View)};
network_reply(_,Error) -> Error.

changed(ok,Id) -> status(Id);
changed(Error,_) -> Error.

status(Id) ->
    case edl_engine:status(Id) of
        #{} = D -> {ok,summary(D)};
        Error -> Error
    end.

%% Keep a selection atomic even when a large list needs multiple replies.
%% Each priority uses one byte and the original index uses three bytes.
file_request(#{<<"changes">> := Changes}) when length(Changes) > 10000 ->
    {error,too_large};
file_request(#{<<"changes">> := Changes} = Args) when length(Changes) > 3000 ->
    try
        Packed = lists:map(fun([I,P]) when is_integer(I),I >= 0,I < (1 bsl 24) ->
            <<I:24,(priority_code(P))>>
        end,Changes),
        {ok,(maps:remove(<<"changes">>,Args))#{<<"packed">> => base64:encode(iolist_to_binary(Packed))}}
    catch error:_ -> {error,invalid_request} end;
file_request(Args) -> {ok,Args}.

priority_code(<<"skip">>) -> 0;
priority_code(<<"low">>) -> 1;
priority_code(<<"normal">>) -> 2;
priority_code(<<"high">>) -> 3.

priority(0) -> skip;
priority(1) -> low;
priority(2) -> normal;
priority(3) -> high.

file_changes(#{<<"packed">> := P,<<"offset">> := 0} = M) when not is_map_key(<<"changes">>,M) ->
    B = base64:decode(P),
    true = byte_size(B) > 0 andalso byte_size(B) =< 40000 andalso byte_size(B) rem 4 =:= 0,
    [{I,priority(V)} || <<I:24,V>> <= B];
file_changes(#{<<"changes">> := Changes} = M) when not is_map_key(<<"packed">>,M) ->
    lists:map(fun([I,P]) when is_integer(I),I >= 0 -> {I,priority(priority_code(P))} end,Changes).

files({ok,Files},#{<<"offset">> := Offset}) when is_integer(Offset),Offset >= 0 ->
    case length(Files) of
        N when N > 10000 -> {error,too_large};
        N when Offset >= N -> {error,invalid_request};
        _ -> file_page(lists:nthtail(Offset,Files),64000,[])
    end;
files({ok,Files},_) -> {ok,#{<<"files">> => lists:map(fun file_row/1,Files)}};
files(Error,_) -> Error.

file_row({I,P,N,V}) ->
    #{<<"index">> => I,<<"path">> => utf8(iolist_to_binary(lists:join(<<"/">>,P))),
      <<"length">> => N,<<"priority">> => atom_to_binary(V)}.

file_page([],_,Acc) -> {ok,#{<<"files">> => lists:reverse(Acc),<<"more">> => false}};
file_page([F|Rest],Budget,Acc) ->
    Row = file_row(F),
    case Budget-iolist_size(json:encode(Row))-1 of
        N when N >= 0 -> file_page(Rest,N,[Row|Acc]);
        _ when Acc =:= [] -> {error,too_large};
        _ -> {ok,#{<<"files">> => lists:reverse(Acc),<<"more">> => true}}
    end.

snapshots() ->
    try
        Rows = ets:select(edl_downloads,[{{{status,'_'},'$1'},[],['$1']}],256),
        case Rows of
            '$end_of_table' -> #{};
            {List,_} -> maps:from_list([{I,summary(D)} || #{id := I} = D <- List])
        end
    catch error:badarg -> #{} end.

%% Avoid forwarding raw engine error terms or URLs containing credentials.
summary(Row) ->
    D = edl_destination:report(Row),
    Fields = [id,protocol,restartable,collision,name,dir,info_hash,state,progress,pieces,have,downloaded,uploaded,
              left,total_size,peers,fleet_peers,web_seed_count,download_limit,upload_limit,announce_interval,
              metadata_size,metadata_pieces,metadata_have,info_hash_v2,parts,parts_have,
              upload_rate,download_rate,sources,chunks,mirrors,done,
              active_requests,connection_limit,retry_attempt,retry_delay,http_issue],
    Keys = case maps:get(review_files,D,false) of true -> [review_files|Fields]; _ -> Fields end,
    M = maps:from_list([{atom_to_binary(K),value(V)} || {K,V} <- maps:to_list(maps:with(Keys,D)),
                        V =/= undefined]),
    case maps:get(info_hash_v2,D,undefined) of
        undefined -> M;
        _ -> M#{<<"meta_version">> => 2}
    end.

value(B) when is_boolean(B) -> B;
value(A) when is_atom(A) -> atom_to_binary(A);
value(B) when is_binary(B) -> utf8(B);
value(Map) when is_map(Map) -> maps:from_list([{atom_to_binary(K),V} || {K,V} <- maps:to_list(Map)]);
value(N) -> N.

utf8(B) ->
    case unicode:characters_to_binary(B) of
        Valid when is_binary(Valid) -> Valid;
        _ -> unicode:characters_to_binary(B,latin1)
    end.

unpack(#{<<"action">> := <<"add_sources">>,<<"args">> := #{<<"peers">> := Peers}},
       #{<<"result">> := #{<<"added">> := N} = R})
  when map_size(R) =:= 1,is_integer(N),N>=0,N=<length(Peers) -> {ok,R};
unpack(#{<<"action">> := A},#{<<"result">> := R})
  when A =:= <<"get_ed2k">>; A =:= <<"set_ed2k">> ->
    case edl_ed2k_discovery:valid_reply(R) of
        true -> {ok,R};
        false -> {error,node_unavailable}
    end;
unpack(_,#{<<"error">> := E}) ->
    case [A || A <- errors(),atom_to_binary(A) =:= E] of
        [A] -> {error,A};
        [] -> {error,node_unavailable}
    end;
unpack(#{<<"action">> := Action},#{<<"result">> := View})
  when Action =:= <<"peer_network">>; Action =:= <<"peer_details">> ->
    case valid_network(View,Action) of true -> {ok,View}; false -> {error,node_unavailable} end;
unpack(#{<<"action">> := <<"update">>},#{<<"result">> := #{<<"status">> := Status} = Reply})
  when map_size(Reply) =:= 1, (Status =:= <<"receiving">> orelse Status =:= <<"restarting">>) ->
    {ok,Reply};
unpack(#{<<"action">> := <<"update">>},_) -> {error,update_unavailable};
unpack(#{<<"action">> := <<"mkdir">>,<<"args">> := #{<<"name">> := N}},
       #{<<"result">> := #{<<"created">> := N} = Reply}) when map_size(Reply) =:= 1 -> {ok,Reply};
unpack(#{<<"action">> := <<"mkdir">>},_) -> {error,node_unavailable};
unpack(#{<<"action">> := <<"choose_folder">>},#{<<"result">> := #{<<"path">> := P} = M})
  when map_size(M) =:= 1 ->
    case P of
        null -> {ok,M};
        _ ->
            case edl_fleet_fs:validate_reply(undefined,#{<<"roots">> => [P],<<"default_dir">> => P}) of
                {ok,_} -> {ok,M};
                Error -> Error
            end
    end;
unpack(#{<<"action">> := <<"choose_folder">>},_) -> {error,node_unavailable};
unpack(#{<<"action">> := <<"fs_list">>,<<"args">> := Args},#{<<"result">> := R}) ->
    edl_fleet_fs:validate_reply(maps:get(<<"path">>,Args,undefined),R);
unpack(#{<<"action">> := A,<<"args">> := #{<<"offset">> := _}},
       #{<<"result">> := #{<<"files">> := [_|_] = Files,<<"more">> := More} = Page})
  when (A =:= <<"files">> orelse A =:= <<"set_files">>),is_boolean(More),map_size(Page) =:= 2 ->
    case unpack(#{<<"action">> => A},#{<<"result">> => #{<<"files">> => Files}}) of
        {ok,Files} when More -> {more,Files};
        Result -> Result
    end;
unpack(#{<<"action">> := A,<<"args">> := #{<<"offset">> := _}},_)
  when A =:= <<"files">>; A =:= <<"set_files">> -> {error,node_unavailable};
unpack(#{<<"action">> := A},#{<<"result">> := #{<<"files">> := Files}})
  when (A =:= <<"files">> orelse A =:= <<"set_files">>),is_list(Files) ->
    case lists:all(fun(#{<<"index">> := I,<<"path">> := P,<<"length">> := N,<<"priority">> := V} = M) ->
        map_size(M) =:= 4 andalso is_integer(I) andalso I >= 0 andalso is_binary(P) andalso
        is_integer(N) andalso N >= 0 andalso lists:member(V,[<<"skip">>,<<"normal">>,<<"high">>,<<"low">>]);
        (_) -> false end,Files) of
        true -> {ok,Files};
        false -> {error,node_unavailable}
    end;
unpack(#{<<"action">> := <<"check_history">>,<<"args">> := A},
       #{<<"result">> := #{<<"proof">> := Proof} = M}) when map_size(M) =:= 1 ->
    case edl_fleet_wire:hex(Proof,64) of
        true -> {ok,maps:merge(M,maps:with([<<"dir">>,<<"name">>,<<"size">>],A))};
        false -> {error,delete_failed}
    end;
unpack(#{<<"action">> := Action,<<"args">> := #{<<"id">> := Id}},
       #{<<"result">> := #{<<"history_removed">> := Id} = M})
  when map_size(M) =:= 1, (Action =:= <<"remove_history">> orelse Action =:= <<"delete_history">>) -> ok;
unpack(#{<<"action">> := <<"remove_files">>, <<"args">> := #{<<"id">> := Id}},
       #{<<"result">> := #{<<"files_removed">> := Id}}) -> ok;
unpack(#{<<"action">> := <<"remove">>, <<"args">> := #{<<"id">> := Id}},
       #{<<"result">> := #{<<"removed">> := Id}}) -> ok;
unpack(#{<<"args">> := Args} = M,#{<<"result">> := #{<<"id">> := Id} = D}) ->
    Action = maps:get(<<"action">>,M,<<"start">>),
    case lists:member(Action,[<<"start">>,<<"pause">>,<<"resume">>,<<"limits">>,<<"keep_both">>,<<"overwrite">>]) andalso
         maps:get(<<"id">>,Args,Id) =:= Id andalso edl_fleet_wire:summary(D) of
        true -> {ok,D};
        false -> {error,node_unavailable}
    end;
unpack(_,_) -> {error,node_unavailable}.

%% Only an explicit details request may carry an address and display name.
%% An anonymous reply must keep its original, narrower schema.
valid_network(#{<<"protocol">> := Proto,<<"rows">> := Rows,<<"total">> := Total,
                <<"connected">> := Connected,<<"connecting">> := Connecting} = View,Action)
  when is_list(Rows),length(Rows)=<100 ->
    Counts = [<<"total">>,<<"connected">>,<<"connecting">>],
    Fields = case Proto of
        <<"bittorrent">> -> Counts ++ [<<"seeds">>,<<"trackers">>,<<"tracker">>,
                                      <<"next_announce">>,<<"dht">>,<<"pex">>,<<"private">>];
        <<"ed2k">> -> Counts ++ [<<"queued">>,<<"retrying">>,<<"dropped">>,<<"kad">>,<<"server">>];
        _ -> []
    end,
    valid_discovery(Proto,View) andalso valid_web_seeds(Proto,View) andalso
        valid_metrics(maps:without([<<"rows">>,<<"protocol">>,<<"discovery">>,<<"web_seeds">>],View),Fields)
        andalso Connected+Connecting =< Total andalso length(Rows) =:= min(100,Total)
        andalso lists:all(fun(Row) -> valid_peer(Proto,Row,Action) end,Rows)
        andalso length(lists:usort([maps:get(<<"number">>,R) || R <- Rows])) =:= length(Rows);
valid_network(_,_) -> false.

valid_web_seeds(<<"bittorrent">>,#{<<"web_seeds">> := Seeds}) when is_list(Seeds),length(Seeds) =< 64 ->
    lists:all(fun({I,#{<<"number">> := N,<<"kind">> := Kind,<<"received">> := Bytes,
                       <<"active">> := Busy,<<"retry_in">> := Retry} = Row}) ->
        map_size(Row) =:= 5 andalso N =:= I andalso
        (Kind =:= <<"piece">> orelse Kind =:= <<"file">>) andalso metric(<<"received">>,Bytes)
        andalso is_boolean(Busy) andalso (Retry =:= null orelse
            (not Busy andalso is_integer(Retry) andalso Retry > 0 andalso Retry =< 86400));
        (_) -> false
    end,lists:enumerate(Seeds)) andalso
        length([ok || #{<<"active">> := true} <- Seeds]) =< 4;
valid_web_seeds(_,View) -> not maps:is_key(<<"web_seeds">>,View).

valid_discovery(<<"ed2k">>,#{<<"discovery">> := D}) ->
    edl_ed2k_discovery:valid_health(D);
valid_discovery(<<"bittorrent">>,#{<<"discovery">> := D}) when is_map(D) ->
    valid_health(D) andalso
    valid_metrics(maps:without([<<"failures">>,<<"rotations">>,<<"health">>],D),
                  [<<"tracker_peers">>,<<"dht_peers">>,<<"attempts">>,
                     <<"handshake_failures">>,<<"next_retry">>]) andalso
        maps:get(<<"handshake_failures">>,D) =< maps:get(<<"attempts">>,D)
        andalso valid_failures(D);
valid_discovery(_,View) -> not maps:is_key(<<"discovery">>,View).

valid_health(#{<<"health">> := #{<<"dht_busy">> := Busy} = H}) when is_boolean(Busy) ->
    valid_metrics(maps:remove(<<"dht_busy">>,H),
                  [<<"dht_queries">>,<<"dht_replies">>,<<"dht_nodes">>,
                   <<"tracker_fallbacks">>,<<"fallback_failures">>]) andalso
    maps:get(<<"dht_replies">>,H) =< maps:get(<<"dht_queries">>,H) andalso
    maps:get(<<"fallback_failures">>,H) =< maps:get(<<"tracker_fallbacks">>,H);
valid_health(D) -> not maps:is_key(<<"health">>,D).

valid_failures(#{<<"failures">> := F,<<"rotations">> := N,<<"handshake_failures">> := Total})
  when is_map(F) ->
    metric(<<"rotations">>,N) andalso
    valid_metrics(F,[<<"timeout">>,<<"refused">>,<<"unreachable">>,<<"closed">>,<<"protocol">>,<<"other">>])
    andalso lists:sum(maps:values(F)) =:= Total;
valid_failures(D) -> not (is_map_key(<<"failures">>,D) orelse is_map_key(<<"rotations">>,D)).

valid_peer(Proto,#{<<"ip">> := IP,<<"client">> := Client,
                   <<"available">> := Have,<<"units">> := Total,<<"transport">> := Transport} = Row,
           <<"peer_details">>) ->
    edl_peer_info:valid_ip(IP) andalso (Transport =/= <<"fleet">> orelse IP =:= null)
        andalso (Client =:= null orelse (is_binary(Client) andalso Client =:= edl_peer_info:client(Client)))
        andalso (Total =:= null orelse (is_integer(Total) andalso Total>0 andalso Total<(1 bsl 53)))
        andalso (Have =:= null orelse (is_integer(Have) andalso is_integer(Total)
                                        andalso Have>=0 andalso Have=<Total))
        andalso valid_peer(Proto,maps:without([<<"ip">>,<<"client">>,<<"available">>,<<"units">>],Row),
                           <<"peer_network">>);
valid_peer(Proto,#{<<"state">> := State,<<"transport">> := Transport} = Row,<<"peer_network">>) ->
    Common = [<<"number">>,<<"received">>,<<"pending">>,<<"incoming">>],
    {States,Transports,Extra} = case Proto of
        <<"bittorrent">> ->
            {[<<"connecting">>,<<"connected">>],[<<"unknown">>,<<"tcp">>,<<"utp">>,<<"fleet">>],
             [<<"sent">>,<<"seed">>,<<"choking">>,<<"interested">>,<<"am_choking">>,<<"am_interested">>]};
        <<"ed2k">> ->
            {[<<"new">>,<<"connecting">>,<<"queued">>,<<"upload">>,<<"accepted">>,<<"failed">>,<<"dropped">>],
             [<<"tcp">>,<<"fleet">>],[<<"fails">>,<<"bad_parts">>,<<"rank">>,<<"retry_in">>]}
    end,
    lists:member(State,States) andalso lists:member(Transport,Transports) andalso
        valid_metrics(maps:without([<<"state">>,<<"transport">>],Row),Common++Extra);
valid_peer(_,_,_) -> false.

valid_metrics(M,Fields) ->
    map_size(M) =:= length(Fields) andalso
        lists:all(fun(K) -> metric(K,maps:get(K,M,missing)) end,Fields).

metric(<<"tracker">>,V) ->
    lists:member(V,[<<"none">>,<<"off">>,<<"announcing">>,<<"waiting">>,<<"failed">>,<<"ok">>]);
metric(K,null) -> lists:member(K,[<<"private">>,<<"rank">>,<<"retry_in">>,<<"next_announce">>,
                                  <<"tracker_peers">>,<<"dht_peers">>,<<"next_retry">>]);
metric(K,V) ->
    case lists:member(K,[<<"incoming">>,<<"choking">>,<<"am_choking">>,<<"interested">>,
                         <<"am_interested">>,<<"seed">>,<<"dht">>,<<"pex">>,<<"private">>,
                         <<"kad">>,<<"server">>]) of
        true -> is_boolean(V);
        false -> is_integer(V) andalso V>=0 andalso V<(1 bsl 53)
    end.
