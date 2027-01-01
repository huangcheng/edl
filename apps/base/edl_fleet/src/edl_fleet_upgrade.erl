%% Only the controller's locally published application bundle can be sent.
%% No network location, path, shell command or package comes from the API.
%% The small boot manager stays in the base installation. OTP reads the
%% chosen application archive directly, without extracting into user data.
-module(edl_fleet_upgrade).
-behaviour(gen_server).
-include_lib("stdlib/include/zip.hrl").
-include_lib("kernel/include/file.hrl").
-export([push/2,boot/1,enabled/0,admitted/0,part/1,version/1,verify/3]).
-export([init/1,handle_call/3,handle_cast/2,handle_info/2,format_status/1]).

-define(MAX,2097152).
-define(CHUNK,45000).

version(V) when is_binary(V),byte_size(V) =< 32 ->
    case re:run(V,<<"^(0|[1-9][0-9]*)[.](0|[1-9][0-9]*)[.](0|[1-9][0-9]*)\\z">>,
                [{capture,all_but_first,binary}]) of
        {match,Parts} -> [binary_to_integer(P) || P <- Parts];
        _ -> invalid
    end;
version(_) -> invalid.

newer(V,Old) ->
    A = version(V), B = version(Old),
    is_list(A) andalso is_list(B) andalso A > B.

push(Id,#{<<"version">> := V} = M) when map_size(M) =:= 1 ->
    case edl_fleet_registry:call({get,Id}) of
        {ok,#{connected := true,auto_update := true,version := Old,update_ready := true}} ->
            case newer(V,Old) of
                true -> publish(Id,V);
                false -> {error,update_unavailable}
            end;
        {ok,#{connected := false}} -> {error,node_unavailable};
        {ok,_} -> {error,update_unavailable};
        Error -> Error
    end;
push(_,_) -> {error,invalid_request}.

publish(Id,V) ->
    Lock = {{?MODULE,Id},self()},
    case global:set_lock(Lock,[node()],0) of
        false -> {error,update_unavailable};
        true ->
            try
                {ok,F} = file:open(os:getenv("EDL_WORKER_PACKAGE"),[read,binary,raw]),
                {ok,B} = try file:read(F,?MAX+1) after file:close(F) end,
                Hash = digest(B),
                ok = verify(B,V,Hash),
                Info = #{<<"version">> => V,<<"sha256">> => Hash,<<"size">> => byte_size(B)},
                edl_fleet_handoff:run(Id,V,fun() -> send(Id,Info,B) end)
            catch _:_ -> {error,update_unavailable}
            after global:del_lock(Lock,[node()]) end
    end.

send(Id,#{<<"size">> := Total} = Info,Bin) ->
    N = min(?CHUNK,byte_size(Bin)),
    <<Chunk:N/binary,Rest/binary>> = Bin,
    Args = Info#{<<"offset">> => Total-byte_size(Bin),<<"data">> => base64:encode(Chunk)},
    case edl_fleet_registry:request(Id,update,Args) of
        {ok,#{<<"status">> := <<"receiving">>}} when Rest =/= <<>> -> send(Id,Info,Rest);
        {ok,#{<<"status">> := <<"restarting">>} = Reply} when Rest =:= <<>> -> {ok,Reply};
        {error,_} = Error -> Error;
        _ -> {error,update_unavailable}
    end.

digest(B) -> binary:encode_hex(crypto:hash(sha256,B),lowercase).

verify(B,V,Hash) when byte_size(B) =< ?MAX ->
    true = is_list(version(V)),
    Hash = digest(B),
    {ok,Entries} = zip:table(B),
    true = length(Entries) =< 1024,
    Sizes = [Size || #zip_file{info = #file_info{size = Size}} <- Entries],
    true = lists:sum(Sizes) =< 33554432,
    [Len] = [L || #zip_file{name = "ebin/edl_fleet.app",info = #file_info{size = L}} <- Entries],
    true = Len =< 65536,
    {ok,[{_,Meta}]} = zip:extract(B,[memory,{file_list,["ebin/edl_fleet.app"]}]),
    true = byte_size(Meta) =< 65536,
    V = metadata_version(Meta),
    ok.

metadata_version(Meta) ->
    {match,[V]} = re:run(Meta,<<"\\{\\s*vsn\\s*,\\s*\"([0-9.]+)\"\\s*\\}">>,
                         [{capture,all_but_first,binary}]),
    V.

enabled() -> is_pid(whereis(?MODULE)).
admitted() -> gen_server:cast(?MODULE,{admitted,self()}).
part(Args) ->
    try gen_server:call(?MODULE,{part,Args},10000)
    catch exit:_ -> {error,update_unavailable} end.

boot(Dir) ->
    {ok,_} = gen_server:start({local,?MODULE},?MODULE,Dir,[]),
    gen_server:call(?MODULE,phase).

%% Move the candidate marker before loading any new code. An interrupted
%% trial cannot be selected twice. The active pointer is changed only after
%% the new application has rejoined the original controller.
init(Dir) ->
    Root = filename:absname(filename:join(Dir,"worker-updates")),
    Next = filename:join(Root,"next"),
    Trial = filename:join(Root,"trial"),
    Active = filename:join(Root,"active"),
    %% A local service migration creates the probe before starting the VM.
    %% Ordinary workers never write diagnostic files on connection attempts.
    Marker = filename:join(Root,"installing"),
    Probe = filelib:is_regular(Marker),
    Report = Probe andalso filelib:file_size(Marker) =:= 6 andalso
             file:read_file(Marker) =:= {ok,<<"status">>},
    S = #{root => Root,phase => ready,probe => Probe,report => Report},
    progress_file(S,<<"booted">>),
    case file:rename(Next,Trial) of
        ok ->
            case load_slot(Root,Trial) of
                {ok,Slot,V} ->
                    erlang:send_after(45000,self(),rollback),
                    {ok,S#{slot => Slot,phase => trial,target => V}};
                _ -> self() ! restart, {ok,S#{phase => restarting}}
            end;
        {error,enoent} ->
            _ = file:delete(Trial),
            case load_slot(Root,Active) of
                {ok,Slot,_} -> {ok,S#{slot => Slot}};
                _ -> {ok,S#{slot => <<"b">>}}
            end;
        _ -> {stop,update_storage_unavailable}
    end.

load_slot(Root,Pointer) ->
    try
        true = filelib:file_size(Pointer) =< 97,
        {ok,<<Slot:1/binary,Hash:64/binary,V/binary>>} = file:read_file(Pointer),
        true = Slot =:= <<"a">> orelse Slot =:= <<"b">>,
        Path = archive(Root,Slot),
        true = filelib:file_size(Path) =< ?MAX,
        {ok,Bin} = file:read_file(Path),
        ok = verify(Bin,V,Hash),
        %% A locally installed newer base (for example a replaced Docker
        %% image) supersedes an older active archive in the state volume.
        {ok,Base,_} = erl_prim_loader:get_file(code:where_is_file("edl_fleet.app")),
        true = newer(V,metadata_version(Base)),
        true = code:add_patha(filename:join(Path,"ebin")),
        {ok,Slot,V}
    catch _:_ -> unavailable end.

archive(Root,Slot) -> filename:join(Root,binary_to_list(Slot) ++ ".ez").

format_status(Status) -> maps:without([state,message,log,reason],Status).

handle_cast({admitted,Pid},#{phase := trial} = S) ->
    erlang:send_after(2000,self(),{confirm,Pid}),
    {noreply,S};
handle_cast({admitted,Pid},#{phase := ready,probe := true} = S) ->
    %% A Windows scanner may hold the probe open. Never rely on a single
    %% rename for the local service to learn about successful admission.
    {noreply,acknowledge(Pid,20,S)};
handle_cast({progress,Stage},#{probe := true} = S) ->
    progress_file(S,Stage),
    {noreply,S};
handle_cast(_,S) -> {noreply,S}.

progress_file(#{probe := true,report := true,root := Root},Stage) ->
    case lists:member(Stage,[<<"booted">>,<<"connecting">>,<<"unreachable">>,
                             <<"tls_failed">>,<<"rejected">>,<<"handshake_failed">>]) of
        true ->
            _ = file:write_file(filename:join(Root,"connection"),Stage,[sync]),
            ok;
        false -> ok
    end;
progress_file(_,_) -> ok.

acknowledge(Pid,Retries,#{root := Root} = S) ->
    Probe = filename:join(Root,"installing"),
    Ready = filename:join(Root,"confirmed"),
    case file:rename(Probe,Ready) of
        ok -> S#{probe := false};
        _ ->
            case filelib:is_regular(Probe) andalso file:write_file(Ready,<<>>,[exclusive,sync]) of
                ok -> S#{probe := false};
                false -> S#{probe := false};
                _ when Retries > 0 ->
                    erlang:send_after(500,self(),{retry_ack,Pid,Retries-1}),
                    S;
                _ -> S
            end
    end.

handle_info({retry_ack,Pid,Retries},#{probe := true} = S) ->
    case is_process_alive(Pid) of
        true -> {noreply,acknowledge(Pid,Retries,S)};
        false -> {noreply,S}
    end;
handle_info({confirm,Pid},#{phase := trial,root := Root,target := V} = S) ->
    case is_process_alive(Pid) andalso application:get_key(edl_fleet,vsn) =:= {ok,binary_to_list(V)} andalso
         file:rename(filename:join(Root,"trial"),filename:join(Root,"active")) of
        ok -> {noreply,S#{phase := ready}};
        _ -> {noreply,S}
    end;
handle_info(rollback,#{phase := trial} = S) ->
    init:restart(), {noreply,S#{phase := restarting}};
handle_info(restart,S) ->
    init:restart(), {noreply,S#{phase := restarting}};
handle_info({timeout,Ref,expire},#{transfer := {Ref,_,_,_}} = S) ->
    {noreply,maps:remove(transfer,S)};
handle_info(_,S) -> {noreply,S}.

handle_call(phase,_,#{phase := Phase} = S) -> {reply,Phase,S};
handle_call({part,A},_,#{phase := ready} = S) ->
    try receive_part(A,S)
    catch _:_ -> {reply,{error,update_unavailable},maps:remove(transfer,S)} end;
handle_call(_,_,S) -> {reply,{error,update_unavailable},S}.

receive_part(#{<<"offset">> := Offset,<<"size">> := Total,<<"version">> := V,
               <<"sha256">> := Hash,<<"data">> := Data} = A,S) ->
    Info = maps:without([<<"data">>,<<"offset">>],A),
    {Ref,Parts} = case Offset of
        0 ->
            {ok,Installed} = application:get_key(edl_fleet,vsn),
            true = newer(V,list_to_binary(Installed)),
            case maps:find(transfer,S) of
                {ok,{Old,_,_,_}} -> erlang:cancel_timer(Old);
                error -> ok
            end,
            R = erlang:start_timer(60000,self(),expire),
            {R,[]};
        _ ->
            {R,Info,Offset,Acc} = maps:get(transfer,S),
            {R,Acc}
    end,
    Chunk = base64:decode(Data),
    true = Total =< ?MAX andalso byte_size(Chunk) =:= min(?CHUNK,Total-Offset),
    case Offset+byte_size(Chunk) of
        Total ->
            erlang:cancel_timer(Ref),
            B = iolist_to_binary(lists:reverse([Chunk|Parts])),
            ok = verify(B,V,Hash),
            ok = stage(S,B,V,Hash),
            erlang:send_after(500,self(),restart),
            {reply,{ok,#{<<"status">> => <<"restarting">>}},maps:remove(transfer,S#{phase := restarting})};
        N ->
            {reply,{ok,#{<<"status">> => <<"receiving">>}},S#{transfer => {Ref,Info,N,[Chunk|Parts]}}}
    end.

stage(#{root := Root,slot := Current},Bin,V,Hash) ->
    Slot = case Current of <<"a">> -> <<"b">>; <<"b">> -> <<"a">> end,
    Path = archive(Root,Slot),
    ok = filelib:ensure_dir(Path),
    ok = replace(Path,Bin),
    {ok,Tasks} = edl_engine:list(),
    true = lists:all(fun(#{state := State}) -> lists:member(State,[completed,paused,error]) end,Tasks),
    ok = replace(filename:join(Root,"next"),<<Slot/binary,Hash/binary,V/binary>>).

replace(Path,Bin) ->
    Tmp = Path ++ ".new",
    _ = file:delete(Tmp),
    ok = file:write_file(Tmp,Bin,[exclusive,sync]),
    file:rename(Tmp,Path).
