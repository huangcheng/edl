%% Admission and legacy state only. No engine calls or socket IO here.
%% The endpoint has one configured bearer, hence one rate window.
-module(edl_mcp_sessions).
-behaviour(gen_server).
-export([start_link/0, request/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2]).

start_link() -> gen_server:start_link({local,?MODULE}, ?MODULE, [], []).
request(Op) -> gen_server:call(?MODULE,Op).

init([]) ->
    {ok,#{times => [], sessions => #{}, streams => #{}}}.

handle_call(admit, _, #{times := Times, sessions := Sessions} = State) ->
    Now = erlang:monotonic_time(second),
    Recent = lists:takewhile(fun(T) -> T > Now - 60 end, Times),
    Live = maps:filter(fun(_,S) -> maps:get(seen,S) > Now - 1800 end,Sessions),
    [Pid ! finish || {Pid,{_,{legacy,Key},_}} <- maps:to_list(maps:get(streams,State)),
                     not is_map_key(Key,Live)],
    case length(Recent) < application:get_env(edl_mcp,rate_limit,120) of
        true -> {reply,ok,State#{times := [Now|Recent],sessions := Live}};
        false -> {reply,busy,State}
    end;
handle_call(create, _, #{sessions := Sessions} = State) when map_size(Sessions) < 256 ->
    Key = binary:encode_hex(crypto:strong_rand_bytes(32)),
    Entry = #{ready => false, seen => erlang:monotonic_time(second), uris => [], list => true},
    {reply,{ok,Key},State#{sessions := Sessions#{Key => Entry}}};
handle_call(create, _, State) -> {reply,busy,State};
handle_call({session,Key,Op}, _, #{sessions := Sessions,streams := Streams} = State) ->
    case maps:find(Key,Sessions) of
        error -> {reply,missing,State};
        {ok,S} ->
            Session = S#{seen := erlang:monotonic_time(second)},
            Pids = [P || {P,{_,{legacy,K},_}} <- maps:to_list(Streams), K =:= Key],
            case session(Op,Session) of
                delete ->
                    [P ! finish || P <- Pids],
                    {reply,ok,State#{sessions := maps:remove(Key,Sessions)}};
                {ok,New} ->
                    case maps:get(uris,New) =/= maps:get(uris,S) of
                        true -> [P ! {filters,filters(New)} || P <- Pids];
                        false -> ok
                    end,
                    {reply,ok,State#{sessions := Sessions#{Key => New}}};
                Err -> {reply,Err,State}
            end
    end;
handle_call({open,Era,Id,Filters}, {Pid,_}, #{streams := Streams,sessions := Sessions} = State) ->
    Free = map_size(Streams) < application:get_env(edl_mcp,max_subscriptions,16),
    F = case Era of
        modern -> Filters;
        {legacy,K} ->
            case maps:get(K,Sessions,undefined) of
                #{ready := true} = Session -> filters(Session);
                _ -> undefined
            end
    end,
    Duplicate = lists:any(fun({_,E,I}) -> E =:= Era andalso I =:= Id end,maps:values(Streams)),
    case Free andalso F =/= undefined andalso not Duplicate of
        true ->
            Entry = {monitor(process,Pid),Era,Id},
            {reply,{ok,F},State#{streams := Streams#{Pid => Entry}}};
        false -> {reply,busy,State}
    end;
handle_call(drain, _, #{streams := Streams} = State) ->
    [P ! finish || P <- maps:keys(Streams)],
    {reply,maps:keys(Streams),State};
handle_call(_, _, State) -> {reply,error,State}.

session(delete,_) -> delete;
session(initialized,S) -> {ok,S#{ready := true}};
session(_,#{ready := false}) -> pending;
session(check,S) -> {ok,S};
session({add,Uri},#{uris := Uris} = S) ->
    New = lists:usort([Uri|Uris]),
    case length(New) =< application:get_env(edl_mcp,max_subscription_uris,64) of
        true -> {ok,S#{uris := New}};
        false -> busy
    end;
session({remove,Uri},#{uris := Uris} = S) -> {ok,S#{uris := lists:delete(Uri,Uris)}}.

filters(S) -> maps:with([uris,list],S).

handle_info({'DOWN',Ref,process,Pid,_}, #{streams := Streams} = State) ->
    case maps:find(Pid,Streams) of
        {ok,{Ref,_,_}} -> {noreply,State#{streams := maps:remove(Pid,Streams)}};
        _ -> {noreply,State}
    end;
handle_info(_, State) -> {noreply,State}.

handle_cast(_, State) -> {noreply,State}.
