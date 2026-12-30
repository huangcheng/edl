%% Kad2 source and keyword discovery. UDP has no transaction id, so match
%% responses by endpoint, opcode, target and (where present) sender id.
%% A referral is only a candidate until it answers our HELLO.
-module(edl_ed2k_kad_node).
-behaviour(gen_server).
-include_lib("edl_ed2k_core/include/edl_ed2k_kad.hrl").

-export([start_link/1, status/1, discover/4, cancel/2, publish_keywords/4, find_keyword/2, find_keyword/3]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-record(s, {socket, port, tcp, id, client, bootstrap, resolver,
            udp_secret, helper, udp_job, udp_wait, udp_result = unknown,
            next_udp_check, next_udp_reply, votes = {0,#{}}, public_ip,
            probing = false, mapped_port = 0, tested = #{},
            role = disabled, buddy, offer, next_buddy, next_ping, next_callback,
            callbacks = #{}, share,
            checks = false, check = undefined, result = unknown,
            next_check, next_return, returning = undefined,
            contacts = [], seen = #{}, pending = #{}, searches = #{}, index = #{}, keywords = #{}}).

start_link(#{name := Name} = Opts) ->
    gen_server:start_link({local, Name}, ?MODULE, Opts, []);
start_link(Opts) -> gen_server:start_link(?MODULE, Opts, []).

status(Node) -> gen_server:call(Node, status).

discover(Node, Hash, Size, Mode) ->
    gen_server:cast(Node, {discover, self(), edl_ed2k_kad:key(Hash), Size, Mode}).

publish_keywords(Node, Hash, Name, Size)
  when is_binary(Hash), byte_size(Hash) =:= 16, is_integer(Size), Size > 0, Size =< 16#4000000000 ->
    case {edl_path:safe_name(Name), edl_ed2k_kad:keywords(Name)} of
        {{ok, Name}, [_ | _] = Words} ->
            File = {edl_ed2k_kad:key(Hash), edl_ed2k_kad:keyword_tags(Name, Size)},
            gen_server:cast(Node, {keywords, self(), lists:sublist(Words, 16), {store, File}});
        _ -> {error, invalid_name}
    end;
publish_keywords(_, _, _, _) -> {error, invalid_file}.

find_keyword(Node,Word) -> lookup_keyword(Node,Word,{keyword,all,undefined}).

find_keyword(Node,Word,Filter) ->
    case edl_ed2k_kad:expression(Filter) of
        {ok,Expr} -> lookup_keyword(Node,Word,{keyword,Expr,Filter});
        Error -> Error
    end.

lookup_keyword(Node,Word,Mode) ->
    case edl_ed2k_kad:keywords(Word) of
        [{_, _}] = Words -> gen_server:cast(Node, {keywords, self(), Words, Mode});
        _ -> {error, invalid_keyword}
    end.

cancel(Node, Hash) ->
    gen_server:cast(Node, {cancel, self(), edl_ed2k_kad:key(Hash)}).

init(Opts) ->
    {ok, Socket} = gen_udp:open(maps:get(port, Opts, 0),
                               [binary, {ip, maps:get(ip, Opts, {0,0,0,0})},
                                {active, once}, {recbuf, 262144}]),
    {ok, Port} = inet:port(Socket),
    File = filename:join(maps:get(state_dir, Opts), <<"ed2k.kad">>),
    Id = case file:read_file(File) of
             {ok, <<Saved:16/binary>>} -> Saved;
             _ ->
                 New = crypto:strong_rand_bytes(16),
                 ok = filelib:ensure_dir(File),
                 ok = file:write_file(File, New),
                 New
         end,
    self() ! tick,
    {ok, #s{socket = Socket, port = Port, id = Id, tcp = maps:get(tcp, Opts),
            udp_secret = crypto:strong_rand_bytes(4),
            role = maps:get(buddy,Opts,application:get_env(edl_ed2k,kad_buddy,disabled)),
            share = maps:get(share,Opts,whereis(edl_ed2k_share)),
            next_buddy = now_s(),next_ping = now_s(),next_callback = now_s(),
            helper = maps:get(udp_helper,Opts,application:get_env(edl_ed2k,kad_udp_helper,[])),
            next_udp_check = now_s(),next_udp_reply = now_s(),
            checks = maps:get(checks,Opts,application:get_env(edl_ed2k,kad_firewall_checks,false)),
            next_check = now_s(), next_return = now_s(),
            client = edl_ed2k_kad:key(maps:get(client, Opts)),
            bootstrap = lists:sublist(maps:get(bootstrap, Opts, []), 20)}}.

handle_call(status, _, S) ->
    {reply, #{buddy => buddy_status(S),id => S#s.id, port => S#s.port, tcp_reachability => S#s.result,
              udp_reachability => S#s.udp_result, observed_port => element(1,S#s.votes),
              verified_port => S#s.mapped_port, contacts => length(S#s.contacts),
              indexed => map_size(S#s.index), keywords => map_size(S#s.keywords),
              pending => map_size(S#s.pending)}, S};
handle_call({kad_hello,H,Ip,Tcp},{Peer,_},S) ->
    accept_hello(H,Ip,Tcp,Peer,S,now_s());
handle_call(_, _, S) -> {reply, {error, unsupported}, S}.

handle_cast({discover, Owner, Key, Size, Mode}, S)
  when is_pid(Owner), byte_size(Key) =:= 16, is_integer(Size), Size > 0,
       Size =< 16#4000000000, (Mode =:= find orelse Mode =:= publish),
       map_size(S#s.searches) < 128 ->
    Job = #{owner => Owner, mode => Mode, size => Size, tried => #{},
            expires => now_s() + 45},
    S1 = forget(Key, S),
    Next = case {Mode,publication(S)} of
        {publish,waiting} -> Job#{expires => now_s()+1800,waiting => true};
        _ -> Job
    end,
    {noreply, advance(Key, S1#s{searches = (S1#s.searches)#{Key => Next}})};
handle_cast({keywords, Owner, Words, Mode}, S) ->
    Next = lists:foldl(fun({Word, Key}, Acc = #s{searches = Jobs}) ->
        %% A file hash can also be a keyword hash. Do not displace a
        %% source lookup with the same on-wire target.
        case maps:find(Key, Jobs) of
            {ok, #{size := _}} -> Acc;
            _ when map_size(Jobs) >= 128 -> Acc;
            _ ->
                Job = #{owner => Owner, mode => Mode, word => Word, tried => #{},
                        expires => now_s() + 45},
                advance(Key, (forget(Key, Acc))#s{searches = Jobs#{Key => Job}})
        end
    end, S, Words),
    {noreply, Next};
handle_cast({cancel, Owner, Key}, S) ->
    Owned = [K || {K, #{owner := P, mode := {store, {File, _}}}} <-
                      maps:to_list(S#s.searches), P =:= Owner, File =:= Key],
    {noreply, cancel_source(Key, Owner, lists:foldl(fun forget/2, S, Owned))};
handle_cast({buddy_connected,P},S = #s{buddy = #{pid := P,state := dialing}=B}) ->
    Ready = S#s{buddy = B#{state := connected},next_ping = now_s()+600},
    {noreply,lists:foldl(fun advance/2,Ready,
        [K || {K,#{mode := publish}} <- maps:to_list(Ready#s.searches)])};
handle_cast({buddy_ping,P},S = #s{role = serve,buddy = #{pid := P},next_ping = At}) ->
    case now_s()>=At of
        true -> gen_server:cast(P,{buddy,self(),buddy_pong}),{noreply,S#s{next_ping = now_s()+600}};
        false -> {noreply,S}
    end;
handle_cast({buddy_return,P,B,File,Ip,Port},S = #s{role = request,buddy = #{pid := P,id := B}}) ->
    {noreply,return_buddy(File,Ip,Port,S,now_s())};
handle_cast({udp_check,Ip,Inside,Outside,Key},S = #s{checks = true}) ->
    {noreply,udp_reply(Ip,Inside,Outside,Key,S,now_s())};
handle_cast({inbound_tcp,Ip},S = #s{check = {{Ip,_},Until,_}}) ->
    case now_s()<Until of
        true -> {noreply,S#s{check = undefined,result = reachable}};
        false -> {noreply,S}
    end;
handle_cast(_, S) -> {noreply, S}.

cancel_source(Key, Owner, S0) ->
    Hash = edl_ed2k_kad:key(Key),
    Pending = maps:filter(fun(_,{_,P,H}) -> P =/= Owner orelse H =/= Hash end,S0#s.callbacks),
    S = S0#s{callbacks = Pending},
    case maps:find(Key, S#s.searches) of
        {ok, #{owner := Owner}} -> forget(Key, S);
        _ -> S
    end.

forget(Key, S) ->
    Pending = maps:filter(fun({{_, Target}, _}, _) -> Target =/= Key;
                             (_, _) -> true
                          end, S#s.pending),
    S#s{pending = Pending, searches = maps:remove(Key, S#s.searches)}.

handle_info({udp, Socket, Ip, Port, Packet}, #s{socket = Socket} = S) ->
    Next = case decode_packet(Ip,Packet,S) of
               {ok, Msg} when Port > 0 -> packet(Msg, {Ip, Port}, S);
               _ -> S
           end,
    ok = inet:setopts(Socket, [{active, once}]),
    {noreply, Next};
handle_info(tick, S) ->
    erlang:send_after(1000, self(), tick),
    Now = now_s(),
    Alive = fun(_, Expiry) -> Expiry > Now end,
    Seen = maps:filter(Alive, S#s.seen),
    Jobs = maps:filter(fun(_, #{expires := End, owner := P}) ->
                               End > Now andalso is_process_alive(P)
                       end, S#s.searches),
    Waiters = maps:filter(fun(_,{End,Owner,_}) -> End>Now andalso is_process_alive(Owner) end,S#s.callbacks),
    Next = S#s{callbacks = Waiters,contacts = [C || C <- S#s.contacts, maps:is_key(endpoint(C), Seen)],
               seen = Seen, searches = Jobs,
               pending = maps:filter(fun(_, {End, _}) -> End > Now end, S#s.pending),
               keywords = maps:filter(fun(_, {End, _, _}) -> End > Now end, S#s.keywords),
               index = maps:filter(fun(_, {End, _, _}) -> End > Now end, S#s.index)},
    {noreply, lists:foldl(fun advance/2, buddy_tick(Now,check_udp(Now,check_listener(Now,bootstrap(Next)))), maps:keys(Jobs))};
handle_info({resolved, Pid, Addrs}, S = #s{resolver = {Pid, _}}) ->
    Next = lists:foldl(fun(E, Acc) -> request(boot, E, {bootstrap_req}, any, Acc) end,
                       S, Addrs),
    {noreply, Next};
handle_info({'DOWN',Ref,process,Pid,_},S = #s{buddy = #{pid := Pid,monitor := Ref}}) ->
    {noreply,S#s{buddy = undefined,next_buddy = now_s()+30}};
handle_info({'DOWN',Ref,process,Pid,Reason},S = #s{udp_job = {resolve,Pid,Ref,Port}}) ->
    Next = S#s{udp_job = undefined},
    case Reason of
        {resolved,{ok,Ip}} -> {noreply,udp_request(Ip,Port,Next)};
        _ -> {noreply,Next}
    end;
handle_info({'DOWN',Ref,process,Pid,_},S = #s{udp_job = {peer,Pid,Ref}}) ->
    {noreply,S#s{udp_job = undefined}};
handle_info({'DOWN', Ref, process, Pid, _}, S = #s{resolver = {Pid, Ref}}) ->
    erlang:send_after(30000, self(), retry_bootstrap),
    {noreply, S#s{resolver = waiting}};
handle_info({'DOWN',Ref,process,Pid,_},S = #s{returning = {Pid,Ref}}) ->
    {noreply,S#s{returning = undefined}};
handle_info(retry_bootstrap, S) -> {noreply, S#s{resolver = undefined}};
handle_info(_, S) -> {noreply, S}.

terminate(_, S) ->
    case S#s.buddy of #{pid := P} -> gen_server:cast(P,stop); _ -> ok end,
    case S#s.udp_job of {peer,Peer,_} -> exit(Peer,shutdown); _ -> ok end,
    case S#s.returning of {Pid,_} -> exit(Pid,shutdown); _ -> ok end,
    gen_udp:close(S#s.socket).

now_s() -> erlang:monotonic_time(second).

bootstrap(#s{resolver = undefined, bootstrap = [_ | _] = Hosts, contacts = []} = S) ->
    Owner = self(),
    Ref = spawn_monitor(fun() ->
        Addrs = [{Ip, P} || {Host, P} <- Hosts, is_integer(P), P > 0, P =< 65535,
                            {ok, Ip} <- [resolve(Host)]],
        Owner ! {resolved, self(), Addrs}
    end),
    S#s{resolver = Ref};
bootstrap(S) -> S.

resolve(Host) when is_binary(Host) -> inet:getaddr(binary_to_list(Host), inet);
resolve(Host) -> inet:getaddr(Host, inet).

send({Ip, Port}, Msg, S) ->
    _ = gen_udp:send(S#s.socket, Ip, Port, edl_ed2k_kad:encode_packed(Msg)),
    S.

request(Kind, E, Msg, Expected, S = #s{pending = Pending}) ->
    K = {Kind, E},
    case map_size(Pending) < 512 andalso not maps:is_key(K, Pending) of
        true -> send(E, Msg, S#s{pending = Pending#{K => {now_s() + 5, Expected}}});
        false -> S
    end.

endpoint({_, <<A,B,C,D>>, P, _, _}) -> {{A,B,C,D}, P}.
ip_bytes({{A,B,C,D}, _}) -> <<A,B,C,D>>.

hello(E, Id, S) ->
    case Id =:= S#s.id orelse maps:is_key(E, S#s.seen) of
        true -> S;
        false -> request(hello, E, {hello_req, S#s.id, S#s.tcp, ?KADEMLIA_VERSION, []}, Id, S)
    end.

referrals(From, Contacts, S) ->
    lists:foldl(fun({Id, _, Port, _, V} = C, Acc) ->
        E = endpoint(C),
        case Port > 0 andalso V >= 2 andalso allowed(From, E) of
            true -> hello(E, Id, Acc);
            false -> Acc
        end
    end, S, Contacts).

%% Public contacts may only refer us to public addresses. Keep loopback
%% clusters local, including when several nodes use the same IP.
allowed({From, _}, {Ip, _}) ->
    edl_ed2k:allowed_source(From, Ip).

packet({find_buddy,B,U,Tcp},E,S = #s{role = serve,result = reachable,udp_result = reachable,
                                     buddy = undefined,offer = undefined}) ->
    case confirmed(E,Tcp,S) andalso U=/=S#s.client andalso U=/= <<0:128>> of
        true ->
            Offer = {now_s()+30,B,edl_ed2k_kad:key(U),element(1,E),Tcp},
            send(E,{buddy_found,B,S#s.client,S#s.tcp},S#s{offer = Offer});
        false -> S
    end;
packet({buddy_found,B,U,Tcp},E,S) -> packet({buddy_found,B,U,Tcp,0},E,S);
packet({buddy_found,B,U,Tcp,Flags},E,S = #s{role = request,buddy = undefined}) ->
    connect_buddy(E,B,U,Tcp,Flags,S);
packet({callback_req,B,File,Tcp},E,S = #s{role = serve,buddy = #{id := B,pid := P}}) ->
    case now_s()>=S#s.next_callback andalso confirmed(E,Tcp,S) of
        true ->
            gen_server:cast(P,{buddy,self(),{buddy_callback,B,File,ip_bytes(E),Tcp}}),
            S#s{next_callback = now_s()+30};
        false -> S
    end;
packet({verified_udp,Code,Port,End},{Ip,_},S = #s{udp_wait = {Ip,_,End,_}}) ->
    case Code=:=0 andalso now_s()<End andalso not known_ip(Ip,S) of
        true -> S#s{udp_wait = undefined,udp_result = reachable,mapped_port = Port};
        false -> S#s{udp_wait = undefined,udp_result = unknown}
    end;
packet({pong,Port},E = {Ip,_},S = #s{probing = true}) ->
    case maps:take({ping,E},S#s.pending) of
        {{Until,_},Rest} ->
            case now_s()<Until andalso maps:is_key(E,S#s.seen) of
                true -> S#s{pending = Rest,votes = edl_ed2k_kad_table:port_vote(Ip,Port,S#s.votes)};
                false -> S
            end;
        _ -> S
    end;
packet({firewalled2_req,Tcp,User,Options},E,S = #s{checks = true,returning = undefined}) ->
    answer_check(E,Tcp,User,Options,S,now_s());
packet({firewalled_res,<<A,B,C,D>>},E,S = #s{check = {E,Until,_}}) ->
    S#s{check = {E,Until,accepted},public_ip = {A,B,C,D}};
packet(ping, E = {_, Port}, S) -> send(E, {pong, Port}, S);
packet({bootstrap_req}, E, S) ->
    send(E, {bootstrap_res, S#s.id, S#s.tcp, ?KADEMLIA_VERSION,
             lists:sublist(S#s.contacts, 20)}, S);
packet({bootstrap_res, Id, _, _, Cs}, E, S) when length(Cs) =< 20 ->
    case maps:take({boot, E}, S#s.pending) of
        error -> S;
        {_, Rest} -> referrals(E, Cs, hello(E, Id, S#s{pending = Rest}))
    end;
packet({hello_req, Id, _, _, _}, E, S) ->
    send(E, {hello_res, S#s.id, S#s.tcp, ?KADEMLIA_VERSION, []}, hello(E, Id, S));
packet({hello_res, Id, Tcp, V, _}, E = {_, Udp}, S) when V >= 2, Id =/= S#s.id ->
    case maps:take({hello, E}, S#s.pending) of
        {{_, Id}, Rest} ->
            C = {Id, ip_bytes(E), Udp, Tcp, V},
            Old = [X || X <- S#s.contacts, endpoint(X) =/= E],
            New = edl_ed2k_kad_table:insert(S#s.id, C, Old),
            Seen = maps:with([endpoint(X) || X <- New], (S#s.seen)#{E => now_s() + 1800}),
            S#s{pending = Rest, contacts = New, seen = Seen};
        _ -> S
    end;
packet({req, Count, Key, Id}, E, S) when Id =:= S#s.id, Count =< ?KADEMLIA_FIND_NODE ->
    Cs = [C || C <- S#s.contacts, endpoint(C) =/= E],
    send(E, {res, Key, edl_ed2k_kad_table:closest(Key, Count, Cs)}, S);
packet({res, Key, Cs}, E, S) ->
    case maps:take({{helper,Key},E},S#s.pending) of
        {{Until,_},Rest} when length(Cs)=< ?KADEMLIA_FIND_NODE ->
            auto_helper(E,Until,Cs,S#s{pending = Rest});
        _ -> lookup_response(Key,Cs,E,S)
    end;
packet({publish_key_req, Key, Files}, E = {Ip, _}, S) when length(Files) =< 50 ->
    case maps:is_key(E, S#s.seen) andalso in_range(Key, S#s.id, Ip) of
        false -> S;
        true ->
            Expiry = now_s() + 86400,
            Entries = [{{Key, binary:copy(File)}, {Expiry, Name, Size}} ||
                          {File, Tags} <- Files,
                          {ok, Name, Size} <- [edl_ed2k_kad:keyword_file(Key, Tags)]],
            Index = maps:merge(S#s.keywords, maps:from_list(Entries)),
            case Entries =/= [] andalso map_size(Index) =< 4096 of
                true -> send(E, {publish_res, Key, map_size(Index) * 100 div 4096},
                             S#s{keywords = Index});
                false -> S
            end
    end;
packet({search_key_req,Key,Start},E,S) ->
    keyword_page(Key,Start,all,E,S);
packet({search_key_req,Key,Start,Filter},E,S) ->
    {ok,Expr} = edl_ed2k_kad:expression(Filter),
    keyword_page(Key,Start,Expr,E,S);
packet({publish_source_req, Key, Source, Tags}, E = {Ip, Udp}, S) ->
    case maps:is_key(E, S#s.seen) andalso in_range(Key, S#s.id, Ip)
         andalso published_source(Tags,E) of
        {ok, Tcp, Size,Via} when map_size(S#s.index) < 4096 ->
            %% Never trust a source's claim about its IP.
            Entry = {now_s() + 3600, Size, {Ip, Tcp, Udp,Via}},
            Index = (S#s.index)#{{Key, Source} => Entry},
            send(E, {publish_res, Key, map_size(Index) * 100 div 4096}, S#s{index = Index});
        _ -> S
    end;
packet({search_source_req, Key, Start, Size}, E, S) ->
    Entries = lists:sort([{Source, Addr, N} ||
                            {{K, Source}, {_, N, {Ip,Tcp,_,Via}=Addr}} <- maps:to_list(S#s.index),
                            K =:= Key, matches(Size, N), allowed(E, {Ip, Tcp}),valid_via(E,Via)]),
    Answers = [{Source, [{?TAG_SOURCEIP, {u32, binary:decode_unsigned(ip_bytes({Ip,Tcp}), little)}}
                         | source_tags(N,Tcp,Udp,Via)]} ||
                  {Source, {Ip,Tcp,Udp,Via}, N} <- lists:sublist(Entries, min(length(Entries), Start)+1, 20)],
    case Answers of
        [] -> S;
        _ -> send(E, {search_res, S#s.id, Key, Answers}, S)
    end;
packet({search_res, Id, Key, Answers}, E, S) when length(Answers) =< 50 ->
    case {maps:take({{search, Key}, E}, S#s.pending), maps:find(Key, S#s.searches)} of
        {{{_, Id}, Rest}, {ok, #{owner := Owner, mode := {keyword,Expr,_}, word := Word}}} ->
            Files = [#{hash => edl_ed2k_kad:key(File), name => Name, size => Size} ||
                      {File, Tags} <- Answers,
                      {ok, Name, Size} <- [edl_ed2k_kad:keyword_file(Key, Tags)],
                      edl_ed2k_kad:matches(Expr,Name,Size)],
            Owner ! {ed2k_kad_files, Word, Files},
            S#s{pending = Rest};
        {{{_, Id}, Rest}, {ok, #{owner := Owner, size := N, mode := find}}} ->
            Peers = [Peer || {Source, Tags} <- Answers, Source =/= S#s.client,
                             {ok, Tcp, Size} <- [edl_ed2k_kad:direct_source(Tags)],
                             matches(N, Size), <<A,B,C,D>> <- [edl_ed2k_kad:source_ip(Tags)],
                             Peer <- [{{A,B,C,D}, Tcp}], allowed(E, Peer)],
            Owner ! {ed2k_kad_sources, edl_ed2k_kad:key(Key), Peers},
            request_callback(Answers,E,Key,N,Owner,S#s{pending = Rest});
        _ -> S
    end;
packet(_, _, S) -> S.

matches(A, B) -> A =:= 0 orelse B =:= 0 orelse A =:= B.
in_range(Key, Id, Ip) -> edl_ed2k:local(Ip) orelse edl_ed2k_kad:within_range(Id, Key).

%% ALPHA_QUERY in-flight requests, limited to the closest verified
%% contacts. Reconsider the frontier as new HELLO responses arrive.
advance(Key, S) ->
    %% Do not spend a source lookup or exhaust the frontier before a
    %% firewalled publisher has a relay address to announce.
    case {maps:get(Key,S#s.searches),publication(S)} of
        {#{mode := publish},waiting} -> S;
        {#{waiting := true} = Job,_} ->
            Active = (maps:remove(waiting,Job))#{expires := now_s()+45},
            advance_ready(Key,S#s{searches = (S#s.searches)#{Key => Active}});
        _ -> advance_ready(Key,S)
    end.

advance_ready(Key, S) ->
    #{mode := Mode, tried := Tried} = Job = maps:get(Key, S#s.searches),
    Count = case Mode of
                M when M =:= find; element(1,M) =:= keyword -> ?KADEMLIA_FIND_VALUE;
                _ -> ?KADEMLIA_STORE
            end,
    Busy = length([ok || {{{lookup, K}, _}, _} <- maps:to_list(S#s.pending), K =:= Key]),
    Closest = edl_ed2k_kad_table:closest(Key, ?KAD_K, S#s.contacts),
    Fresh = [C || C <- Closest, not maps:is_key(endpoint(C), Tried)],
    Budget = min(64 - map_size(Tried), 512 - map_size(S#s.pending)),
    Batch = lists:sublist(Fresh, max(0, min(Budget, ?KAD_ALPHA - Busy))),
    Next = lists:foldl(fun({Id, _, _, _, _} = C, Acc) ->
        request({lookup, Key}, endpoint(C), {req, Count, Key, Id}, {Id, Count}, Acc)
    end, S, Batch),
    Updated = lists:foldl(fun(C, Acc) -> Acc#{endpoint(C) => true} end, Tried, Batch),
    Next#s{searches = (S#s.searches)#{Key => Job#{tried => Updated}}}.

query(Key, E = {Ip, _}, Id, #{mode := Mode} = Job, S) ->
    case in_range(Key, Id, Ip) of
        false -> S;
        true when element(1,Mode) =:= keyword ->
            Query = case Mode of
                {keyword,all,_} -> {search_key_req,Key,0};
                {keyword,_,Filter} -> {search_key_req,Key,0,Filter}
            end,
            request({search,Key},E,Query,Id,S);
        true when element(1, Mode) =:= store ->
            {store, File} = Mode,
            send(E, {publish_key_req, Key, [File]}, S);
        true when Mode =:= find ->
            Size = maps:get(size, Job),
            request({search, Key}, E, {search_source_req, Key, 0, Size}, Id, S);
        true ->
            case publication(S) of
                waiting -> S;
                Via ->
                    Tags = source_tags(maps:get(size,Job),S#s.tcp,advertised_port(S),Via),
                    send(E,{publish_source_req,Key,S#s.client,Tags},S)
            end
    end.

lookup_response(Key,Cs,E,S) ->
    case maps:take({{lookup, Key}, E}, S#s.pending) of
        {{_, {Id, Count}}, Rest} when length(Cs) =< Count, is_map_key(Key, S#s.searches) ->
            Next = referrals(E, Cs, S#s{pending = Rest}),
            advance(Key, query(Key, E, Id, maps:get(Key, S#s.searches), Next));
        _ -> S
    end.

%% An observed-IP reply means the peer agreed to try. Only a handshake
%% on the inbound TCP listener can establish reachability.
check_listener(_,S = #s{checks = false}) -> S;
check_listener(Now,S = #s{check = {_,End,Reply}}) when Now >= End ->
    Result = case Reply of accepted -> callback_timeout; _ -> unknown end,
    S#s{result = Result,check = undefined};
check_listener(Now,S = #s{next_check = Next,check = undefined,tcp = Tcp}) when Now >= Next,Tcp>0 ->
    case [endpoint(C) || C = {_,_,_,_,V} <- S#s.contacts,V>=7] of
        [] -> S;
        Peers ->
            E = lists:nth(rand:uniform(length(Peers)),Peers),
            Flags = case edl_ed2k_obfuscation:enabled() of true -> 3; false -> 0 end,
            send(E,{firewalled2_req,Tcp,S#s.client,Flags},
                 S#s{check = {E,Now+30,waiting},next_check = Now+1800,result = checking})
    end;
check_listener(_,S) -> S.

%% Only call back a confirmed contact, and only at the TCP endpoint
%% that contact already advertised. No third-party address in the request.
answer_check(E = {Ip,_},Tcp,User,Options,S = #s{next_return = Next},Now)
  when Now >= Next,Tcp>0,User =/= <<0:128>> ->
    Match = lists:any(fun({_,_,_,P,V}=C) ->
        endpoint(C)=:=E andalso P=:=Tcp andalso V>=7
    end,S#s.contacts),
    Crypt = Options band 1 =/= 0 andalso edl_ed2k_obfuscation:enabled(),
    case Match andalso (Crypt orelse Options band 4 =:= 0) of
        false -> S;
        true ->
            Hash = edl_ed2k_kad:key(User),
            Opts = #{mode => callback,addr => {Ip,Tcp},firewall => {Hash},share => undefined,
                     target_user => case Crypt of true -> Hash; false -> undefined end,
                     my_hash => edl_ed2k_kad:key(S#s.client),my_port => S#s.tcp},
            case edl_ed2k_peer:start(Opts) of
                {ok,Pid} ->
                    send(E,{firewalled_res,ip_bytes(E)},
                         S#s{next_return = Now+30,returning = {Pid,monitor(process,Pid)}});
                _ -> S
            end
    end;
answer_check(_,_,_,_,S,_) -> S.

keyword_page(Key,Start,Expr,E,S) ->
    %% Three maximum-size filenames plus tags fit a single small UDP reply.
    Entries = lists:sort([{File, Name, N} || {{K, File}, {_, Name, N}} <-
                               maps:to_list(S#s.keywords), K =:= Key,
                               edl_ed2k_kad:matches(Expr,Name,N)]),
    case lists:sublist(Entries, min(length(Entries), Start) + 1, 3) of
        [] -> S;
        Page ->
            Answers = [{File, edl_ed2k_kad:keyword_tags(Name, N)} || {File, Name, N} <- Page],
            send(E, {search_res, S#s.id, Key, Answers}, S)
    end.


advertised_port(#s{mapped_port = P}) when P>0 -> P;
advertised_port(S) -> S#s.port.

check_udp(_,S = #s{checks = false}) -> S;
check_udp(Now,S = #s{udp_wait = {_,_,End,_}}) when Now>=End ->
    S#s{udp_wait = undefined,udp_result = callback_timeout};
check_udp(_,S = #s{probing = true,votes = {Port,_}}) ->
    case Port=:=0 andalso lists:any(fun({Kind,_}) -> Kind=:=ping end,maps:keys(S#s.pending)) of
        true -> S;
        false -> choose_helper(S#s{probing = false})
    end;
check_udp(Now,S = #s{helper = Helper,udp_job = undefined,next_udp_check = Next})
  when Now>=Next,Helper=/=[] ->
    Contacts = [endpoint(C) || C={_,_,_,_,V} <- S#s.contacts,V>=6],
    case Contacts of
        [] when Helper=:=auto -> S;
        [] when S#s.bootstrap=/=[], Now-Next<5 -> S;
        _ ->
            Peers = lists:sublist(lists:ukeysort(1,Contacts),3),
            Start = S#s{probing = true,votes = {0,#{}},mapped_port = 0,
                        next_udp_check = Now+1800,udp_result = unknown},
            lists:foldl(fun(E,A) -> request(ping,E,ping,any,A) end,Start,Peers)
    end;
check_udp(_,S) -> S.

choose_helper(S = #s{helper = [{Host,Port}]}) when is_integer(Port),Port>0,Port=<65535 ->
    {Pid,Ref} = spawn_monitor(fun() -> exit({resolved,resolve(Host)}) end),
    S#s{udp_job = {resolve,Pid,Ref,Port}};
choose_helper(S = #s{helper = auto}) ->
    %% Use a dedicated random NODEFWCHECKUDP lookup. Never pass the
    %% resulting contacts through ordinary referral processing.
    Key = crypto:strong_rand_bytes(16),
    lists:foldl(fun({Id,_,_,_,_}=C,A) ->
        request({helper,Key},endpoint(C),{req,?KADEMLIA_FIND_NODE,Key,Id},Id,A)
    end,S,edl_ed2k_kad_table:closest(Key,3,S#s.contacts));
choose_helper(S) -> S.

auto_helper({From,_}=E,Until,Cs,S = #s{helper = auto,udp_wait = undefined,udp_job = undefined}) ->
    Excluded = maps:merge(S#s.tested,maps:from_list([{Ip,true} || {Ip,_} <- maps:keys(S#s.seen)])),
    Candidates = [C || C <- Cs,allowed(E,endpoint(C))],
    case now_s()<Until andalso maps:is_key(E,S#s.seen) andalso
         edl_ed2k_kad_table:helper(S#s.id,S#s.public_ip,Excluded,From,Candidates) of
        {Ip,Port} ->
            Pending = maps:filter(fun({{helper,_},_},_) -> false; (_,_) -> true end,S#s.pending),
            Used = case map_size(S#s.tested)>=128 of true -> #{}; false -> S#s.tested end,
            udp_request(Ip,Port,S#s{tested = Used#{Ip => true},pending = Pending});
        _ -> S
    end;
auto_helper(_,_,_,S) -> S.

known_ip(Ip,S) -> lists:any(fun({I,_}) -> I=:=Ip end,maps:keys(S#s.seen)).

udp_request(Ip,Port,S) when tuple_size(Ip)=:=4 ->
    case known_ip(Ip,S) of
        true -> S;
        false ->
            K = edl_ed2k_crypt:udp_key(S#s.udp_secret,Ip),
            {External,_} = S#s.votes,
            Opts = #{mode => callback,addr => {Ip,Port},share => undefined,server => undefined,
                     firewall => {udp,{kad_udp_check,S#s.port,External,K}},
                     my_hash => edl_ed2k_kad:key(S#s.client),my_port => S#s.tcp},
            case edl_ed2k_peer:start(Opts) of
                {ok,Pid} ->
                    S#s{udp_job = {peer,Pid,monitor(process,Pid)},udp_result = checking,
                        udp_wait = {Ip,K,now_s()+30,External}};
                _ -> S
            end
    end;
udp_request(_,_,S) -> S.

udp_reply(Ip,In,Out,K,S = #s{next_udp_reply = Next},Now) when Now>=Next,In>0,K>0 ->
    Code = case known_ip(Ip,S) of true -> 1; false -> 0 end,
    Sender = edl_ed2k_crypt:udp_key(S#s.udp_secret,Ip),
    lists:foreach(fun(Port) ->
        B = edl_ed2k_kad:encode({firewall_udp,Code,Port}),
        try
            Packet = edl_ed2k_crypt:udp_wrap(K,Sender,crypto:strong_rand_bytes(3),B),
            gen_udp:send(S#s.socket,Ip,Port,Packet)
        catch _:_ -> ok end
    end,lists:usort([P || P <- [In,Out],P>0])),
    S#s{next_udp_reply = Now+30};
udp_reply(_,_,_,_,S,_) -> S.

decode_packet(Ip,Packet,#s{udp_wait = {Ip,K,End,External},port = Local}) ->
    case edl_ed2k_crypt:udp_open(K,Packet) of
        {ok,B} ->
            case edl_ed2k_kad:decode(B) of
                {ok,{firewall_udp,Code,Port}} when Port>0,Port=:=Local orelse Port=:=External ->
                    {ok,{verified_udp,Code,Port,End}};
                _ -> error
            end;
        _ -> edl_ed2k_kad:decode(Packet)
    end;
decode_packet(_,Packet,_) -> edl_ed2k_kad:decode(Packet).

%% KademliaUDPListener.cpp and ClientList.cpp. The relay keeps one
%% control socket. File data flows on a separate direct TCP connection.
buddy_status(#s{buddy = #{state := Phase}}) -> Phase;
buddy_status(#s{offer = undefined}) -> none;
buddy_status(_) -> offered.

confirmed(E,Tcp,S) ->
    lists:any(fun({_,_,_,P,_}=C) -> P=:=Tcp andalso endpoint(C)=:=E end,S#s.contacts).

buddy_tick(Now,S = #s{offer = {End,_,_,_,_}}) when Now>=End -> S#s{offer = undefined};
buddy_tick(Now,S = #s{role = request,buddy = undefined,next_buddy = At,tcp = Tcp})
  when Now>=At,Tcp>0 ->
    Key = edl_ed2k_kad:buddy_id(S#s.id),
    case edl_ed2k_kad_table:closest(Key,3,[C || C={_,_,_,P,_} <- S#s.contacts,P>0]) of
        [] -> S;
        Peers ->
            E = endpoint(lists:nth(rand:uniform(length(Peers)),Peers)),
            request(buddy,E,{find_buddy,Key,S#s.client,Tcp},Key,S#s{next_buddy = Now+30})
    end;
buddy_tick(Now,S = #s{role = request,buddy = #{state := connected,pid := P},next_ping = At})
  when Now>=At ->
    gen_server:cast(P,{buddy,self(),buddy_ping}),
    S#s{next_ping = Now+600};
buddy_tick(_,S) -> S.

connect_buddy({Ip,_}=E,B,U,Tcp,Flags,S) ->
    Crypt = Flags band 1 =/= 0 andalso edl_ed2k_obfuscation:enabled(),
    case maps:take({buddy,E},S#s.pending) of
        {{End,B},Rest} when U=/=S#s.client,U=/= <<0:128>>,Crypt orelse Flags band 4=:=0 ->
            Next = S#s{pending = Rest},
            case now_s()<End andalso confirmed(E,Tcp,S) of
                true ->
                    User = edl_ed2k_kad:key(U),
                    Opts = #{mode=>callback,addr=>{Ip,Tcp},buddy=>{self(),{request,User}},
                             share=>undefined,server=>undefined,my_port=>S#s.tcp,
                             my_hash=>edl_ed2k_kad:key(S#s.client),
                             target_user=>case Crypt of true -> User; false -> undefined end},
                    case edl_ed2k_peer:start(Opts) of
                        {ok,P} -> Next#s{buddy = #{id=>B,endpoint=>E,pid=>P,state=>dialing,
                                                   monitor=>monitor(process,P)}};
                        _ -> Next
                    end;
                false -> Next
            end;
        _ -> S
    end.

accept_hello(H,Ip,Tcp,Peer,S = #s{offer = {End,B,H,Ip,Tcp},buddy = undefined},Now) when Now<End ->
    Buddy = #{id=>B,pid=>Peer,monitor=>monitor(process,Peer),state=>connected},
    {reply,buddy,S#s{offer = undefined,buddy = Buddy}};
accept_hello(H,Ip,Tcp,_,S,Now) ->
    case maps:take({H,Ip,Tcp},S#s.callbacks) of
        {{End,Owner,Hash},Rest} when Now<End ->
            {reply,{claim,Owner,Hash},S#s{callbacks = Rest}};
        _ -> {reply,none,S}
    end.

publication(#s{role = request,buddy = #{id:=B,endpoint:=E,state:=connected}}) -> {B,E};
publication(#s{role = request}) -> waiting;
publication(_) -> direct.

source_tags(Size,Tcp,Udp,direct) -> edl_ed2k_kad:source_tags(Size,Tcp,Udp);
source_tags(Size,Tcp,Udp,{B,{_,P}=E}) ->
    edl_ed2k_kad:buddy_tags(Size,Tcp,Udp,B,{ip_bytes(E),P}).

valid_via(_,direct) -> true;
valid_via(E,{_,Via}) -> allowed(E,Via).

published_source(Tags,E) ->
    case edl_ed2k_kad:direct_source(Tags) of
        {ok,T,N} -> {ok,T,N,direct};
        _ ->
            case edl_ed2k_kad:buddy_source(Tags) of
                {ok,T,N,B,Via} -> allowed(E,Via) andalso {ok,T,N,{B,Via}};
                _ -> error
            end
    end.

request_callback(Answers,E,Key,N,Owner,S = #s{tcp = Tcp,callbacks = Pending}) when Tcp>0,map_size(Pending)<32 ->
    Candidates = [{B,Via,{edl_ed2k_kad:key(U),Ip,P}} ||
        {U,Tags} <- Answers,U=/=S#s.client,U=/= <<0:128>>,
        {ok,P,Size,B,Via} <- [edl_ed2k_kad:buddy_source(Tags)],
        matches(Size,N),allowed(E,Via),maps:is_key(Via,S#s.seen),
        <<A,C,D,F>> <- [edl_ed2k_kad:source_ip(Tags)],Ip <- [{A,C,D,F}],allowed(E,{Ip,P})],
    case Candidates of
        [{B,Via,Claim}|_] when not is_map_key(Claim,Pending) ->
            Wait = {now_s()+60,Owner,edl_ed2k_kad:key(Key)},
            send(Via,{callback_req,B,Key,Tcp},S#s{callbacks = Pending#{Claim=>Wait}});
        _ -> S
    end;
request_callback(_,_,_,_,_,S) -> S.

return_buddy(File,<<A,B,C,D>>,Tcp,S = #s{next_callback = At,returning = undefined,
               share = Share,buddy = #{endpoint := Via}},Now) when Now>=At,is_pid(Share) ->
    Addr = {{A,B,C,D},Tcp},
    case allowed(Via,Addr) of
        true ->
            %% The peer worker checks the local share before dialing.
            Opts = #{mode=>callback,addr=>Addr,share=>Share,server=>undefined,
                     required_file=>edl_ed2k_kad:key(File),my_port=>S#s.tcp,
                     upload_rate=>application:get_env(edl_engine,max_upload_rate,0)*1024,
                     my_hash=>edl_ed2k_kad:key(S#s.client)},
            case edl_ed2k_peer:start(Opts) of
                {ok,P} -> S#s{returning = {P,monitor(process,P)},next_callback = Now+30};
                _ -> S
            end;
        false -> S
    end;
return_buddy(_,_,_,S,_) -> S.
