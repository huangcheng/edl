%% Control services are children of the API supervisor. The standalone
%% role opens a static peer socket only when explicitly enabled.
-module(edl_fleet).
-export([role/0,children/0,control/1,api_transport/1,address/1,tls/1]).

role() ->
    case {get_env(enabled,false),get_env(role,standalone)} of
        {Enabled,R} when is_boolean(Enabled), (R =:= standalone orelse R =:= <<"standalone">>) -> standalone;
        {true,R} when R =:= control; R =:= <<"control">> -> control;
        {true,R} when R =:= node; R =:= <<"node">> -> node;
        _ -> error(invalid_fleet_role)
    end.

children() ->
    case role() of
        standalone ->
            case get_env(enabled,false) of
                true -> edl_fleet_data:children();
                false -> []
            end;
        Role ->
            IP = application:get_env(edl_api,ip,{127,0,0,1}),
            _ = api_transport(IP),
            StateDir = unicode:characters_to_binary(application:get_env(edl_engine,state_dir,<<"./state">>)),
            Dir = get_env(tls_dir,<<"./fleet">>),
            Tls = tls(Dir),
            case Role of
                control ->
                    {Bind,Port} = address(get_env(control_listen,{{127,0,0,1},37879})),
                    true = inet:is_ip_address(Bind),
                    control(#{initial => filename:join(Dir,"initial.token"),state_dir => StateDir,bind => Bind,port => Port,tls => Tls,
                              ttl => limit(token_ttl,600,86400),max_tokens => limit(max_tokens,100,10000),
                              max_nodes => limit(max_nodes,64,512),interval => 15,timeout => 45});
                node ->
                    Member = case file:read_file(filename:join(Dir,"member.json")) of
                        {ok,Data} when byte_size(Data) =< 4096 -> json:decode(Data);
                        {error,enoent} -> #{};
                        _ -> error(invalid_member_config)
                    end,
                    Token = get_env(join_token,binary:copy(<<"0">>,64)),
                    true = edl_fleet_wire:hex(Token,64),
                    Opts = #{state_dir => StateDir,address => address(get_env(control_addr,maps:get(<<"control">>,Member,undefined))),
                             tls => Tls,name => get_env(name,maps:get(<<"name">>,Member,<<"edl">>)),labels => labels(get_env(labels,#{})),
                             capacity => limit(max_tasks_per_node,8,64),token => Token},
                    Managed = get_env(data_enabled,false),
                    DataChildren = case Managed of
                        true -> edl_fleet_data:children(maps:get(address,Opts));
                        false -> []
                    end,
                    DataChildren ++ [#{id => edl_fleet_node,start =>
                               {edl_fleet_node,start_link,[Opts#{managed => Managed}]}}]
            end
    end.

control(#{bind := Bind,port := Port,tls := TLS,max_nodes := Max} = Opts) ->
    Relay = get_env(relay_enabled,true),
    Relays = case Relay of
        true -> [#{id => edl_fleet_relay,start => {edl_fleet_relay,start_link,[]}}];
        false -> []
    end,
    Transport = #{max_connections => Max+8+length(Relays)*min(128,Max*4),num_acceptors => 4,handshake_timeout => 10000,
                  socket_opts => [{ip,Bind},{port,Port},{verify,verify_peer},{fail_if_no_peer_cert,true},
                                  {send_timeout,5000}|TLS]},
    [#{id => edl_fleet_registry,start => {edl_fleet_registry,start_link,
          [maps:with([initial,state_dir,ttl,max_nodes,max_tokens],Opts)]}},
     ranch:child_spec(edl_fleet_ctl,ranch_ssl,Transport,edl_fleet_session,maps:with([interval,timeout],Opts))|Relays].

api_transport(IP) ->
    Role = role(),
    Token = application:get_env(edl_api,auth_token,undefined),
    HasToken = (is_binary(Token) andalso byte_size(Token)>0) orelse (is_list(Token) andalso Token =/= []),
    case Role of
        control when not HasToken -> error(fleet_auth_required);
        node when IP =/= {127,0,0,1}, IP =/= {0,0,0,0,0,0,0,1} -> error(node_api_must_be_local);
        _ -> ok
    end,
    case {application:get_env(edl_api,tls_cert),application:get_env(edl_api,tls_key)} of
        {{ok,Cert},{ok,Key}} -> {tls,[{certfile,Cert},{keyfile,Key}]};
        {undefined,undefined} when Role =:= control ->
            case application:get_env(edl_api,trusted_proxy,false) andalso private(IP) of
                true -> clear;
                false -> error(fleet_tls_required)
            end;
        {undefined,undefined} -> clear;
        _ -> error(incomplete_api_tls)
    end.

private({127,_,_,_}) -> true;
private({10,_,_,_}) -> true;
private({172,B,_,_}) -> B >= 16 andalso B =< 31;
private({192,168,_,_}) -> true;
private({0,0,0,0,0,0,0,1}) -> true;
private({A,_,_,_,_,_,_,_}) -> A band 16#fe00 =:= 16#fc00;
private(_) -> false.

get_env(Key,Default) -> application:get_env(edl_fleet,Key,Default).

limit(Key,Default,Max) ->
    N = get_env(Key,Default),
    case is_integer(N) andalso N >= 1 andalso N =< Max of
        true -> N;
        false -> error({invalid_limit,Key})
    end.

address({Host,Port}) when is_integer(Port),Port >= 0,Port =< 65535 -> {Host,Port};
address(V) when is_binary(V); is_list(V) ->
    case edl_config:to_bootstrap(unicode:characters_to_list(V)) of
        [{H,P}] when is_binary(H) ->
            Host = binary_to_list(H),
            case inet:parse_address(Host) of {ok,IP} -> {IP,P}; _ -> {Host,P} end;
        [{IP,P}] -> {IP,P};
        _ -> error(invalid_control_address)
    end;
address(_) -> error(missing_control_address).

labels(B) when is_binary(B) ->
    Parts = binary:split(B,<<",">>,[global,trim_all]),
    Pairs = [{K,V} || P <- Parts,[K,V] <- [binary:split(P,<<"=">>)]],
    true = length(Parts) =:= length(Pairs),
    labels(maps:from_list(Pairs));
labels(M) when is_map(M) ->
    true = edl_fleet_wire:labels(M),
    M;
labels([]) -> #{}.

tls(Dir) ->
    [{cacertfile,filename:join(Dir,"ca.pem")},
     {certfile,filename:join(Dir,"node.pem")},
     {keyfile,filename:join(Dir,"node-key.pem")}].
