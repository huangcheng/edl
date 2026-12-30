%% Release extension. No secrets or local paths in command output.
%% Invoke OpenSSL directly, without constructing a shell command.
-module(edl_fleet_cli).
-export([main/0,run/1,pairing_enabled/0,pair/1]).
-include_lib("public_key/include/public_key.hrl").

main() ->
    case run(init:get_plain_arguments()) of
        {ok,{identity,Pin}} ->
            io:format("<host>:37880@~s~n",[Pin]),halt(0);
        ok -> io:put_chars("Fleet configuration saved.\n"), halt(0);
        {error,no_openssl} -> io:put_chars("OpenSSL is required to issue fleet certificates.\n"),halt(1);
        {error,exists} -> io:put_chars("Destination exists. Choose a new directory.\n"),halt(1);
        _ -> io:put_chars("Fleet operation failed. Check the arguments, permissions and control settings.\n"),halt(1)
    end.

run([Action|Args]) ->
    try
        {ok,_} = application:ensure_all_started(ssl),
        _ = application:load(edl_fleet),
        O = options(Args,#{}),
        Dir = filename:absname(maps:get("--dir",O,os:getenv("EDL_FLEET_TLS_DIR","fleet"))),
        case Action of
            "identity" ->
                State = unicode:characters_to_binary(maps:get("--state",O,os:getenv("EDL_STATE_DIR","state"))),
                Id = edl_fleet_node:identity(State,<<"static">>),
                Tool = openssl(),
                ok = fresh(Dir,fun(D) -> static_identity(Tool,D,Id) end),
                {Id,Pin} = edl_fleet_tls:identity(Dir,State),
                {ok,{identity,Pin}};
            "init" ->
                Tool = openssl(),
                Host = maps:get("--host",O,"localhost"),
                true = valid_name(Host),
                fresh(Dir,fun(D) -> init_ca(Tool,D,Host) end);
            "issue" ->
                Tool = openssl(),
                Name = maps:get("--name",O),
                true = valid_name(Name),
                Dest = filename:join(Dir,"bundle-" ++ Name),
                fresh(Dest,fun(D) -> issue(Tool,Dir,D,Name,"clientAuth,serverAuth",["subjectAltName=DNS:fleet-data.invalid\n"]) end);
            "join" -> join(Dir,O)
        end
    catch throw:E -> {error,E}; _:_ -> {error,failed} end;
run(_) -> {error,usage}.

options([],O) -> O;
options([K,V|Rest],O) when K =:= "--dir"; K =:= "--host"; K =:= "--name";
                              K =:= "--control"; K =:= "--state"; K =:= "--token" ->
    false = maps:is_key(K,O),
    options(Rest,O#{K => V}).

valid_name(Name) ->
    re:run(Name,"^[A-Za-z0-9][A-Za-z0-9.-]{0,62}$",[{capture,none}]) =:= match.

%% The authenticated controller handler runs in a request process. Never
%% forward a worker-supplied subject or X.509 extensions to the signer.
pairing_enabled() ->
    try
        {ok,Address} = application:get_env(edl_fleet,pairing_address),
        {_,P} = edl_fleet:address(Address),
        Dir = application:get_env(edl_fleet,tls_dir,<<"./fleet">>),
        P > 0 andalso filelib:is_regular(filename:join(Dir,"ca-key.pem"))
            andalso os:find_executable("openssl") =/= false
    catch _:_ -> false end.

pair(M) ->
    case pairing_enabled() of
        false -> {error,fleet_disabled};
        true ->
            case pairing_key(M) of
                {ok,Name,Pem} ->
                    try sign_worker(Name,Pem)
                    catch _:_ -> {error,node_unavailable} end;
                error -> {error,invalid_request}
            end
    end.

pairing_key(#{<<"name">> := Name,<<"public_key">> := Data} = M)
        when map_size(M) =:= 2,is_binary(Name),is_binary(Data),byte_size(Data) =< 400 ->
    try
        true = valid_name(Name) andalso binary:match(Name,<<"\n">>) =:= nomatch,
        Key = #'RSAPublicKey'{modulus = N,publicExponent = 65537} =
            public_key:der_decode('RSAPublicKey',base64:decode(Data)),
        true = N >= (1 bsl 2047) andalso N < (1 bsl 2048) andalso N rem 2 =:= 1,
        Pem = public_key:pem_encode([public_key:pem_entry_encode('SubjectPublicKeyInfo',Key)]),
        {ok,Name,Pem}
    catch _:_ -> error end;
pairing_key(_) -> error.

sign_worker(Name,Pem) ->
    {ok,Address} = application:get_env(edl_fleet,pairing_address),
    Dir = filename:absname(application:get_env(edl_fleet,tls_dir,<<"./fleet">>)),
    State = application:get_env(edl_engine,state_dir,<<"./state">>),
    Serial = binary:encode_hex(crypto:strong_rand_bytes(16)),
    Work = filename:join(State,<<"pair-",Serial/binary>>),
    ok = file:make_dir(Work),
    try
        ok = file:change_mode(Work,8#700),
        ok = file:write_file(filename:join(Work,"public.pem"),Pem,[exclusive]),
        Ext = <<"basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\n"
                "extendedKeyUsage=clientAuth,serverAuth\nsubjectAltName=DNS:fleet-data.invalid\n">>,
        ok = file:write_file(filename:join(Work,"leaf.cnf"),Ext,[exclusive]),
        CA = filename:join(Dir,"ca.pem"),
        ok = invoke(openssl(),Work,["x509","-new","-force_pubkey","public.pem",
                    "-subj","/CN=edl-worker","-days","365","-sha256",
                    "-CA",CA,"-CAkey",filename:join(Dir,"ca-key.pem"),
                    "-set_serial","0x" ++ binary_to_list(Serial),
                    "-extfile","leaf.cnf","-out","node.pem"]),
        {ok,Cert} = file:read_file(filename:join(Work,"node.pem")),
        {ok,Authority} = file:read_file(CA),
        [{'Certificate',Der,_}] = public_key:pem_decode(Cert),
        Pin = binary:encode_hex(crypto:hash(sha256,Der),lowercase),
        case edl_fleet_registry:call({mint,{Pin,Name}}) of
            {ok,#{token := Token}} ->
                {ok,#{name => Name,control => Address,ca => Authority,certificate => Cert,token => Token}};
            Error -> Error
        end
    after file:del_dir_r(Work) end.

openssl() ->
    case os:find_executable("openssl") of false -> throw(no_openssl); P -> P end.

fresh(Dir,Fun) ->
    case file:make_dir(Dir) of
        ok ->
            try
                ok = file:change_mode(Dir,8#700),
                ok = Fun(Dir)
            catch _:_ ->
                file:del_dir_r(Dir),
                throw(generation_failed)
            end;
        {error,eexist} -> throw(exists);
        _ -> throw(cannot_create)
    end.

init_ca(Tool,Dir,Host) ->
    Conf = "[req]\nprompt=no\ndistinguished_name=dn\nx509_extensions=ca\n"
           "[dn]\nCN=edl control authority\n[ca]\nbasicConstraints=critical,CA:TRUE,pathlen:0\n"
           "keyUsage=critical,keyCertSign,cRLSign\nsubjectKeyIdentifier=hash\n",
    ok = file:write_file(filename:join(Dir,"ca.cnf"),Conf,[exclusive]),
    ok = invoke(Tool,Dir,["req","-new","-x509","-newkey","rsa:3072","-nodes","-sha256",
                          "-days","3650","-config","ca.cnf","-keyout","ca-key.pem","-out","ca.pem"]),
    ok = file:change_mode(filename:join(Dir,"ca-key.pem"),8#600),
    Kind = case inet:parse_address(Host) of {ok,_} -> "IP:"; _ -> "DNS:" end,
    ok = issue(Tool,Dir,Dir,"edl-control","serverAuth",["subjectAltName=",Kind,Host,"\n"]),
    TokenFile = filename:join(Dir,"initial.token"),
    ok = file:write_file(TokenFile,binary:encode_hex(crypto:strong_rand_bytes(32),lowercase),[exclusive,sync]),
    file:change_mode(TokenFile,8#600).

issue(Tool,CA,Dest,Name,Usage,Extra) ->
    Ext = ["basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\n",
           "extendedKeyUsage=",Usage,"\n",Extra],
    ok = file:write_file(filename:join(Dest,"leaf.cnf"),Ext,[exclusive]),
    ok = invoke(Tool,Dest,["req","-new","-newkey","rsa:2048","-nodes","-sha256",
                           "-subj","/CN="++Name,"-keyout","node-key.pem","-out","request.csr"]),
    ok = file:change_mode(filename:join(Dest,"node-key.pem"),8#600),
    Serial = "0x" ++ binary_to_list(binary:encode_hex(crypto:strong_rand_bytes(16))),
    ok = invoke(Tool,Dest,["x509","-req","-in","request.csr","-days","365","-sha256",
                           "-CA",filename:join(CA,"ca.pem"),"-CAkey",filename:join(CA,"ca-key.pem"),
                           "-set_serial",Serial,"-extfile","leaf.cnf","-out","node.pem"]),
    ok = file:delete(filename:join(Dest,"request.csr")),
    ok = file:delete(filename:join(Dest,"leaf.cnf")),
    case CA =:= Dest of
        true -> ok;
        false ->
            {ok,_} = file:copy(filename:join(CA,"ca.pem"),filename:join(Dest,"ca.pem")),
            ok
    end.

invoke(Tool,Dir,Args) ->
    Port = open_port({spawn_executable,Tool},[{args,Args},{cd,Dir},binary,stderr_to_stdout,exit_status]),
    finish(Port).

finish(Port) ->
    receive
        {Port,{data,_}} -> finish(Port);
        {Port,{exit_status,0}} -> ok;
        {Port,{exit_status,_}} -> throw(generation_failed)
    after 60000 -> port_close(Port),throw(timeout) end.

join(Dir,O) ->
    Address = maps:get("--control",O),
    Token = list_to_binary(maps:get("--token",O,os:getenv("EDL_FLEET_JOIN_TOKEN",""))),
    true = edl_fleet_wire:hex(Token,64),
    Name = maps:get("--name",O,os:getenv("EDL_FLEET_NAME","edl")),
    true = valid_name(Name),
    State = unicode:characters_to_binary(os:getenv("EDL_STATE_DIR","state")),
    Id = edl_fleet_node:identity(State,list_to_binary(Name)),
    Target = edl_fleet:address(Address),
    Opts = #{name => list_to_binary(Name),labels => #{},capacity => 8,token => Token,
             tls => edl_fleet:tls(Dir),address => Target},
    ok = edl_fleet_node:join(Opts,Id),
    Config = #{<<"control">> => list_to_binary(Address),<<"name">> => list_to_binary(Name)},
    file:write_file(filename:join(Dir,"member.json"),json:encode(Config),[sync]).

static_identity(Tool,Dir,Id) ->
    Conf = ["[req]\nprompt=no\ndistinguished_name=dn\nx509_extensions=leaf\n",
            "[dn]\nCN=edl static peer\n[leaf]\nbasicConstraints=critical,CA:FALSE\n",
            "keyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\n",
            "subjectAltName=DNS:",Id,"\n"],
    File = filename:join(Dir,"leaf.cnf"),
    ok = file:write_file(File,Conf,[exclusive]),
    ok = invoke(Tool,Dir,["req","-new","-x509","-newkey","rsa:2048","-nodes",
                          "-days","365","-config","leaf.cnf","-sha256",
                          "-keyout","node.key","-out","node.crt"]),
    ok = file:change_mode(filename:join(Dir,"node.key"),8#600),
    file:delete(File).
