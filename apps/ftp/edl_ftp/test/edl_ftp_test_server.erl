%% Minimal RFC 959 server for edl_ftp tests: USER/PASS login, TYPE I, CWD,
%% SIZE, REST, EPSV and PASV data connections, RETR streaming the body in
%% configurable chunks, and deliberate misbehaviours (no EPSV, a truncated
%% transfer that still answers 226, a PASV reply naming another host).
%%
%% Opts: #{epsv => boolean() (default true), truncate => pos_integer()
%%         (bytes to send before closing the data connection early),
%%         bounce => boolean() (PASV reply names 10.0.0.5),
%%         chunk => pos_integer() (bytes per send, default whole body),
%%         pause => pos_integer() (ms between sends)}
-module(edl_ftp_test_server).
-export([commands/1, start/2, stop/1, url/2]).

%% Opts may pin the listening port (#{port => P}); default is any free port.
start(Data, Opts) ->
    {ok, L} = gen_tcp:listen(maps:get(port, Opts, 0), [binary, {packet, line}, {active, false},
                                  {reuseaddr, true}, {ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(L),
    Parent = self(),
    Pid = spawn(fun() ->
        Parent ! {started, self()},
        accept_loop(L, Data, Opts, self(), [])
    end),
    receive {started, Pid} -> ok after 2000 -> error(start_timeout) end,
    #{pid => Pid, port => Port, sock => L}.

%% Every control command received so far, in order.
commands(#{pid := Pid}) ->
    Pid ! {commands, self()},
    receive {commands, C} -> C after 2000 -> [] end.

stop(#{pid := Pid, sock := L}) ->
    exit(Pid, kill),
    gen_tcp:close(L),
    ok.

url(#{port := Port}, Path) ->
    iolist_to_binary(["ftp://user:secret@127.0.0.1:", integer_to_binary(Port), Path]).

accept_loop(L, Data, Opts, Server, Cmds) ->
    case gen_tcp:accept(L, 50) of
        {ok, S} ->
            _ = spawn(fun() -> session(S, Data, Opts, Server) end),
            accept_loop(L, Data, Opts, Server, Cmds);
        {error, timeout} ->
            accept_loop(L, Data, Opts, Server, drain(Cmds));
        {error, closed} ->
            ok
    end.

drain(Cmds) ->
    receive
        {cmd, Cmd} -> drain([Cmd | Cmds]);
        {commands, From} ->
            From ! {commands, lists:reverse(Cmds)},
            Cmds
    after 0 ->
        Cmds
    end.

session(S, Data, Opts, Server) ->
    ok = gen_tcp:send(S, "220 edl test FTP\r\n"),
    session_loop(S, Data, Opts, Server, 0, undefined).

session_loop(S, Data, Opts, Server, Offset, Listener) ->
    case gen_tcp:recv(S, 0, 30000) of
        {ok, Line} ->
            Cmd = string:strip(string:strip(unicode:characters_to_list(Line), right, $\n), right, $\r),
            Server ! {cmd, Cmd},
            handle(S, Cmd, Data, Opts, Server, Offset, Listener);
        {error, _} ->
            maybe_close(Listener),
            gen_tcp:close(S)
    end.

handle(S, "USER " ++ _, Data, Opts, Server, _Off, L) ->
    reply(S, "331 password required"),
    session_loop(S, Data, Opts, Server, 0, L);
handle(S, "PASS " ++ _, Data, Opts, Server, Off, L) ->
    reply(S, "230 logged in"),
    session_loop(S, Data, Opts, Server, Off, L);
handle(S, "TYPE " ++ _, Data, Opts, Server, Off, L) ->
    reply(S, "200 type set"),
    session_loop(S, Data, Opts, Server, Off, L);
handle(S, "CWD " ++ _, Data, Opts, Server, Off, L) ->
    reply(S, "250 directory changed"),
    session_loop(S, Data, Opts, Server, Off, L);
handle(S, "SIZE " ++ _, Data, Opts, Server, Off, L) ->
    reply(S, "213 " ++ integer_to_list(byte_size(Data))),
    session_loop(S, Data, Opts, Server, Off, L);
handle(S, "REST " ++ N, Data, Opts, Server, _Off, L) ->
    reply(S, "350 restart accepted"),
    session_loop(S, Data, Opts, Server, list_to_integer(string:trim(N)), L);
handle(S, "EPSV", Data, Opts, Server, Off, _L) ->
    case maps:get(epsv, Opts, true) of
        true ->
            {ok, Port, NL} = open_listener(),
            reply(S, "229 Entering Extended Passive Mode (|||" ++ integer_to_list(Port) ++ "|)"),
            session_loop(S, Data, Opts, Server, Off, NL);
        false ->
            reply(S, "502 EPSV not supported"),
            session_loop(S, Data, Opts, Server, Off, undefined)
    end;
handle(S, "PASV", Data, Opts, Server, Off, _L) ->
    {ok, Port, NL} = open_listener(),
    {P1, P2} = {Port div 256, Port rem 256},
    Addr = case maps:get(bounce, Opts, false) of
               true -> "10,0,0,5";
               false -> "127,0,0,1"
           end,
    reply(S, "227 Entering Passive Mode (" ++ Addr ++ "," ++ integer_to_list(P1) ++
              "," ++ integer_to_list(P2) ++ ")"),
    session_loop(S, Data, Opts, Server, Off, NL);
handle(S, "RETR " ++ _, Data, Opts, _Server, Off, L) when L =/= undefined ->
    reply(S, "150 opening data connection"),
    case gen_tcp:accept(L, 10000) of
        {ok, D} ->
            send_data(D, Data, Off, Opts),
            gen_tcp:close(D);
        _ ->
            ok
    end,
    maybe_close(L),
    reply(S, "226 transfer complete"),
    gen_tcp:close(S);
handle(S, "QUIT", _Data, _Opts, _Server, _Off, L) ->
    maybe_close(L),
    reply(S, "221 bye"),
    gen_tcp:close(S);
handle(S, _Other, Data, Opts, Server, Off, L) ->
    reply(S, "502 not implemented"),
    session_loop(S, Data, Opts, Server, Off, L).

send_data(D, Data, Offset, Opts) ->
    Total = byte_size(Data),
    Body = binary:part(Data, Offset, Total - Offset),
    ToSend = case maps:get(truncate, Opts, undefined) of
                 N when is_integer(N), N < byte_size(Body) -> binary:part(Body, 0, N);
                 _ -> Body
             end,
    case maps:get(chunk, Opts, undefined) of
        undefined ->
            gen_tcp:send(D, ToSend);
        Chunk ->
            Pause = maps:get(pause, Opts, 0),
            lists:foreach(fun(Part) ->
                              gen_tcp:send(D, Part),
                              case Pause > 0 of true -> timer:sleep(Pause); false -> ok end
                          end,
                          chunks(ToSend, Chunk))
    end.

chunks(Bin, N) when byte_size(Bin) =< N -> [Bin];
chunks(Bin, N) ->
    <<Part:N/binary, Rest/binary>> = Bin,
    [Part | chunks(Rest, N)].

open_listener() ->
    {ok, L} = gen_tcp:listen(0, [binary, {packet, raw}, {active, false},
                                  {reuseaddr, true}, {ip, {127, 0, 0, 1}}]),
    {ok, Port} = inet:port(L),
    {ok, Port, L}.

maybe_close(undefined) -> ok;
maybe_close(L) -> gen_tcp:close(L), ok.

reply(S, Line) ->
    gen_tcp:send(S, [Line, "\r\n"]).
