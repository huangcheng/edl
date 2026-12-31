%% Minimal HTTP/1.1 origin for edl_http tests: answers HEAD, ranged GET
%% (206 with Content-Range) and plain GET, optionally ignoring ranges,
%% answering with an error status, holding the connection open, or sending
%% the body in delayed halves so streaming-to-disk can be observed.
%%
%% Opts: #{port => inet:port_number(), ranges => boolean(),
%%         status => pos_integer(), hold => boolean(),
%%         halves => pos_integer() (pause in ms between the two body halves)}
-module(edl_http_test_server).
-export([hits/1, set/3, start/3, stop/1, url/2]).

start(Data, ETag, Opts) ->
    {ok, LSock} = gen_tcp:listen(maps:get(port, Opts, 0),
                                 [binary, {packet, raw}, {active, false},
                                  {ip, {127, 0, 0, 1}}, {reuseaddr, true}]),
    {ok, Port} = inet:port(LSock),
    Parent = self(),
    Pid = spawn(fun() ->
        Server = self(),
        Acceptor = spawn(fun() -> accept_loop(LSock, Server) end),
        Parent ! {started, self()},
        loop(LSock, Acceptor, #{pid => Server, data => Data, etag => ETag,
                                opts => Opts, hits => []})
    end),
    receive {started, Pid} -> ok after 2000 -> error(start_timeout) end,
    #{sock => LSock, pid => Pid, port => Port}.

%% Replace the served content and validator (simulates a changed file).
set(#{pid := Pid}, Data, Opts) when is_map(Opts) ->
    Pid ! {options,Data,Opts,self()},
    receive updated -> ok after 2000 -> error(update_timeout) end;
set(#{pid := Pid}, Data, ETag) ->
    Pid ! {set, Data, ETag},
    ok.

%% Every GET served so far, in order: plain | {range, Start, End} | ...
hits(#{pid := Pid}) ->
    Pid ! {hits, self()},
    receive {hits, H} -> H after 2000 -> [] end.

stop(#{pid := Pid, sock := LSock}) ->
    exit(Pid, kill),
    gen_tcp:close(LSock),
    ok.

url(#{port := Port}, Path) ->
    iolist_to_binary(["http://127.0.0.1:", integer_to_binary(Port), Path]).

%%-----------------------------------------------------------------------------
%% Internal
%%-----------------------------------------------------------------------------

accept_loop(LSock, Server) ->
    case gen_tcp:accept(LSock) of
        {ok, Sock} ->
            Server ! {accepted, Sock},
            accept_loop(LSock, Server);
        {error, closed} ->
            ok
    end.

loop(LSock, Acceptor, State) ->
    receive
        {accepted, Sock} ->
            _ = spawn(fun() -> serve(Sock, State) end),
            loop(LSock, Acceptor, State);
        {options,Data,Opts,From} ->
            From ! updated,
            loop(LSock, Acceptor, State#{data := Data,opts := Opts});
        {set, Data, ETag} ->
            loop(LSock, Acceptor, State#{data := Data, etag := ETag});
        {hits, From} ->
            From ! {hits, lists:reverse(maps:get(hits, State))},
            loop(LSock, Acceptor, State);
        {hit, Kind} ->
            loop(LSock, Acceptor, State#{hits := [Kind | maps:get(hits, State)]});
        stop ->
            exit(Acceptor, kill),
            gen_tcp:close(LSock)
    end.

serve(Sock, #{opts := Opts} = State) ->
    ok = inet:setopts(Sock, [{packet, http_bin}]),
    case gen_tcp:recv(Sock, 0, 5000) of
        {ok, {http_request, Method, {abs_path, Path}, _V}} ->
            Headers = headers(Sock, []),
            case maps:get(hold, Opts, false) of
                true ->
                    hold(Sock);
                false ->
                    case maps:get(require_agent,Opts,false) andalso
                         proplists:get_all_values('User-Agent',Headers) =/= [<<"edl">>] of
                        true ->
                            hit(State,invalid_agent),
                            gen_tcp:send(Sock, "HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                        false -> reply(Sock, Method, Headers, State#{path => Path})
                    end,
                    gen_tcp:close(Sock)
            end;
        _ ->
            gen_tcp:close(Sock)
    end.

headers(Sock, Acc) ->
    case gen_tcp:recv(Sock, 0, 5000) of
        {ok, {http_header, _, Name, _, Value}} -> headers(Sock, [{Name, Value} | Acc]);
        {ok, http_eoh} -> Acc;
        _ -> Acc
    end.

%% `redirect => {Status, Location}` answers every request with that
%% redirect (a loop unless the client refuses), `redirect_from => Path`
%% limits it to that path; `disposition => iolist()`
%% adds a Content-Disposition header; `chunked => chunk size` frames the
%% body with Transfer-Encoding instead of Content-Length.
reply(Sock, _Method, _Headers, State) ->
    #{opts := Opts} = State,
    From = case maps:get(redirect_from, Opts, undefined) of
               undefined -> maps:get(path, State, undefined);
               F -> unicode:characters_to_binary(F)
           end,
    Redirectable = From =:= maps:get(path, State, undefined),
    case maps:get(redirect, Opts, undefined) of
        {Status, Location} when Redirectable ->
            gen_tcp:send(Sock, ["HTTP/1.1 ", integer_to_list(Status), " X\r\nLocation: ", Location,
                                "\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"]),
            hit(State, {redirect, Status});
        _ ->
            case maps:get(chunked, Opts, undefined) of
                Chunk when is_integer(Chunk), Chunk > 0, _Method =:= 'GET' ->
                    send_chunked(Sock, State, Chunk);
                _ ->
                    reply_1(Sock, _Method, _Headers, State)
            end
    end.

reply_1(Sock, 'HEAD', _, #{opts := #{head_status := Status}} = State) ->
    gen_tcp:send(Sock,["HTTP/1.1 ",integer_to_list(Status)," X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"]),
    hit(State,{head,Status});
reply_1(Sock, 'HEAD', _Headers, State) ->
    Data = maps:get(data, State),
    gen_tcp:send(Sock, head_headers(State, byte_size(Data)));
reply_1(Sock, 'GET', Headers, State) ->
    #{data := Data, opts := Opts} = State,
    Total = byte_size(Data),
    case maps:get(get_status, Opts, maps:get(status, Opts, undefined)) of
        Status when is_integer(Status) ->
            Body = <<"error">>,
            Retry = case maps:find(retry_after,Opts) of
                {ok,Delay} -> ["Retry-After: ",integer_to_list(Delay),"\r\n"];
                error -> []
            end,
            gen_tcp:send(Sock, ["HTTP/1.1 ",integer_to_list(Status)," X\r\n",Retry,
                                "Content-Length: ",integer_to_list(byte_size(Body)),
                                "\r\nConnection: close\r\n\r\n",Body]),
            hit(State, {status, Status});
        _ ->
            Range = case lists:keyfind('Range', 1, Headers) of
                        {_, R} -> R;
                        false -> undefined
                    end,
            case {Range, maps:get(ranges, Opts, true)} of
                {undefined, _} ->
                    send_body(Sock, Data, 0, Total, head_headers(State, Total), Opts),
                    hit(State, plain);
                {_Ignored, false} ->
                    %% range ignored: full body with 200
                    send_body(Sock, Data, 0, Total, head_headers(State, Total), Opts),
                    hit(State, plain);
                {RangeHdr, true} ->
                    case parse_range(RangeHdr, Total) of
                        {Start, End} when Start =< End ->
                            Len = End - Start + 1,
                            Hdrs = ["HTTP/1.1 206 Partial Content\r\n",
                                    "Content-Range: bytes ", integer_to_list(Start+maps:get(shift,Opts,0)), "-", integer_to_list(End),
                                    "/", integer_to_list(Total), "\r\n",
                                    "Content-Length: ", integer_to_list(Len), "\r\n",
                                    case maps:get(omit_tag,Opts,false) of
                                        true -> [];
                                        false -> ["ETag: ",quote(maps:get(etag, State)), "\r\n"]
                                    end,
                                    "Accept-Ranges: bytes\r\nConnection: close\r\n\r\n"],
                            send_body(Sock, Data, Start, Len, Hdrs, Opts),
                            hit(State, {range, Start, End});
                        invalid ->
                            gen_tcp:send(Sock, "HTTP/1.1 416 Range Not Satisfiable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"),
                            hit(State, range_invalid)
                    end
            end
    end.

head_headers(State, Total) ->
    Opts = maps:get(opts, State),
    Extra = case maps:get(disposition, Opts, undefined) of
                undefined -> [];
                Disp -> ["Content-Disposition: ", Disp, "\r\n"]
            end,
    Status = case maps:get(status, Opts, undefined) of
                 undefined -> "200 OK";
                 S -> integer_to_list(S) ++ " X"
             end,
    %% a chunked server knows no length and serves no ranges: the HEAD
    %% answer says the same, so the client stays in single-stream mode
    Length = case is_integer(maps:get(chunked, Opts, undefined)) of
                 true -> ["Transfer-Encoding: chunked\r\n"];
                 false -> ["Content-Length: ", integer_to_list(Total), "\r\n"]
             end,
    AcceptRanges = case {maps:get(ranges, Opts, true), is_integer(maps:get(chunked, Opts, undefined))} of
                       {true, false} -> "bytes";
                       _ -> "none"
                   end,
    ETag = case maps:get(omit_tag,Opts,false) of
        true -> [];
        false -> ["ETag: ",quote(maps:get(etag, State)),"\r\n"]
    end,
    ["HTTP/1.1 ", Status, "\r\n", Length,
     Extra,
     ETag,
     "Accept-Ranges: ", AcceptRanges, "\r\nConnection: close\r\n\r\n"].

%% No Content-Length: the size is only known once the body ends, so the
%% download runs in single-stream mode and httpc decodes the framing.
send_chunked(Sock, State, Chunk) ->
    #{data := Data, etag := ETag} = State,
    gen_tcp:send(Sock, ["HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nETag: ", quote(ETag),
                        "\r\nAccept-Ranges: none\r\nConnection: close\r\n\r\n"]),
    lists:foreach(fun(Part) ->
                          gen_tcp:send(Sock, [integer_to_list(byte_size(Part), 16), "\r\n", Part, "\r\n"])
                  end, chunks(Data, Chunk)),
    gen_tcp:send(Sock, "0\r\n\r\n"),
    hit(State, plain).

quote(E) -> [$", E, $"].

send_body(Sock, Data, Start, Len, Hdrs, Opts) ->
    Full = binary:part(Data, Start, Len),
    %% `truncate` cuts the body short (the headers still announce Len), so
    %% the client sees a body shorter than promised
    Body = case maps:get(truncate, Opts, undefined) of
               N when is_integer(N), N < byte_size(Full) -> binary:part(Full, 0, N);
               _ -> Full
           end,
    gen_tcp:send(Sock, Hdrs),
    Delay = case maps:get(delay_from, Opts, 0) =< Start of
                true -> maps:get(halves, Opts, 0);
                false -> 0
            end,
    case Delay of
        0 ->
            case maps:get(chunk, Opts, undefined) of
                undefined -> gen_tcp:send(Sock, Body);
                Chunk -> lists:foreach(fun(Part) -> gen_tcp:send(Sock, Part), timer:sleep(maps:get(pause, Opts, 0)) end, chunks(Body, Chunk))
            end;
        Pause ->
            Half = byte_size(Body) div 2,
            gen_tcp:send(Sock, binary:part(Body, 0, Half)),
            timer:sleep(Pause),
            gen_tcp:send(Sock, binary:part(Body, Half, byte_size(Body) - Half))
    end,
    ok.

chunks(Bin, N) when byte_size(Bin) =< N -> [Bin];
chunks(Bin, N) ->
    <<Part:N/binary, Rest/binary>> = Bin,
    [Part | chunks(Rest, N)].

parse_range(R, Total) ->
    Str = unicode:characters_to_list(R),
    case re:run(Str, "bytes=(\\d*)-(\\d*)", [{capture, all_but_first, list}]) of
        {match, ["", ""]} -> invalid;
        {match, [S, ""]} -> clamp_range(list_to_integer(S), Total - 1);
        {match, [S, E]} -> clamp_range(list_to_integer(S), erlang:min(list_to_integer(E), Total - 1));
        _ -> invalid
    end.

clamp_range(Start, End) when Start =< End -> {Start, End};
clamp_range(_Start, _End) -> invalid.

hit(#{pid := Pid}, Kind) ->
    Pid ! {hit, Kind}.

hold(Sock) ->
    case gen_tcp:recv(Sock, 0, 30000) of
        {error, closed} -> ok;
        _ -> hold(Sock)
    end.
