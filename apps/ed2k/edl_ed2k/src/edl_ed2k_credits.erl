%% aMule ClientCredits.cpp GetScoreRatio, IS_NOTAVAILABLE branch. A
%% self-declared user hash affects scheduling only, never authorization.
%% The ledger is a dedicated disk worker. The share reads its bounded ETS
%% table directly and never waits for checkpoint I/O.
-module(edl_ed2k_credits).
-behaviour(gen_server).
-export([start_link/1,add/3,ratio/1]).
-export([init/1,handle_call/3,handle_cast/2,handle_info/2,terminate/2]).

-define(MAX,10000).
-define(U64,16#ffffffffffffffff).

start_link(Dir) -> gen_server:start_link({local,?MODULE},?MODULE,Dir,[]).

add(Id,Down,Up) when (byte_size(Id)=:=16 orelse byte_size(Id)=:=32),Id =/= <<0:128>>, is_integer(Down),is_integer(Up),
                                     Down>=0,Up>=0,Down+Up>0 ->
    case whereis(?MODULE) of
        undefined -> ok;
        P ->
            case process_info(P,message_queue_len) of
                {_,N} when N<4096 -> gen_server:cast(P,{add,Id,Down,Up});
                _ -> ok
            end
    end;
add(_,_,_) -> ok.

ratio(Id) when byte_size(Id)=:=16; byte_size(Id)=:=32 ->
    try ets:lookup(?MODULE,Id) of
        [{_,D,U}] when D>=1000000 ->
            R = case U of 0 -> 10.0; _ -> D*2.0/U end,
            max(1.0,min(10.0,min(R,math:sqrt(D/1048576+2.0))));
        _ -> 1.0
    catch error:badarg -> 1.0 end;
ratio(_) -> 1.0.

init(Dir) ->
    process_flag(trap_exit,true),
    ets:new(?MODULE,[named_table,protected,{read_concurrency,true}]),
    File = filename:join(Dir,<<"ed2k-credits.json">>),
    case load(File) of
        ok -> {ok,{File,false}};
        error ->
            %% Leave a malformed file untouched, including on shutdown.
            logger:warning("edl: invalid ed2k credits, using memory only"),
            {ok,{undefined,false}}
    end.

load(File) ->
    try
        case file:open(File,[binary,raw,read]) of
            {error,enoent} -> ok;
            {ok,F} ->
                {ok,B} = try file:read(F,1250001) after file:close(F) end,
                true = byte_size(B)=<1250000,
                Rows = json:decode(B),
                true = is_list(Rows) andalso length(Rows)=< ?MAX,
                Data = lists:map(fun([Hex,D,U])
                    when (byte_size(Hex)=:=32 orelse byte_size(Hex)=:=64),is_integer(D),D>=0,D=< ?U64,is_integer(U),U>=0,U=< ?U64 ->
                        Id = binary:decode_hex(Hex),
                        true = Id =/= <<0:128>>,
                        {Id,D,U}
                end,Rows),
                true = length(Data) =:= length(lists:ukeysort(1,Data)),
                ets:insert(?MODULE,Data),
                ok
        end
    catch _:_ -> error end.

handle_cast({add,Id,Down,Up},{File,Dirty}=S) ->
    case ets:member(?MODULE,Id) orelse ets:info(?MODULE,size)< ?MAX of
        false -> {noreply,S};
        true ->
            ets:update_counter(?MODULE,Id,[{2,Down,?U64,?U64},{3,Up,?U64,?U64}],{Id,0,0}),
            case Dirty orelse File=:=undefined of
                true -> {noreply,S};
                false -> erlang:send_after(2000,self(),flush),{noreply,{File,true}}
            end
    end;
handle_cast(_,S) -> {noreply,S}.

handle_call(_,_,S) -> {reply,error,S}.
handle_info(flush,{File,true}) ->
    case save(File) of
        ok -> {noreply,{File,false}};
        error ->
            erlang:send_after(30000,self(),flush),
            {noreply,{File,true}}
    end;
handle_info(_,S) -> {noreply,S}.

terminate(_,{File,true}) -> save(File);
terminate(_,_) -> ok.

save(File) ->
    try
        Rows = [[binary:encode_hex(Id,lowercase),D,U] || {Id,D,U} <- ets:tab2list(?MODULE)],
        Tmp = <<File/binary,".tmp">>,
        ok = filelib:ensure_dir(File),
        ok = file:write_file(Tmp,json:encode(Rows),[sync]),
        ok = file:rename(Tmp,File)
    catch _:_ ->
        logger:warning("edl: ed2k credit checkpoint failed"),
        error end.
