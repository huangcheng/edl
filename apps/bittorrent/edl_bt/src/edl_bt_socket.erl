%% Peer byte stream. Reads stay passive until the 68-byte BitTorrent
%% handshake has been routed to a torrent. Thereafter both transports
%% deliver one message per active-once request.
-module(edl_bt_socket).
-export([call/3,send/2,recv/3,active/1,close/1,peername/1,transfer/2]).

call(Pid,Op,Timeout) ->
    try gen_server:call(Pid,Op,Timeout)
    catch exit:_ -> {error,closed} end.

send({fleet,S,_},Data) -> ssl:send(S,Data);
send({utp,P,_},Data) -> call(P,{send,iolist_to_binary(Data)},5000);
send(S,Data) -> gen_tcp:send(S,Data).

recv({fleet,S,_},N,Timeout) -> ssl:recv(S,N,Timeout);
recv({utp,P,_},N,Timeout) -> call(P,{recv,N},Timeout);
recv(S,N,Timeout) -> gen_tcp:recv(S,N,Timeout).

active({fleet,S,_}) -> ssl:setopts(S,[{active,once}]);
active({utp,P,_}) -> gen_server:cast(P,active);
active(S) -> inet:setopts(S,[{active,once}]).

close({fleet,S,_}) -> ssl:close(S);
close({utp,P,_}) -> gen_server:cast(P,close);
close(S) -> gen_tcp:close(S).

peername({fleet,S,_}) -> ssl:peername(S);
peername({utp,_,Addr}) -> {ok,Addr};
peername(S) -> inet:peername(S).

transfer({fleet,S,_},Peer) -> ssl:controlling_process(S,Peer);
transfer({utp,P,_},Peer) -> call(P,{transfer,Peer},1000);
transfer(S,Peer) -> gen_tcp:controlling_process(S,Peer).
