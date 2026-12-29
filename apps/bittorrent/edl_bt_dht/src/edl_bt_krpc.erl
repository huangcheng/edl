%% KRPC: the Kademlia RPC protocol spoken over UDP by the BitTorrent DHT
%% (BEP-5). Every message is a bencoded dictionary with a transaction id
%% (`t`), a type (`y`: query `q`, response `r`, error `e`) and a payload.
%%
%% Queries carry `q` (method) and `a` (arguments); responses carry `r`;
%% errors carry `e` as `[code, message]`. Node ids are 20 bytes, compact
%% node info is 26 bytes (20-byte id + 4-byte IPv4 + 2-byte port) and
%% peers are 6 bytes (IPv4 + port). This module is a pure codec: no I/O,
%% no clock, no randomness; transactions and sockets belong to the node.
-module(edl_bt_krpc).

-export([encode/1, encode/2, decode/1, decode_ip/1]).
-export([compact_nodes/1, parse_nodes/2, compact_peer/1, parse_peer/1, distance/2, max_nodes/0]).

-type node_id() :: binary().
-type tid() :: binary().
-type query() ::
        {ping, node_id()} |
        {find_node, node_id(), Target :: node_id()} |
        {get_peers, node_id(), InfoHash :: binary()} |
        {announce_peer, node_id(), InfoHash :: binary(), Port :: pos_integer(),
         Token :: binary(), ImpliedPort :: boolean()}.
-type ipv4() :: {byte(), byte(), byte(), byte()}.
-type udp_port() :: 0..65535.
-type response() ::
        {ping, node_id()} |
        {find_node, node_id(), [{node_id(), ipv4(), udp_port()}]} |
        {get_peers, node_id(), Token :: binary(),
         [{ipv4(), udp_port()}], [{node_id(), ipv4(), udp_port()}]}.
-type message() :: {query, tid(), query()} | {response, tid(), response()} | {error, tid(), integer(), binary()}.

-define(MAX_MESSAGE, 1400).   %% UDP datagrams above the typical MTU are dropped
%% What we put in a nodes string: 50 x 26 bytes plus the usual overhead (a
%% get_peers response with an 8-byte token and a 20-byte tid) stays under
%% MAX_MESSAGE; encode/1 trims further when a long token or a values list
%% eats into the budget. The decoder takes anything that fits the datagram.
-define(MAX_NODES, 50).
-define(MAX_NODES_DECODE, (?MAX_MESSAGE div 26)).
-define(MAX_TOKEN, 64).

-spec max_nodes() -> pos_integer().
max_nodes() -> ?MAX_NODES.

%%-----------------------------------------------------------------------------
%% Encoding
%%-----------------------------------------------------------------------------

-spec encode(message()) -> binary().
encode(Msg) ->
    encode(Msg, #{}).

%% Opts: #{ip => {ipv4(), udp_port()}} — the requestor's address as we see
%% it, published in the top-level `ip` field of a response or error reply
%% (BEP-42) so the requestor can learn its external address. Every other
%% key is ignored.
-spec encode(message(), map()) -> binary().
encode({query, Tid, Query}, _Opts) ->
    {Method, Args} = encode_query(Query),
    edl_bt_bencode:encode_bin(#{<<"a">> => Args, <<"q">> => Method,
                                <<"t">> => Tid, <<"y">> => <<"q">>});
encode({response, Tid, Response}, Opts) ->
    %% nodes is the one field a response may carry in bulk: trim it until
    %% the whole message fits one datagram
    fit_message(with_ip(#{<<"r">> => encode_response(Response),
                          <<"t">> => Tid, <<"y">> => <<"r">>}, Opts));
encode({error, Tid, Code, Message}, Opts) ->
    edl_bt_bencode:encode_bin(with_ip(#{<<"e">> => [Code, Message],
                                        <<"t">> => Tid, <<"y">> => <<"e">>}, Opts)).

with_ip(Msg, #{ip := Req}) ->
    Msg#{<<"ip">> => compact_peer(Req)};
with_ip(Msg, _Opts) ->
    Msg.

fit_message(Msg) ->
    Bin = edl_bt_bencode:encode_bin(Msg),
    case byte_size(Bin) =< ?MAX_MESSAGE of
        true ->
            Bin;
        false ->
            trim_nodes(Msg)
    end.

%% Drop whole 26-byte entries from the end of the nodes string, then
%% 6-byte entries from the end of the values list: both are optional bulk
%% fields of a get_peers response. A message that is still too large
%% without them is a caller bug and raises rather than emitting an
%% undecodable datagram.
trim_nodes(#{<<"r">> := #{<<"nodes">> := Nodes} = R} = Msg) when byte_size(Nodes) >= 26 ->
    fit_message(Msg#{<<"r">> := R#{<<"nodes">> => binary:part(Nodes, 0, byte_size(Nodes) - 26)}});
trim_nodes(#{<<"r">> := #{<<"values">> := Values} = R} = Msg) when length(Values) > 1 ->
    fit_message(Msg#{<<"r">> := R#{<<"values">> => lists:droplast(Values)}});
trim_nodes(Msg) ->
    erlang:error({message_too_large, byte_size(edl_bt_bencode:encode_bin(Msg))}).

encode_query({ping, Id}) ->
    {<<"ping">>, #{<<"id">> => Id}};
encode_query({find_node, Id, Target}) ->
    {<<"find_node">>, #{<<"id">> => Id, <<"target">> => Target}};
encode_query({get_peers, Id, InfoHash}) ->
    {<<"get_peers">>, #{<<"id">> => Id, <<"info_hash">> => InfoHash}};
encode_query({announce_peer, Id, InfoHash, Port, Token, Implied}) ->
    Args = #{<<"id">> => Id, <<"info_hash">> => InfoHash,
             <<"port">> => Port, <<"token">> => Token},
    {<<"announce_peer">>, case Implied of
                               true -> Args#{<<"implied_port">> => 1};
                               false -> Args
                           end}.

encode_response({ping, Id}) ->
    #{<<"id">> => Id};
encode_response({find_node, Id, Nodes}) ->
    #{<<"id">> => Id, <<"nodes">> => compact_nodes(Nodes)};
%% A get_peers response carries `values` when peers are known and `nodes`
%% when closer nodes are known; a node with peers may still return both.
encode_response({get_peers, Id, Token, Peers, Nodes}) ->
    R = #{<<"id">> => Id, <<"token">> => Token},
    R2 = case Peers of
             [] -> R;
             _ -> R#{<<"values">> => [compact_peer(P) || P <- Peers]}
         end,
    case Nodes of
        [] -> R2;
        _ -> R2#{<<"nodes">> => compact_nodes(Nodes)}
    end.

%% Compact node info: 20-byte id, 4-byte IPv4, 2-byte port (BEP-5).
%% Compact encodings carry IPv4 only (BEP-5); IPv6 nodes use the separate
%% `nodes6` field, which this codec does not emit. A malformed entry is a
%% caller bug and raises (a bitstring comprehension would skip it silently).
-spec compact_nodes([{node_id(), ipv4(), udp_port()}]) -> binary().
compact_nodes(Nodes) ->
    iolist_to_binary([node_bin(N) || N <- Nodes]).

node_bin({Id, A, P}) when byte_size(Id) =:= 20, is_integer(P), P >= 0, P =< 65535 ->
    <<Id/binary, (ipv4(A))/binary, P:16>>.

-spec parse_nodes(binary(), non_neg_integer()) -> {ok, [{node_id(), ipv4(), udp_port()}]} | {error, term()}.
parse_nodes(Bin, Max) when byte_size(Bin) rem 26 =:= 0, byte_size(Bin) div 26 =< Max ->
    {ok, [{Id, {A, B, C, D}, Port}
          || <<Id:20/binary, A, B, C, D, Port:16>> <= Bin]};
parse_nodes(Bin, _Max) when byte_size(Bin) rem 26 =:= 0 ->
    {error, {too_many_nodes, byte_size(Bin) div 26}};
parse_nodes(Bin, _Max) ->
    {error, {bad_node_info, byte_size(Bin)}}.

-spec compact_peer({ipv4(), udp_port()}) -> binary().
compact_peer({{A, B, C, D}, Port}) when is_integer(Port), Port >= 0, Port =< 65535 ->
    <<A, B, C, D, Port:16>>.

-spec parse_peer(binary()) -> {ipv4(), udp_port()}.
parse_peer(<<A, B, C, D, Port:16>>) ->
    {{A, B, C, D}, Port}.

%% XOR distance between two 160-bit ids, as an integer (smaller is closer).
-spec distance(node_id(), node_id()) -> non_neg_integer().
distance(A, B) when byte_size(A) =:= 20, byte_size(B) =:= 20 ->
    <<X:160>> = crypto:exor(A, B),
    X.

ipv4({A, B, C, D}) -> <<A, B, C, D>>.

%%-----------------------------------------------------------------------------
%% Decoding (every field is untrusted: wrong shapes return {error, _})
%%-----------------------------------------------------------------------------

-spec decode(binary()) -> {ok, message()} | {error, term()}.
decode(Bin) when is_binary(Bin) ->
    case decode_ip(Bin) of
        {ok, Msg, _Ip} -> {ok, Msg};
        {error, Reason} -> {error, Reason}
    end;
decode(_) ->
    {error, not_a_binary}.

%% As decode/1, plus the top-level `ip` field a responder may add to a
%% response or error reply (BEP-42): our address as the responder saw it,
%% 6 bytes for IPv4. Absent, IPv6 (18 bytes) or malformed gives undefined.
-spec decode_ip(binary()) -> {ok, message(), {ipv4(), udp_port()} | undefined} | {error, term()}.
decode_ip(Bin) when byte_size(Bin) > ?MAX_MESSAGE ->
    {error, {message_too_large, byte_size(Bin)}};
decode_ip(Bin) when is_binary(Bin) ->
    case edl_bt_bencode:decode(Bin) of
        {ok, Dict, <<>>} when is_map(Dict) ->
            case {field(Dict, <<"t">>, fun tid/1), field(Dict, <<"y">>, fun kind/1)} of
                {{ok, Tid}, {ok, <<"q">>}} -> attach_ip(decode_query(Dict, Tid), Dict);
                {{ok, Tid}, {ok, <<"r">>}} -> attach_ip(decode_response(Dict, Tid), Dict);
                {{ok, Tid}, {ok, <<"e">>}} -> attach_ip(decode_error(Dict, Tid), Dict);
                _ -> {error, {bad_krpc, Dict}}
            end;
        {ok, _, _} ->
            {error, trailing_data};
        {error, Reason} ->
            {error, Reason}
    end;
decode_ip(_) ->
    {error, not_a_binary}.

attach_ip({ok, Msg}, Dict) ->
    {ok, Msg, parse_ip(maps:get(<<"ip">>, Dict, undefined))};
attach_ip({error, Reason}, _Dict) ->
    {error, Reason}.

parse_ip(<<A, B, C, D, Port:16>>) -> {{A, B, C, D}, Port};
parse_ip(_Other) -> undefined.

tid(Bin) when is_binary(Bin), byte_size(Bin) > 0, byte_size(Bin) =< 20 -> {ok, Bin};
tid(_) -> {error, bad_transaction_id}.

kind(<<"q">>) -> {ok, <<"q">>};
kind(<<"r">>) -> {ok, <<"r">>};
kind(<<"e">>) -> {ok, <<"e">>};
kind(_) -> {error, bad_message_type}.

decode_query(Dict, Tid) ->
    case {field(Dict, <<"q">>, fun method/1), field(Dict, <<"a">>, fun args/1)} of
        {{ok, Method}, {ok, Args}} -> build_query(Method, Args, Tid);
        {Err, _} when element(1, Err) =:= error -> Err;
        {_, Err} -> Err
    end.

method(<<"ping">>) -> {ok, ping};
method(<<"find_node">>) -> {ok, find_node};
method(<<"get_peers">>) -> {ok, get_peers};
method(<<"announce_peer">>) -> {ok, announce_peer};
method(_) -> {error, {unknown_method, unknown}}.

args(A) when is_map(A) -> {ok, A};
args(_) -> {error, bad_arguments}.

build_query(ping, A, Tid) ->
    case field(A, <<"id">>, fun id/1) of
        {ok, Id} -> {ok, {query, Tid, {ping, Id}}};
        Err -> Err
    end;
build_query(find_node, A, Tid) ->
    case {field(A, <<"id">>, fun id/1), field(A, <<"target">>, fun id/1)} of
        {{ok, Id}, {ok, Target}} -> {ok, {query, Tid, {find_node, Id, Target}}};
        {Err, _} when element(1, Err) =:= error -> Err;
        {_, Err} -> Err
    end;
build_query(get_peers, A, Tid) ->
    case {field(A, <<"id">>, fun id/1), field(A, <<"info_hash">>, fun id/1)} of
        {{ok, Id}, {ok, InfoHash}} -> {ok, {query, Tid, {get_peers, Id, InfoHash}}};
        {Err, _} when element(1, Err) =:= error -> Err;
        {_, Err} -> Err
    end;
build_query(announce_peer, A, Tid) ->
    case {field(A, <<"id">>, fun id/1), field(A, <<"info_hash">>, fun id/1), field(A, <<"port">>, fun port/1),
          field(A, <<"token">>, fun token/1), field(A, <<"implied_port">>, fun int_field/1, 0)} of
        {{ok, Id}, {ok, InfoHash}, {ok, Port}, {ok, Token}, {ok, Implied}} ->
            {ok, {query, Tid, {announce_peer, Id, InfoHash, Port, Token, Implied =:= 1}}};
        {{ok, _}, {ok, _}, {ok, _}, {ok, _}, Err} when element(1, Err) =:= error -> Err;
        {{ok, _}, {ok, _}, {ok, _}, Err, _} when element(1, Err) =:= error -> Err;
        {{ok, _}, {ok, _}, Err, _, _} when element(1, Err) =:= error -> Err;
        {{ok, _}, Err, _, _, _} when element(1, Err) =:= error -> Err;
        {Err, _, _, _, _} when element(1, Err) =:= error -> Err
    end.

decode_response(Dict, Tid) ->
    case field(Dict, <<"r">>, fun args/1) of
        {ok, R} when is_map(R) ->
            case field(R, <<"id">>, fun id/1) of
                {ok, Id} ->
                    %% the shape of the response tells the method apart
                    case {maps:is_key(<<"values">>, R), maps:is_key(<<"token">>, R), maps:is_key(<<"nodes">>, R)} of
                        {_, true, _} -> decode_get_peers(R, Tid, Id);
                        {false, false, true} -> decode_find_node(R, Tid, Id);
                        {false, false, false} -> {ok, {response, Tid, {ping, Id}}};
                        _ -> {error, {bad_response, R}}
                    end;
                Err ->
                    Err
            end;
        Err ->
            Err
    end.

decode_find_node(R, Tid, Id) ->
    case field(R, <<"nodes">>, fun node_list/1) of
        {ok, Nodes} -> {ok, {response, Tid, {find_node, Id, Nodes}}};
        Err -> Err
    end.

decode_get_peers(R, Tid, Id) ->
    Peers = case maps:find(<<"values">>, R) of
                {ok, Values} when is_list(Values) -> peers(Values, []);
                error -> {ok, []};
                {ok, Other} -> {error, {bad_values, Other}}
            end,
    Nodes = case maps:find(<<"nodes">>, R) of
                {ok, Bin} when is_binary(Bin) -> node_list(Bin);
                error -> {ok, []};
                {ok, BadNodes} -> {error, {bad_nodes, BadNodes}}
            end,
    case {field(R, <<"token">>, fun token/1), Peers, Nodes} of
        {{ok, Token}, {ok, P}, {ok, N}} -> {ok, {response, Tid, {get_peers, Id, Token, P, N}}};
        {{error, _} = Err, _, _} -> Err;
        {_, {error, _} = Err, _} -> Err;
        {_, _, {error, _} = Err} -> Err
    end.

decode_error(Dict, Tid) ->
    case maps:get(<<"e">>, Dict, undefined) of
        [Code, Message] when is_integer(Code), Code >= 0, Code =< 999,
                             is_binary(Message), byte_size(Message) =< 256 ->
            {ok, {error, Tid, Code, Message}};
        Other ->
            {error, {bad_error, Other}}
    end.

id(Bin) when is_binary(Bin), byte_size(Bin) =:= 20 -> {ok, Bin};
id(_) -> {error, bad_node_id}.

port(P) when is_integer(P), P >= 0, P =< 65535 -> {ok, P};
port(_) -> {error, bad_port}.

token(Bin) when is_binary(Bin), byte_size(Bin) > 0, byte_size(Bin) =< ?MAX_TOKEN -> {ok, Bin};
token(_) -> {error, bad_token}.

int_field(V) when is_integer(V) -> {ok, V};
int_field(_) -> {error, bad_integer}.

node_list(Bin) when is_binary(Bin) ->
    case parse_nodes(Bin, ?MAX_NODES_DECODE) of
        {ok, Nodes} -> {ok, Nodes};
        {error, Reason} -> {error, Reason}
    end;
node_list(_) ->
    {error, bad_nodes}.

%% `values` entries are 6 bytes (IPv4) or 18 bytes (IPv6, BEP-5); the
%% IPv6 form is well-formed but unusable until the stack speaks IPv6.
peers([], Acc) -> {ok, lists:reverse(Acc)};
peers([V | Rest], Acc) when byte_size(V) =:= 6 -> peers(Rest, [parse_peer(V) | Acc]);
peers([V | Rest], Acc) when byte_size(V) =:= 18 -> peers(Rest, Acc);
peers([V | _], _) -> {error, {bad_peer, V}}.

field(Dict, Key, Fun) ->
    case maps:get(Key, Dict, undefined) of
        undefined -> {error, {missing, Key}};
        V -> Fun(V)
    end.

field(Dict, Key, Fun, Default) ->
    case maps:get(Key, Dict, undefined) of
        undefined -> {ok, Default};
        V -> Fun(V)
    end.
