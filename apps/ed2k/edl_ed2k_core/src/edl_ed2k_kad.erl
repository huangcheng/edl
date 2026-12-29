%% eD2k Kad UDP codec: Kad2 (128-bit ids) datagram framing and the messages
%% the Kad node exchanges.
%%
%% Datagram (aMule UDP_Header_Struct):
%%   <<Protocol:8, Opcode:8, Payload/binary>>
%% Protocol is ?OP_KADEMLIAHEADER for a plain datagram, or
%% ?OP_KADEMLIAPACKEDPROT whose payload is zlib-compressed (aMule packs
%% packets above 200 bytes; PackPacket compresses the payload only, the
%% opcode stays in the header) and then decodes as Kad2.
%%
%% Messages are tuples:
%%   {bootstrap_req}
%%   {bootstrap_res, Id, TcpPort, Version, [Contact]}
%%   {hello_req, Id, TcpPort, Version, Tags}     Version must not be 0
%%   {hello_res, Id, TcpPort, Version, Tags}
%%   {hello_res_ack, Id, Tags}
%%   {req, Type, Target, Receiver}               Type 1..31 (wire masked & 0x1F)
%%   {res, Target, [Contact]}
%%   {search_source_req, Target, StartPos, FileSize}
%%   {search_res, SenderId, Key, [{AnswerId, Tags}]}
%%   {publish_source_req, FileHash, SourceId, Tags}
%%   {publish_res, FileHash, Load}
%%   {publish_res_ack}
%%   {firewalled2_req, TcpPort, UserHash, Options}
%%   ping | {pong, Port} | {firewall_udp, ErrorCode, Port}
%%   {unknown, Opcode, Payload}                  Kad1 and unmodelled opcodes
%%                                               (encode/1 carries such a
%%                                               tuple back as-is)
%% Contact :: {Id, Ip, UdpPort, TcpPort, Version}
%%
%% Id is the 16-byte wire form of a Kad id (aMule writes four 32-bit chunks
%% little-endian, most significant chunk first). Ip is the 4 wire bytes in
%% network order. Tags use the same encoding as the TCP wire codec
%% (edl_ed2k_wire:encode_tags/1, decode_tags/2); Kad tag lists carry a
%% one-byte count.
%%
%% Malformed datagrams return {error, Reason}; this module never crashes on
%% untrusted input.
-module(edl_ed2k_kad).

-include("edl_ed2k_kad.hrl").

-export([encode/1, encode_packed/1, decode/1, within_range/2]).

-export_type([contact/0]).

-type contact() :: {binary(), binary(), 0..65535, 0..65535, 0..255}.

%% --- datagrams --------------------------------------------------------------

-spec encode(term()) -> binary().
encode(Message) ->
    {Opcode, Payload} = encode_message(Message),
    datagram(?OP_KADEMLIAHEADER, Opcode, Payload).

%% Compress when that makes the datagram smaller, as aMule PackPacket does;
%% otherwise emit a plain datagram.
-spec encode_packed(term()) -> binary().
encode_packed(Message) ->
    {Opcode, Payload} = encode_message(Message),
    %% the unpacked payload must fit the same cap as a plain datagram: the
    %% receiver refuses anything larger after inflating it
    ok = check_datagram_size(Payload),
    Compressed = zlib:compress(Payload),
    case byte_size(Compressed) < byte_size(Payload) of
        true -> datagram(?OP_KADEMLIAPACKEDPROT, Opcode, Compressed);
        false -> datagram(?OP_KADEMLIAHEADER, Opcode, Payload)
    end.

check_datagram_size(Payload) ->
    Total = 2 + byte_size(Payload),
    Total =< ?ED2K_KAD_MAX_DATAGRAM
        orelse error({ed2k_kad_datagram_too_large, Total}),
    ok.

datagram(Protocol, Opcode, Payload) when Opcode >= 0, Opcode =< 255 ->
    ok = check_datagram_size(Payload),
    <<Protocol:8, Opcode:8, Payload/binary>>.

-spec decode(binary()) -> {ok, term()} | {error, term()}.
decode(<<Protocol:8, Opcode:8, Payload/binary>> = Datagram)
  when byte_size(Datagram) =< ?ED2K_KAD_MAX_DATAGRAM ->
    case Protocol of
        ?OP_KADEMLIAHEADER ->
            dispatch(Opcode, Payload);
        ?OP_KADEMLIAPACKEDPROT ->
            %% the 2 header bytes count towards the datagram cap, so the
            %% inflated payload may be at most MAX - 2 bytes
            case edl_ed2k_wire:inflate(Payload, ?ED2K_KAD_MAX_DATAGRAM - 2) of
                {ok, Plain} -> dispatch(Opcode, Plain);
                {error, too_large} -> {error, datagram_too_large};
                {error, _} -> {error, bad_compressed}
            end;
        _ ->
            {error, {unknown_protocol, Protocol}}
    end;
decode(Datagram) when byte_size(Datagram) > ?ED2K_KAD_MAX_DATAGRAM ->
    {error, datagram_too_large};
decode(_) ->
    {error, truncated}.

dispatch(Opcode, Payload) ->
    try
        {ok, kademlia_message(Opcode, Payload)}
    catch
        throw:bad -> {error, {bad_payload, Opcode}}
    end.

%% True when a node with id Id may index / answer for key Target: the top 32
%% bits of the XOR distance must be within SEARCHTOLERANCE (the LAN exception
%% is a node policy and lives there).
-spec within_range(binary(), binary()) -> boolean().
within_range(Id, Target) when byte_size(Id) =:= 16, byte_size(Target) =:= 16 ->
    <<Top:32/little, _:12/binary>> = crypto:exor(Id, Target),
    Top =< ?KAD_SEARCH_TOLERANCE.

%% --- message encoding -------------------------------------------------------

encode_message({bootstrap_req}) ->
    {?KADEMLIA2_BOOTSTRAP_REQ, <<>>};
encode_message({bootstrap_res, Id, TcpPort, Version, Contacts})
  when byte_size(Id) =:= 16, TcpPort >= 0, TcpPort =< 65535,
       Version >= 1, Version =< 255,
       is_list(Contacts), length(Contacts) =< 65535 ->
    {?KADEMLIA2_BOOTSTRAP_RES,
     <<Id:16/binary, TcpPort:16/little, Version:8, (length(Contacts)):16/little,
       (encode_contacts(Contacts))/binary>>};
encode_message({hello_req, Id, TcpPort, Version, Tags}) ->
    {?KADEMLIA2_HELLO_REQ, hello(Id, TcpPort, Version, Tags)};
encode_message({hello_res, Id, TcpPort, Version, Tags}) ->
    {?KADEMLIA2_HELLO_RES, hello(Id, TcpPort, Version, Tags)};
encode_message({hello_res_ack, Id, Tags}) when byte_size(Id) =:= 16, length(Tags) =< 255 ->
    {?KADEMLIA2_HELLO_RES_ACK,
     <<Id:16/binary, (length(Tags)):8, (edl_ed2k_wire:encode_tags(Tags))/binary>>};
encode_message({req, Type, Target, Receiver})
  when Type >= 1, Type =< 31, byte_size(Target) =:= 16, byte_size(Receiver) =:= 16 ->
    {?KADEMLIA2_REQ, <<Type:8, Target:16/binary, Receiver:16/binary>>};
encode_message({res, Target, Contacts})
  when byte_size(Target) =:= 16, is_list(Contacts), length(Contacts) =< 255 ->
    {?KADEMLIA2_RES,
     <<Target:16/binary, (length(Contacts)):8, (encode_contacts(Contacts))/binary>>};
encode_message({search_source_req, Target, StartPos, FileSize})
  when byte_size(Target) =:= 16, StartPos >= 0, StartPos =< 16#7FFF,
       FileSize >= 0, FileSize =< 16#FFFFFFFFFFFFFFFF ->
    {?KADEMLIA2_SEARCH_SOURCE_REQ, <<Target:16/binary, StartPos:16/little, FileSize:64/little>>};
encode_message({search_res, SenderId, Key, Answers})
  when byte_size(SenderId) =:= 16, byte_size(Key) =:= 16,
       is_list(Answers), length(Answers) =< 65535 ->
    {?KADEMLIA2_SEARCH_RES,
     <<SenderId:16/binary, Key:16/binary, (length(Answers)):16/little,
       (iolist_to_binary([encode_answer(A) || A <- Answers]))/binary>>};
encode_message({publish_source_req, FileHash, SourceId, Tags})
  when byte_size(FileHash) =:= 16, byte_size(SourceId) =:= 16, length(Tags) =< 255 ->
    {?KADEMLIA2_PUBLISH_SOURCE_REQ,
     <<FileHash:16/binary, SourceId:16/binary, (length(Tags)):8,
       (edl_ed2k_wire:encode_tags(Tags))/binary>>};
encode_message({publish_res, FileHash, Load})
  when byte_size(FileHash) =:= 16, Load >= 0, Load =< 255 ->
    {?KADEMLIA2_PUBLISH_RES, <<FileHash:16/binary, Load:8>>};
encode_message({publish_res_ack}) ->
    {?KADEMLIA2_PUBLISH_RES_ACK, <<>>};
encode_message({firewalled2_req, TcpPort, UserHash, Options})
  when TcpPort >= 0, TcpPort =< 65535, byte_size(UserHash) =:= 16,
       Options >= 0, Options =< 255 ->
    {?KADEMLIA_FIREWALLED2_REQ, <<TcpPort:16/little, UserHash:16/binary, Options:8>>};
encode_message(ping) ->
    {?KADEMLIA2_PING, <<>>};
encode_message({pong, Port}) when Port >= 0, Port =< 65535 ->
    {?KADEMLIA2_PONG, <<Port:16/little>>};
encode_message({firewall_udp, ErrorCode, Port})
  when ErrorCode >= 0, ErrorCode =< 255, Port >= 0, Port =< 65535 ->
    {?KADEMLIA2_FIREWALLUDP, <<ErrorCode:8, Port:16/little>>};
encode_message({unknown, Opcode, Payload})
  when Opcode >= 0, Opcode =< 255, is_binary(Payload) ->
    {Opcode, Payload}.

hello(Id, TcpPort, Version, Tags)
  when byte_size(Id) =:= 16, TcpPort >= 0, TcpPort =< 65535,
       Version >= 1, Version =< 255, length(Tags) =< 255 ->
    <<Id:16/binary, TcpPort:16/little, Version:8, (length(Tags)):8,
      (edl_ed2k_wire:encode_tags(Tags))/binary>>.

encode_contact({Id, Ip, UdpPort, TcpPort, Version})
  when byte_size(Id) =:= 16, byte_size(Ip) =:= 4,
       UdpPort >= 0, UdpPort =< 65535, TcpPort >= 0, TcpPort =< 65535,
       Version >= 0, Version =< 255 ->
    <<Id:16/binary, Ip:4/binary, UdpPort:16/little, TcpPort:16/little, Version:8>>.

encode_contacts(Contacts) ->
    iolist_to_binary([encode_contact(C) || C <- Contacts]).

encode_answer({AnswerId, Tags}) when byte_size(AnswerId) =:= 16, length(Tags) =< 255 ->
    <<AnswerId:16/binary, (length(Tags)):8, (edl_ed2k_wire:encode_tags(Tags))/binary>>.

%% --- message decoding -------------------------------------------------------

kademlia_message(?KADEMLIA2_BOOTSTRAP_REQ, <<>>) ->
    {bootstrap_req};
kademlia_message(?KADEMLIA2_BOOTSTRAP_RES,
                 <<Id:16/binary, TcpPort:16/little, Version:8, Count:16/little,
                   Rest/binary>>) when Version =/= 0 ->
    {bootstrap_res, Id, TcpPort, Version, take_contacts(Rest, Count, [])};
kademlia_message(?KADEMLIA2_HELLO_REQ,
                 <<Id:16/binary, TcpPort:16/little, Version:8, TagCount:8,
                   TagBin/binary>>) when Version =/= 0 ->
    {hello_req, Id, TcpPort, Version, tags_all(TagBin, TagCount)};
kademlia_message(?KADEMLIA2_HELLO_RES,
                 <<Id:16/binary, TcpPort:16/little, Version:8, TagCount:8,
                   TagBin/binary>>) when Version =/= 0 ->
    {hello_res, Id, TcpPort, Version, tags_all(TagBin, TagCount)};
kademlia_message(?KADEMLIA2_HELLO_RES_ACK, <<Id:16/binary, TagCount:8, TagBin/binary>>) ->
    {hello_res_ack, Id, tags_all(TagBin, TagCount)};
kademlia_message(?KADEMLIA2_REQ, <<RawType:8, Target:16/binary, Receiver:16/binary>>) ->
    Type = RawType band 16#1F,
    Type =/= 0 orelse throw(bad),
    {req, Type, Target, Receiver};
kademlia_message(?KADEMLIA2_RES, <<Target:16/binary, Count:8, Rest/binary>>) ->
    Contacts = take_contacts(Rest, Count, []),
    {res, Target, Contacts};
kademlia_message(?KADEMLIA2_SEARCH_SOURCE_REQ,
                 <<Target:16/binary, StartPos:16/little, FileSize:64/little>>) ->
    {search_source_req, Target, StartPos band 16#7FFF, FileSize};
kademlia_message(?KADEMLIA2_SEARCH_RES,
                 <<SenderId:16/binary, Key:16/binary, Count:16/little, Rest/binary>>) ->
    {search_res, SenderId, Key, take_answers(Rest, Count, [])};
kademlia_message(?KADEMLIA2_PUBLISH_SOURCE_REQ,
                 <<FileHash:16/binary, SourceId:16/binary, TagCount:8, TagBin/binary>>) ->
    {publish_source_req, FileHash, SourceId, tags_all(TagBin, TagCount)};
kademlia_message(?KADEMLIA2_PUBLISH_RES, <<FileHash:16/binary, Load:8, _/binary>>) ->
    {publish_res, FileHash, Load};
kademlia_message(?KADEMLIA2_PUBLISH_RES_ACK, _) ->
    {publish_res_ack};
kademlia_message(?KADEMLIA_FIREWALLED2_REQ,
                 <<TcpPort:16/little, UserHash:16/binary, Options:8>>) ->
    {firewalled2_req, TcpPort, UserHash, Options};
kademlia_message(?KADEMLIA2_PING, <<>>) ->
    ping;
kademlia_message(?KADEMLIA2_PONG, <<Port:16/little, _/binary>>) ->
    {pong, Port};
kademlia_message(?KADEMLIA2_FIREWALLUDP, <<ErrorCode:8, Port:16/little, _/binary>>) ->
    {firewall_udp, ErrorCode, Port};
kademlia_message(Opcode, Payload) ->
    case lists:member(Opcode, known_kad2_opcodes()) of
        true -> throw(bad);
        false -> {unknown, Opcode, Payload}
    end.

%% Opcodes this codec models. A known opcode whose payload does not fit is
%% an error, not an unknown message. The Kad2 opcodes declared in the header
%% but deliberately left unmodelled (SEARCH_KEY_REQ, SEARCH_NOTES_REQ,
%% PUBLISH_KEY_REQ, PUBLISH_NOTES_REQ) and every Kad1 opcode decode as
%% {unknown, Opcode, Payload} so the node can ignore them.
known_kad2_opcodes() ->
    [?KADEMLIA2_BOOTSTRAP_REQ, ?KADEMLIA2_BOOTSTRAP_RES, ?KADEMLIA2_HELLO_REQ,
     ?KADEMLIA2_HELLO_RES, ?KADEMLIA2_HELLO_RES_ACK, ?KADEMLIA2_REQ,
     ?KADEMLIA2_RES, ?KADEMLIA2_SEARCH_SOURCE_REQ, ?KADEMLIA2_SEARCH_RES,
     ?KADEMLIA2_PUBLISH_SOURCE_REQ, ?KADEMLIA2_PUBLISH_RES,
     ?KADEMLIA2_PUBLISH_RES_ACK, ?KADEMLIA_FIREWALLED2_REQ, ?KADEMLIA2_PING,
     ?KADEMLIA2_PONG, ?KADEMLIA2_FIREWALLUDP].

take_contacts(<<>>, 0, Acc) ->
    lists:reverse(Acc);
take_contacts(<<Id:16/binary, Ip:4/binary, UdpPort:16/little, TcpPort:16/little,
                Version:8, Rest/binary>>, N, Acc) when N > 0 ->
    take_contacts(Rest, N - 1, [{Id, Ip, UdpPort, TcpPort, Version} | Acc]);
take_contacts(_, _, _) ->
    throw(bad).

take_answers(<<>>, 0, Acc) ->
    lists:reverse(Acc);
take_answers(<<AnswerId:16/binary, TagCount:8, TagBin/binary>>, N, Acc) when N > 0 ->
    {Tags, Rest} = tags_rest(TagBin, TagCount),
    take_answers(Rest, N - 1, [{AnswerId, Tags} | Acc]);
take_answers(_, _, _) ->
    throw(bad).

tags_rest(Bin, Count) ->
    case edl_ed2k_wire:decode_tags(Bin, Count) of
        {ok, Tags, Rest} -> {Tags, Rest};
        {error, bad_tag} -> throw(bad)
    end.

tags_all(Bin, Count) ->
    case tags_rest(Bin, Count) of
        {Tags, <<>>} -> Tags;
        _ -> throw(bad)
    end.
