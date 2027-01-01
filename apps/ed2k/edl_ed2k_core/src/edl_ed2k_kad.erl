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
%%   {search_key_req, Target, StartPos}
%%   {publish_key_req, Target, [{FileId, Tags}]}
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
%% little-endian, most significant chunk first). Ip uses network order in
%% Erlang. Kad contact records serialize the host-order IPv4 integer
%% little-endian (aMule KademliaUDPListener, Process2BootstrapRequest and
%% routing replies). Source tags have their own address encoding.
%% Tags use the same encoding as the TCP wire codec
%% (edl_ed2k_wire:encode_tags/1, decode_tags/2); Kad tag lists carry a
%% one-byte count.
%%
%% Malformed datagrams return {error, Reason}; this module never crashes on
%% untrusted input.
-module(edl_ed2k_kad).

-include("edl_ed2k_kad.hrl").
-include("edl_ed2k_wire.hrl").

-export([expression/1, matches/3]).
-export([keywords/1, keyword_tags/2, keyword_file/2]).
-export([buddy_id/1,buddy_tags/5,buddy_source/1]).
-export([key/1, distance/2, source_tags/3, direct_source/1, source_ip/1]).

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
encode_message({search_key_req,Target,Start,Tree})
  when byte_size(Target)=:=16,is_integer(Start),Start>=0,Start<32768 ->
    {ok,_} = expression(Tree),
    {?KADEMLIA2_SEARCH_KEY_REQ,<<Target/binary,(Start bor 32768):16/little,Tree/binary>>};
encode_message({search_key_req, Target, Start})
  when byte_size(Target) =:= 16, is_integer(Start), Start >= 0, Start < 32768 ->
    {?KADEMLIA2_SEARCH_KEY_REQ, <<Target/binary, Start:16/little>>};
encode_message({publish_key_req, Target, Files})
  when byte_size(Target) =:= 16, is_list(Files), length(Files) > 0, length(Files) =< 65535 ->
    {?KADEMLIA2_PUBLISH_KEY_REQ,
     <<Target/binary, (length(Files)):16/little,
       (iolist_to_binary([encode_answer(A) || A <- Files]))/binary>>};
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
%% KademliaUDPListener.cpp ProcessFindBuddyRequest / Response.
encode_message({Kind,<<_:128>>=Buddy,<<_:128>>=User,Tcp})
  when (Kind=:=find_buddy orelse Kind=:=buddy_found orelse Kind=:=callback_req),
       is_integer(Tcp),Tcp>0,Tcp=<65535 ->
    Opcode = case Kind of
        find_buddy -> ?KADEMLIA_FINDBUDDY_REQ;
        buddy_found -> ?KADEMLIA_FINDBUDDY_RES;
        callback_req -> ?KADEMLIA_CALLBACK_REQ
    end,
    {Opcode,<<Buddy/binary,User/binary,Tcp:16/little>>};
encode_message({buddy_found,Buddy,User,Tcp,Opts}) when is_integer(Opts),Opts>=0,Opts<256 ->
    {Op,B} = encode_message({buddy_found,Buddy,User,Tcp}),
    {Op,<<B/binary,Opts>>};
encode_message({firewalled2_req, TcpPort, UserHash, Options})
  when TcpPort >= 0, TcpPort =< 65535, byte_size(UserHash) =:= 16,
       Options >= 0, Options =< 255 ->
    {?KADEMLIA_FIREWALLED2_REQ, <<TcpPort:16/little, UserHash:16/binary, Options:8>>};
%% KademliaUDPListener.cpp ProcessFirewalled2Request writes the
%% observed address as a uint32, unlike a contact's network-order bytes.
encode_message({firewalled_res,<<IP:32>>}) ->
    {?KADEMLIA_FIREWALLED_RES, <<IP:32/little>>};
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
    <<Address:32>> = Ip,
    <<Id:16/binary, Address:32/little, UdpPort:16/little, TcpPort:16/little, Version:8>>.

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
kademlia_message(?KADEMLIA2_SEARCH_KEY_REQ,<<Target:16/binary,Start:16/little,Tree/binary>>)
  when Start >= 32768 ->
    case expression(Tree) of
        {ok,_} -> {search_key_req,Target,Start band 32767,Tree};
        _ -> throw(bad)
    end;
kademlia_message(?KADEMLIA2_SEARCH_KEY_REQ, <<Target:16/binary, Start:16/little>>)
  when Start < 32768 ->
    {search_key_req, Target, Start};
kademlia_message(?KADEMLIA2_PUBLISH_KEY_REQ,
                 <<Target:16/binary, Count:16/little, Rest/binary>>) when Count > 0 ->
    {publish_key_req, Target, take_answers(Rest, Count, [])};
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
kademlia_message(Op,<<B:16/binary,U:16/binary,P:16/little>>)
  when P>0,(Op=:=?KADEMLIA_FINDBUDDY_REQ orelse Op=:=?KADEMLIA_FINDBUDDY_RES orelse Op=:=?KADEMLIA_CALLBACK_REQ) ->
    Kind = case Op of
        ?KADEMLIA_FINDBUDDY_REQ -> find_buddy;
        ?KADEMLIA_FINDBUDDY_RES -> buddy_found;
        ?KADEMLIA_CALLBACK_REQ -> callback_req
    end,
    {Kind,B,U,P};
kademlia_message(?KADEMLIA_FINDBUDDY_RES,<<B:16/binary,U:16/binary,P:16/little,F>>) when P>0 ->
    {buddy_found,B,U,P,F};
kademlia_message(?KADEMLIA_FIREWALLED2_REQ,
                 <<TcpPort:16/little, UserHash:16/binary, Options:8>>) ->
    {firewalled2_req, TcpPort, UserHash, Options};
kademlia_message(?KADEMLIA_FIREWALLED_RES,<<Ip:32/little>>) ->
    {firewalled_res,<<Ip:32>>};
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
%% but deliberately left unmodelled (SEARCH_NOTES_REQ,
%% PUBLISH_NOTES_REQ) and other Kad1 opcodes decode as
%% {unknown, Opcode, Payload} so the node can ignore them.
known_kad2_opcodes() ->
    [?KADEMLIA_FINDBUDDY_REQ,?KADEMLIA_FINDBUDDY_RES,?KADEMLIA_CALLBACK_REQ,
     ?KADEMLIA2_BOOTSTRAP_REQ, ?KADEMLIA2_BOOTSTRAP_RES, ?KADEMLIA2_HELLO_REQ,
     ?KADEMLIA2_HELLO_RES, ?KADEMLIA2_HELLO_RES_ACK, ?KADEMLIA2_REQ,
     ?KADEMLIA2_RES, ?KADEMLIA2_SEARCH_KEY_REQ, ?KADEMLIA2_PUBLISH_KEY_REQ,
     ?KADEMLIA2_SEARCH_SOURCE_REQ, ?KADEMLIA2_SEARCH_RES,
     ?KADEMLIA2_PUBLISH_SOURCE_REQ, ?KADEMLIA2_PUBLISH_RES,
     ?KADEMLIA2_PUBLISH_RES_ACK, ?KADEMLIA_FIREWALLED2_REQ, ?KADEMLIA_FIREWALLED_RES, ?KADEMLIA2_PING,
     ?KADEMLIA2_PONG, ?KADEMLIA2_FIREWALLUDP].

take_contacts(<<>>, 0, Acc) ->
    lists:reverse(Acc);
take_contacts(<<Id:16/binary, Address:32/little, UdpPort:16/little, TcpPort:16/little,
                Version:8, Rest/binary>>, N, Acc) when N > 0 ->
    take_contacts(Rest, N - 1, [{Id, <<Address:32>>, UdpPort, TcpPort, Version} | Acc]);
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

%% PartFile.cpp constructs CUInt128 from big-endian MD4 bytes. WriteUInt128
%% serializes each word little-endian. This transformation is its own inverse.
key(<<Hash:16/binary>>) ->
    << <<Word:32/little>> || <<Word:32>> <= Hash >>.

distance(A, B) ->
    binary:decode_unsigned(key(crypto:exor(A, B))).

%% Search.cpp StorePacket uses the complement of the node ID. The
%% string tag is the printable hash in byte-array order, unlike the
%% four little-endian words used for a Kad wire ID.
buddy_id(<<Id:128>>) -> <<(bnot Id):128>>.

buddy_tags(Size,Tcp,UDP,Id,{<<IP:32/little>>,Port}) ->
    Type = case Size>4290048000 of true -> 5; false -> 3 end,
    [{?TAG_SOURCETYPE,{u8,Type}},{?TAG_SERVERIP,{u32,IP}},{?TAG_SERVERPORT,{u16,Port}},
     {?TAG_BUDDYHASH,{str,binary:encode_hex(key(Id))}}|tl(source_tags(Size,Tcp,UDP))].

buddy_source(Tags) ->
    try
        T = uint(?TAG_SOURCETYPE,Tags),
        true = T=:=3 orelse T=:=5,
        Port = uint(?TAG_SERVERPORT,Tags),
        IP = uint(?TAG_SERVERIP,Tags),
        Tcp = uint(?TAG_SOURCEPORT,Tags),
        Size = uint(?TAG_FILESIZE,Tags),
        true = Tcp>0 andalso Tcp=<65535 andalso Port>0 andalso Port=<65535 andalso
               IP>0 andalso IP=<16#ffffffff andalso Size=<16#4000000000,
        {ok,{str,<<_:256>>=Hex}} = edl_ed2k_wire:tag(?TAG_BUDDYHASH,Tags),
        <<A,B,C,D>> = <<IP:32/little>>,
        {ok,Tcp,Size,key(binary:decode_hex(Hex)),{{A,B,C,D},Port}}
    catch _:_ -> error end.

%% Direct, reachable TCP sources only. See CSearch::StorePacket and
%% CKademliaUDPListener::Process2PublishSourceRequest in aMule.
source_tags(Size, Tcp, Udp) ->
    Type = case Size > 4290048000 of
               true -> ?SOURCETYPE_LARGE_DIRECT;
               false -> ?SOURCETYPE_DIRECT
           end,
    [{?TAG_SOURCETYPE, {u8, Type}}, {?TAG_SOURCEPORT, {u16, Tcp}},
     {?TAG_SOURCEUPORT, {u16, Udp}}, {?TAG_FILESIZE, {u64, Size}}].

direct_source(Tags) ->
    Type = uint(?TAG_SOURCETYPE, Tags),
    Port = uint(?TAG_SOURCEPORT, Tags),
    Size = uint(?TAG_FILESIZE, Tags),
    case (Type =:= ?SOURCETYPE_DIRECT orelse Type =:= ?SOURCETYPE_LARGE_DIRECT)
         andalso Port > 0 andalso Port =< 65535 andalso Size =< 16#4000000000 of
        true -> {ok, Port, Size};
        false -> error
    end.

source_ip(Tags) ->
    case uint(?TAG_SOURCEIP, Tags) of
        N when N > 0, N =< 16#FFFFFFFF -> <<N:32/little>>;
        _ -> undefined
    end.

uint(Key, Tags) ->
    case edl_ed2k_wire:tag(Key, Tags) of
        {ok, {_, N}} when is_integer(N) -> N;
        _ -> 0
    end.

%% aMule SearchManager::GetWords and KadGetKeywordHash. Minimum length
%% counts UTF-8 bytes. Use the same delimiters for publishing and lookup.
keywords(Name) when is_binary(Name), byte_size(Name) =< 255 ->
    case unicode:characters_to_binary(Name) of
        Name ->
            Words = split_words(Name),
            lists:usort([{Word, key(edl_md4:hash(Word))} ||
                            Token <- Words, byte_size(Token) >= 3,
                            Word <- [string:lowercase(Token)]]);
        _ -> []
    end;
keywords(_) -> [].

keyword_tags(Name, Size) ->
    [{?TAG_FILENAME, {str, Name}}, {?TAG_FILESIZE, {u64, Size}}, {<<16#15>>, {u32, 1}}].

%% A publisher can claim any keyword. Only index an entry under a word
%% present in its own safe filename. Do not keep arbitrary extra tags.
keyword_file(Key, Tags) ->
    Size = case edl_ed2k_wire:tag(?TAG_FILESIZE, Tags) of
               {ok, {bsob, <<N:64/little>>}} -> N;
               _ -> uint(?TAG_FILESIZE, Tags)
           end,
    case edl_ed2k_wire:tag(?TAG_FILENAME, Tags) of
        {ok, {str, Name}} when byte_size(Name) =< 255, Size > 0, Size =< 16#4000000000 ->
            case edl_path:safe_name(Name) =:= {ok, Name} andalso
                 lists:keymember(Key, 2, keywords(Name)) of
                true -> {ok, binary:copy(Name), Size};
                false -> error
            end;
        _ -> error
    end.

split_words(Name) -> string:lexemes(Name, " ()[]{}<>,._-!?:;\\/\"").

%% aMule KademliaUDPListener::CreateSearchExpressionTree. The reference
%% depth bound is 24. Limit total work too, since each term may be
%% evaluated for every indexed result before pagination.
expression(B) when is_binary(B),byte_size(B)=<1024 ->
    try
        {Expr,<<>>,_} = term(B,0,63),
        {ok,Expr}
    catch _:_ -> {error,invalid_expression} end;
expression(_) -> {error,invalid_expression}.

term(_,Depth,Budget) when Depth>=24;Budget=<0 -> throw(bad);
term(<<0,Op,Rest/binary>>,Depth,Budget) when Op=<2 ->
    {Left,B,N} = term(Rest,Depth+1,Budget-1),
    {Right,Tail,M} = term(B,Depth+1,N),
    {{bool,Op,Left,Right},Tail,M};
term(<<1,N:16/little,Text:N/binary,Rest/binary>>,_,Budget) when N>0 ->
    Words = split_words(lower(Text)),
    true = Words=/=[] andalso length(Words)=<32,
    {{contains,Words},Rest,Budget-1};
term(<<2,N:16/little,Text:N/binary,T:16/little,Tag:T/binary,Rest/binary>>,_,Budget)
  when T>0 ->
    {{tag,Tag,lower(Text)},Rest,Budget-1};
term(<<3,V:32/little,B/binary>>,_,Budget) -> numeric(V,B,Budget);
term(<<8,V:64/little,B/binary>>,_,Budget) -> numeric(V,B,Budget).

numeric(V,<<Op,N:16/little,Tag:N/binary,Rest/binary>>,Budget) when Op=<5,N>0 ->
    {{number,Tag,Op,V},Rest,Budget-1}.

lower(B) ->
    B = unicode:characters_to_binary(B),
    string:lowercase(B).

%% Entry.cpp SearchTermsMatch. Only evaluate indexed metadata. A missing
%% field does not satisfy even a not-equal comparison.
matches(all,_,_) -> true;
matches(Expr,Name,Size) -> evaluate(Expr,lower(Name),Size).

evaluate({bool,0,A,B},N,S) -> evaluate(A,N,S) andalso evaluate(B,N,S);
evaluate({bool,1,A,B},N,S) -> evaluate(A,N,S) orelse evaluate(B,N,S);
evaluate({bool,2,A,B},N,S) -> evaluate(A,N,S) andalso not evaluate(B,N,S);
evaluate({contains,Words},N,_) ->
    lists:all(fun(W) -> binary:match(N,W)=/=nomatch end,Words);
evaluate({tag,<<4>>,Ext},N,_) ->
    case filename:extension(N) of <<".",Ext/binary>> -> true; _ -> false end;
evaluate({number,?TAG_FILESIZE,Op,V},_,S) -> compare(Op,S,V);
evaluate({number,<<16#15>>,Op,V},_,_) -> compare(Op,1,V);
evaluate(_,_,_) -> false.

compare(0,A,B) -> A=:=B;
compare(1,A,B) -> A>B;
compare(2,A,B) -> A<B;
compare(3,A,B) -> A>=B;
compare(4,A,B) -> A=<B;
compare(5,A,B) -> A=/=B.
