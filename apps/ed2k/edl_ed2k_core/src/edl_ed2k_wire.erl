%% eD2k TCP wire codec: framing, tags and the server/client messages the
%% edl eD2k client exchanges.
%%
%% Frame layout (aMule Packet.cpp, Header_Struct):
%%   <<Protocol:8, Len:32/little, Opcode:8, Payload/binary>>
%% where Len = byte_size(Payload) + 1 (the opcode is inside the length).
%% Protocol is ?OP_EDONKEYHEADER for eDonkey-namespace messages,
%% ?OP_EMULEPROT for eMule-namespace messages, or ?OP_PACKEDPROT whose
%% payload is zlib-compressed and decodes into the eMule namespace. The
%% opcode is never compressed: aMule CPacket::PackPacket compresses only
%% the payload buffer and UnPackPacket restores the eMule namespace.
%%
%% Messages are tuples. encode/1 accepts every modelled term decode_server/2
%% and decode_client/3 return; those decoders return {unknown, Opcode, Payload}
%% for opcodes this codec does not model so callers can ignore them without
%% failing the connection. {unknown, Opcode, Payload} is decode-only: it
%% carries no protocol or direction, so it cannot be re-encoded here.
%%
%% Tag names are binaries: a one-byte name is a CT_*/ET_*/TAG_* id, longer
%% names are strings. Tag values are tagged tuples: {str, Bin}, {u32, N},
%% {u16, N}, {u8, N}, {u64, N}, {float32, <<4 bytes>>}, {hash16, <<16>>},
%% {bsob, Bin}, {blob, Bin}. Unnamed short strings (types 0x11..0x20) decode
%% as {<<>>, {str, Bin}} and re-encode to the same type.
%%
%% Addresses: IPv4 addresses travel as the 4 wire bytes in network order
%% (aMule's WriteUInt32 of its network-order IP value); they are represented
%% as 4-byte binaries so the octet order can never be confused (server_list,
%% callback_requested, hello_answer server tail, change_client_id). Ports
%% and sizes are little-endian integers. The 32-bit ids that are not typed as
%% an address (the source ids in found_sources, a client id) are opaque
%% little-endian values; for a HighID source the four bytes are the peer's
%% IPv4 address in network order.
%%
%% A zlib stream inside a packed frame is inflated with a hard ?ED2K_MAX_FRAME
%% budget (aMule's default cap is 50000; the design doc's 1 MiB wins).
-module(edl_ed2k_wire).

-include("edl_ed2k_wire.hrl").

-export([encode/1, encode_packed/1, decode_frame/1, frame_size/1,
         decode_server/2, decode_server_full/2, decode_client/3,
         encode_tags/1, decode_tags/2, tag/2, client/1,
         inflate/2]).

-export_type([frame/0, tag/0, tag_value/0]).

-type protocol() :: edonkey | emule.
-type tag_name() :: byte() | binary().
-type tag_value() :: {str, binary()} | {u32, non_neg_integer()} | {u16, non_neg_integer()}
                   | {u8, non_neg_integer()} | {u64, non_neg_integer()}
                   | {float32, binary()} | {hash16, binary()} | {bsob, binary()}
                   | {blob, binary()}.
-type tag() :: {tag_name(), tag_value()}.
-type frame() :: #{protocol := protocol(), opcode := byte(), payload := binary(),
                   packed := boolean()}.

%% --- frames -----------------------------------------------------------------

-spec frame_size(binary()) -> {ok, pos_integer()} | more | {error, term()}.
frame_size(<<_Protocol:8, Len:32/little, _/binary>>) ->
    case check_len(Len) of
        {ok, Len} -> {ok, Len + 5};
        {error, _} = E -> E
    end;
frame_size(_) ->
    more.

-spec decode_frame(binary()) -> {ok, frame(), binary()} | more | {error, term()}.
decode_frame(<<Protocol:8, Len:32/little, Body/binary>>) ->
    case check_len(Len) of
        {error, _} = E ->
            E;
        {ok, Len} ->
            case Body of
                <<Opcode:8, Payload:(Len - 1)/binary, Rest/binary>> ->
                    decode_proto(Protocol, Opcode, Payload, Rest);
                _ ->
                    more
            end
    end;
decode_frame(_) ->
    more.

check_len(Len) when Len < 1 -> {error, bad_length};
check_len(Len) when Len >= 16#7ffffff0 -> {error, bad_length};
check_len(Len) when Len - 1 > ?ED2K_MAX_FRAME -> {error, frame_too_large};
check_len(Len) -> {ok, Len}.

decode_proto(?OP_EDONKEYHEADER, Opcode, Payload, Rest) ->
    {ok, frame(edonkey, Opcode, Payload, false), Rest};
decode_proto(?OP_EMULEPROT, Opcode, Payload, Rest) ->
    {ok, frame(emule, Opcode, Payload, false), Rest};
decode_proto(?OP_PACKEDPROT, Opcode, Compressed, Rest) ->
    case inflate(Compressed, ?ED2K_MAX_FRAME) of
        {ok, Payload} -> {ok, frame(emule, Opcode, Payload, true), Rest};
        {error, too_large} -> {error, frame_too_large};
        {error, _} = E -> E
    end;
decode_proto(Protocol, _Opcode, _Payload, _Rest) ->
    {error, {unknown_protocol, Protocol}}.

frame(Protocol, Opcode, Payload, Packed) ->
    #{protocol => Protocol, opcode => Opcode, payload => Payload, packed => Packed}.

%% Inflate a zlib stream, refusing output above Budget bytes before it is
%% kept in memory as a whole (a compressed bomb cannot exceed the budget).
%% Also used by edl_ed2k_kad for packed datagrams.
%%
%% safeInflate stops producing output once the budget is passed but, unlike
%% uncompress/1, does not report a truncated stream as an error. The bounded
%% pass therefore runs first (it rejects bombs), and the accepted bytes then
%% go through uncompress/1 for the strict stream check; its output cannot
%% exceed the budget the first pass measured.
-spec inflate(binary(), non_neg_integer()) ->
    {ok, binary()} | {error, bad_compressed | too_large}.
inflate(Compressed, Budget) ->
    case inflate_bounded(Compressed, Budget) of
        {ok, Bin} ->
            try zlib:uncompress(Compressed) of
                Bin -> {ok, Bin};
                _ -> {error, bad_compressed}
            catch
                error:_ -> {error, bad_compressed}
            end;
        {error, _} = E ->
            E
    end.

inflate_bounded(Compressed, Budget) ->
    Z = zlib:open(),
    try
        ok = zlib:inflateInit(Z),
        case safe_inflate(Z, Compressed) of
            {error, _} = E -> E;
            Res -> inflate_loop(Z, Res, Budget, [])
        end
    catch
        error:_ -> {error, bad_compressed}
    after
        zlib:close(Z)
    end.

inflate_loop(_Z, {error, _} = E, _Budget, _Acc) ->
    E;
inflate_loop(Z, {continue, Out}, Budget, Acc) ->
    Acc1 = [Acc, Out],
    case iolist_size(Acc1) > Budget of
        true ->
            {error, too_large};
        false ->
            case safe_inflate(Z, []) of
                {error, _} = E ->
                    E;
                {continue, Out2} ->
                    case iolist_size(Out2) of
                        %% no progress on empty input: the stream is truncated
                        0 -> {error, bad_compressed};
                        _ -> inflate_loop(Z, {continue, Out2}, Budget, Acc1)
                    end;
                {finished, Out2} ->
                    inflate_done([Acc1, Out2], Budget)
            end
    end;
inflate_loop(_Z, {finished, Out}, Budget, Acc) ->
    inflate_done([Acc, Out], Budget).

safe_inflate(Z, Data) ->
    try
        zlib:safeInflate(Z, Data)
    catch
        error:_ -> {error, bad_compressed}
    end.

inflate_done(IoData, Budget) ->
    Bin = iolist_to_binary(IoData),
    case byte_size(Bin) > Budget of
        true -> {error, too_large};
        false -> {ok, Bin}
    end.

-spec encode(term()) -> binary().
encode(Term) ->
    {Protocol, Opcode, Payload} = encode_message(Term),
    make_frame(Protocol, Opcode, Payload).

%% Compress the payload if that makes the frame smaller (as aMule PackPacket
%% does); otherwise emit a normal frame. Only eMule-namespace messages may be
%% packed because the receiver restores every packed frame to that namespace.
-spec encode_packed(term()) -> binary().
encode_packed(Term) ->
    case encode_message(Term) of
        {emule, Opcode, Payload} ->
            %% the unpacked payload must fit the same cap as a plain frame:
            %% the receiver refuses anything larger after inflating it
            check_payload_size(Payload),
            Compressed = zlib:compress(Payload),
            case byte_size(Compressed) < byte_size(Payload) of
                true ->
                    <<?OP_PACKEDPROT, (byte_size(Compressed) + 1):32/little,
                      Opcode:8, Compressed/binary>>;
                false ->
                    make_frame(emule, Opcode, Payload)
            end;
        {edonkey, _, _} ->
            error({not_packable, Term})
    end.

check_payload_size(Payload) ->
    Size = byte_size(Payload),
    Size =< ?ED2K_MAX_FRAME orelse error({ed2k_frame_too_large, Size}),
    ok.

make_frame(Protocol, Opcode, Payload) when is_integer(Opcode), Opcode >= 0, Opcode =< 255 ->
    ok = check_payload_size(Payload),
    Size = byte_size(Payload),
    <<(protocol_byte(Protocol)):8, (Size + 1):32/little, Opcode:8, Payload/binary>>.

protocol_byte(edonkey) -> ?OP_EDONKEYHEADER;
protocol_byte(emule) -> ?OP_EMULEPROT.

%% --- tags -------------------------------------------------------------------

-spec encode_tags([tag()]) -> binary().
encode_tags(Tags) when is_list(Tags) ->
    iolist_to_binary([encode_tag(T) || T <- Tags]).

encode_tag({<<>>, {str, V}}) when is_binary(V), byte_size(V) >= 1, byte_size(V) =< 16 ->
    %% unnamed short string: type is the length plus 0x10
    <<(16#10 + byte_size(V)):8, V/binary>>;
encode_tag({<<>>, {str, V}}) ->
    error({bad_unnamed_tag, V});
encode_tag({Name, {str, V}}) when is_binary(V), byte_size(V) =< 65535 ->
    <<?TAGTYPE_STRING, (name_bin(Name))/binary, (byte_size(V)):16/little, V/binary>>;
encode_tag({Name, {u32, V}}) when is_integer(V), V >= 0, V =< 16#FFFFFFFF ->
    <<?TAGTYPE_UINT32, (name_bin(Name))/binary, V:32/little>>;
encode_tag({Name, {u16, V}}) when is_integer(V), V >= 0, V =< 16#FFFF ->
    <<?TAGTYPE_UINT16, (name_bin(Name))/binary, V:16/little>>;
encode_tag({Name, {u8, V}}) when is_integer(V), V >= 0, V =< 16#FF ->
    <<?TAGTYPE_UINT8, (name_bin(Name))/binary, V:8>>;
encode_tag({Name, {u64, V}}) when is_integer(V), V >= 0, V =< 16#FFFFFFFFFFFFFFFF ->
    <<?TAGTYPE_UINT64, (name_bin(Name))/binary, V:64/little>>;
encode_tag({Name, {float32, <<_:4/binary>> = V}}) ->
    <<?TAGTYPE_FLOAT32, (name_bin(Name))/binary, V/binary>>;
encode_tag({Name, {hash16, <<_:16/binary>> = V}}) ->
    <<?TAGTYPE_HASH16, (name_bin(Name))/binary, V/binary>>;
encode_tag({Name, {bsob, V}}) when is_binary(V), byte_size(V) =< 255 ->
    <<?TAGTYPE_BSOB, (name_bin(Name))/binary, (byte_size(V)):8, V/binary>>;
encode_tag({Name, {blob, V}}) when is_binary(V), byte_size(V) =< 16#FFFFFFFF ->
    <<?TAGTYPE_BLOB, (name_bin(Name))/binary, (byte_size(V)):32/little, V/binary>>.

name_bin(Name) when is_integer(Name), Name >= 0, Name =< 255 ->
    %% a one-byte id name is a one-byte string: length prefix 1 then the id
    <<1:16/little, Name:8>>;
name_bin(Name) when is_binary(Name), byte_size(Name) >= 1, byte_size(Name) =< 65535 ->
    <<(byte_size(Name)):16/little, Name/binary>>.

-spec decode_tags(binary(), non_neg_integer()) -> {ok, [tag()], binary()} | {error, bad_tag}.
decode_tags(Bin, Count) when is_binary(Bin), is_integer(Count), Count >= 0 ->
    try
        {Tags, Rest} = take_tags(Bin, Count, []),
        {ok, Tags, Rest}
    catch
        throw:bad_tag -> {error, bad_tag}
    end;
decode_tags(_, _) ->
    {error, bad_tag}.

take_tags(Bin, 0, Acc) ->
    {lists:reverse(Acc), Bin};
take_tags(Bin, N, Acc) ->
    {Tag, Rest} = take_tag(Bin),
    take_tags(Rest, N - 1, [Tag | Acc]).

take_tag(<<Type:8, Rest0/binary>>) when Type >= ?TAGTYPE_STR1, Type =< ?TAGTYPE_STR16 ->
    Len = Type - 16#10,
    case Rest0 of
        <<V:Len/binary, Rest/binary>> -> {{<<>>, {str, V}}, Rest};
        _ -> throw(bad_tag)
    end;
take_tag(<<Type:8, NameLen:16/little, Name:NameLen/binary, Rest0/binary>>)
  when NameLen >= 1 ->
    {TypeName, Value, Rest} = take_tag_value(Type, Rest0),
    {{Name, {TypeName, Value}}, Rest};
take_tag(_) ->
    throw(bad_tag).

take_tag_value(?TAGTYPE_HASH16, Bin) ->
    take_exact(16, hash16, Bin);
take_tag_value(?TAGTYPE_STRING, <<Len:16/little, V:Len/binary, Rest/binary>>) ->
    {str, V, Rest};
take_tag_value(?TAGTYPE_UINT32, <<V:32/little, Rest/binary>>) ->
    {u32, V, Rest};
take_tag_value(?TAGTYPE_FLOAT32, <<V:4/binary, Rest/binary>>) ->
    {float32, V, Rest};
take_tag_value(?TAGTYPE_BLOB, <<Len:32/little, V:Len/binary, Rest/binary>>) ->
    {blob, V, Rest};
take_tag_value(?TAGTYPE_UINT16, <<V:16/little, Rest/binary>>) ->
    {u16, V, Rest};
take_tag_value(?TAGTYPE_UINT8, <<V:8, Rest/binary>>) ->
    {u8, V, Rest};
take_tag_value(?TAGTYPE_BSOB, <<Len:8, V:Len/binary, Rest/binary>>) ->
    {bsob, V, Rest};
take_tag_value(?TAGTYPE_UINT64, <<V:64/little, Rest/binary>>) ->
    {u64, V, Rest};
take_tag_value(_, _) ->
    throw(bad_tag).

take_exact(Len, Tag, Bin) when byte_size(Bin) >= Len ->
    <<V:Len/binary, Rest/binary>> = Bin,
    {Tag, V, Rest};
take_exact(_, _, _) ->
    throw(bad_tag).

%% First tag with this one-byte id or name, as {ok, {Type, Value}} | error.
-spec tag(tag_name(), [tag()]) -> {ok, tag_value()} | error.
tag(Name, Tags) when is_integer(Name) ->
    tag(<<Name:8>>, Tags);
tag(Name, Tags) when is_binary(Name), is_list(Tags) ->
    case lists:keyfind(Name, 1, Tags) of
        {Name, Value} -> {ok, Value};
        false -> error
    end.

%% --- message encoding -------------------------------------------------------

%% Server-connection messages (?OP_EDONKEYHEADER).
encode_message({login_request, Hash, Port, Tags}) when byte_size(Hash) =:= 16,
                                                       Port >= 0, Port =< 65535 ->
    {edonkey, ?OP_LOGINREQUEST,
     <<Hash:16/binary, 0:32/little, Port:16/little,
       (length(Tags)):32/little, (encode_tags(Tags))/binary>>};
encode_message({reject, Reason}) when Reason >= 0, Reason =< 255 ->
    {edonkey, ?OP_REJECT, <<Reason:8>>};
encode_message(get_serverlist) ->
    {edonkey, ?OP_GETSERVERLIST, <<>>};
encode_message({server_list, Servers}) when length(Servers) =< 255 ->
    {edonkey, ?OP_SERVERLIST,
     <<(length(Servers)):8,
       (iolist_to_binary([encode_ip_port(E) || E <- Servers]))/binary>>};
encode_message({offer_files, Entries}) ->
    {edonkey, ?OP_OFFERFILES,
     <<(length(Entries)):32/little,
       (iolist_to_binary([encode_file_entry(E) || E <- Entries]))/binary>>};
encode_message({get_sources, Hash, Size}) when byte_size(Hash) =:= 16, Size >= 0 ->
    Payload = case Size =< 16#FFFFFFFF of
                  true -> <<Hash:16/binary, Size:32/little>>;
                  false -> <<Hash:16/binary, 0:32/little, Size:64/little>>
              end,
    {edonkey, ?OP_GETSOURCES, Payload};
encode_message({callback_request, Id}) when Id >= 0, Id =< 16#FFFFFFFF ->
    {edonkey, ?OP_CALLBACKREQUEST, <<Id:32/little>>};
encode_message({callback_requested, Ip, Port}) ->
    {edonkey, ?OP_CALLBACKREQUESTED, encode_ip_port({Ip, Port})};
encode_message({callback_requested, Ip, Port, Flags, <<_:128>> = User})
  when is_integer(Flags), Flags >= 0, Flags < 256 ->
    {edonkey, ?OP_CALLBACKREQUESTED, <<(encode_ip_port({Ip,Port}))/binary,Flags,User/binary>>};
encode_message(callback_fail) ->
    {edonkey, ?OP_CALLBACK_FAIL, <<>>};
encode_message({server_status, Users, Files}) ->
    {edonkey, ?OP_SERVERSTATUS, <<Users:32/little, Files:32/little>>};
encode_message({server_message, Msg}) when is_binary(Msg), byte_size(Msg) =< 65535 ->
    {edonkey, ?OP_SERVERMESSAGE, <<(byte_size(Msg)):16/little, Msg/binary>>};
encode_message({id_change, Id}) ->
    {edonkey, ?OP_IDCHANGE, <<Id:32/little>>};
encode_message({id_change, Id, Flags}) ->
    {edonkey, ?OP_IDCHANGE, <<Id:32/little, Flags:32/little>>};
encode_message({found_sources, Hash, Sources}) when byte_size(Hash) =:= 16,
                                                    length(Sources) =< 255 ->
    {edonkey, ?OP_FOUNDSOURCES,
     <<Hash:16/binary, (length(Sources)):8,
       (iolist_to_binary([encode_source(S) || S <- Sources]))/binary>>};

%% Client-connection messages, eDonkey namespace.
%% aMule BaseClient::SendHelloTypePacket writes the same server tail
%% in both greetings. Keep the older five-field codec for legacy peers.
encode_message({hello, Hash, Id, Port, Tags, Server}) ->
    {edonkey,?OP_HELLOANSWER,Body} = encode_message({hello_answer,Hash,Id,Port,Tags,Server}),
    {edonkey,?OP_HELLO,<<16,Body/binary>>};
encode_message({hello, Hash, Id, Port, Tags}) when byte_size(Hash) =:= 16 ->
    {edonkey, ?OP_HELLO,
     <<16:8, Hash:16/binary, Id:32/little, Port:16/little,
       (length(Tags)):32/little, (encode_tags(Tags))/binary>>};
encode_message({hello_answer, Hash, Id, Port, Tags}) when byte_size(Hash) =:= 16 ->
    {edonkey, ?OP_HELLOANSWER,
     <<Hash:16/binary, Id:32/little, Port:16/little,
       (length(Tags)):32/little, (encode_tags(Tags))/binary>>};
encode_message({hello_answer, Hash, Id, Port, Tags, {ServerIp, ServerPort}})
  when byte_size(Hash) =:= 16, byte_size(ServerIp) =:= 4 ->
    {edonkey, ?OP_HELLOANSWER,
     <<Hash:16/binary, Id:32/little, Port:16/little,
       (length(Tags)):32/little, (encode_tags(Tags))/binary,
       ServerIp/binary, ServerPort:16/little>>};
encode_message({sending_part, Hash, Start, Data})
  when byte_size(Hash) =:= 16, is_binary(Data), byte_size(Data) > 0,
       Start >= 0, Start + byte_size(Data) =< 16#FFFFFFFF ->
    End = Start + byte_size(Data),
    {edonkey, ?OP_SENDINGPART, <<Hash:16/binary, Start:32/little, End:32/little, Data/binary>>};
encode_message({request_parts, Hash, Ranges}) when byte_size(Hash) =:= 16 ->
    {edonkey, ?OP_REQUESTPARTS, encode_ranges(Hash, Ranges, 4)};
encode_message({file_req_ans_no_fil, Hash}) when byte_size(Hash) =:= 16 ->
    {edonkey, ?OP_FILEREQANSNOFIL, Hash};
encode_message({end_of_download, Hash}) when byte_size(Hash) =:= 16 ->
    {edonkey, ?OP_END_OF_DOWNLOAD, Hash};
encode_message(ask_shared_files) ->
    {edonkey, ?OP_ASKSHAREDFILES, <<>>};
encode_message({change_client_id, NewId, Ip})
  when NewId >= 0, NewId =< 16#FFFFFFFF, byte_size(Ip) =:= 4 ->
    {edonkey, ?OP_CHANGE_CLIENT_ID, <<NewId:32/little, Ip/binary>>};
encode_message({message, Msg}) when is_binary(Msg), byte_size(Msg) =< 65535 ->
    {edonkey, ?OP_MESSAGE, <<(byte_size(Msg)):16/little, Msg/binary>>};
encode_message({set_req_file_id, Hash}) when byte_size(Hash) =:= 16 ->
    {edonkey, ?OP_SETREQFILEID, Hash};
encode_message({file_status, Hash, Count, Bits})
  when byte_size(Hash) =:= 16, Count >= 0, Count =< 65535, is_binary(Bits),
       byte_size(Bits) =:= (Count + 7) div 8 ->
    {edonkey, ?OP_FILESTATUS, <<Hash:16/binary, Count:16/little, Bits/binary>>};
encode_message({hashset_request, Hash}) when byte_size(Hash) =:= 16 ->
    {edonkey, ?OP_HASHSETREQUEST, Hash};
%% aMule UploadClient.cpp SendHashsetPacket: the file hash, then the count,
%% then the part hashes (the TCP.h comment omits the leading hash).
encode_message({hashset_answer, Hash, Hashes}) when byte_size(Hash) =:= 16,
                                                   is_list(Hashes), length(Hashes) =< 65535 ->
    true = lists:all(fun(H) -> is_binary(H) andalso byte_size(H) =:= 16 end, Hashes),
    {edonkey, ?OP_HASHSETANSWER,
     <<Hash:16/binary, (length(Hashes)):16/little, (iolist_to_binary(Hashes))/binary>>};
encode_message({start_upload_req, Hash}) when byte_size(Hash) =:= 16 ->
    {edonkey, ?OP_STARTUPLOADREQ, Hash};
encode_message(accept_upload_req) ->
    {edonkey, ?OP_ACCEPTUPLOADREQ, <<>>};
encode_message(cancel_transfer) ->
    {edonkey, ?OP_CANCELTRANSFER, <<>>};
encode_message(out_of_part_reqs) ->
    {edonkey, ?OP_OUTOFPARTREQS, <<>>};
encode_message({request_filename, Hash}) when byte_size(Hash) =:= 16 ->
    {edonkey, ?OP_REQUESTFILENAME, Hash};
%% aMule ClientTCPSocket.cpp writes WriteHash + WriteString: a 16-bit length
%% in bytes (the TCP.h comment says 4, the code writes 2).
encode_message({req_filename_answer, Hash, Name})
  when byte_size(Hash) =:= 16, is_binary(Name), byte_size(Name) =< 65535 ->
    {edonkey, ?OP_REQFILENAMEANSWER,
     <<Hash:16/binary, (byte_size(Name)):16/little, Name/binary>>};
encode_message({queue_rank, Rank}) when Rank >= 0, Rank =< 16#FFFFFFFF ->
    {edonkey, ?OP_QUEUERANK, <<Rank:32/little>>};
encode_message(ask_shared_dirs) ->
    {edonkey, ?OP_ASKSHAREDDIRS, <<>>};

%% Client-connection messages, eMule namespace.
%% BaseClient.cpp SendSecIdentStatePacket, SendPublicKeyPacket,
%% SendSignaturePacket. The v2 IP kind follows the signature bytes.
encode_message({sec_ident,State,C}) when is_integer(State),State>=0,State=<2,
                                          is_integer(C),C>=0,C=<16#ffffffff,(State=:=0 orelse C>0) ->
    {emule,?OP_SECIDENTSTATE,<<State,C:32/little>>};
encode_message({public_key,Key}) when byte_size(Key)>0,byte_size(Key)=<80 ->
    {emule,?OP_PUBLICKEY,<<(byte_size(Key)),Key/binary>>};
encode_message({signature,Sig,0}) when byte_size(Sig)>0,byte_size(Sig)=<249 ->
    {emule,?OP_SIGNATURE,<<(byte_size(Sig)),Sig/binary>>};
encode_message({signature,Sig,K}) when byte_size(Sig)>0,byte_size(Sig)=<248,
                                        (K=:=10 orelse K=:=20 orelse K=:=30) ->
    {emule,?OP_SIGNATURE,<<(byte_size(Sig)),Sig/binary,K>>};
%% KademliaUDPListener.cpp ProcessCallbackRequest forwards a uint32
%% address in Kad host order. The UDP request itself carries no address.
encode_message({buddy_callback,<<_:128>>=Buddy,<<_:128>>=File,<<Ip:32>>,Port})
  when is_integer(Port),Port>0,Port=<65535 ->
    {emule,?OP_CALLBACK,<<Buddy/binary,File/binary,Ip:32/little,Port:16/little>>};
encode_message(buddy_ping) -> {emule,?OP_BUDDYPING,<<>>};
encode_message(buddy_pong) -> {emule,?OP_BUDDYPONG,<<>>};
encode_message({kad_udp_check,Internal,External,Verify})
  when Internal>0,Internal=<65535,External>=0,External=<65535,Verify>=0,Verify=<16#ffffffff ->
    {emule,?OP_FWCHECKUDPREQ,<<Internal:16/little,External:16/little,Verify:32/little>>};
encode_message(kad_tcp_ack) -> {emule,?OP_KAD_FWTCPCHECK_ACK,<<>>};
encode_message({request_sources,Hash}) when byte_size(Hash) =:= 16 ->
    {emule,?OP_REQUESTSOURCES,Hash};
encode_message({answer_sources,V,Hash,Sources})
  when V >= 1, V =< 4, byte_size(Hash) =:= 16, length(Sources) =< ?SX_LIMIT ->
    Data = iolist_to_binary([sx_entry(V,Src) || Src <- Sources]),
    {emule,?OP_ANSWERSOURCES,<<Hash/binary,(length(Sources)):16/little,Data/binary>>};
%% DownloadClient.cpp SendFileRequest. The file ID precedes subcommands.
encode_message({multi_sources2, V, Options, Hash})
  when is_integer(V),V>0,V=<255,is_integer(Options),Options>=0,Options=<65535,byte_size(Hash)=:=16 ->
    {emule,?OP_MULTIPACKET,<<Hash/binary,?OP_REQUESTSOURCES2,V,Options:16/little>>};
encode_message({request_sources2, V, Options, Hash})
  when V > 0, V =< 255, Options >= 0, Options =< 65535, byte_size(Hash) =:= 16 ->
    {emule, ?OP_REQUESTSOURCES2, <<V, Options:16/little, Hash/binary>>};
encode_message({answer_sources2, V, Hash, Sources})
  when V >= 1, V =< ?SX2_VERSION, byte_size(Hash) =:= 16, length(Sources) =< ?SX_LIMIT ->
    Encoded = iolist_to_binary([sx_entry(V, Src) || Src <- Sources]),
    {emule, ?OP_ANSWERSOURCES2, <<V, Hash/binary, (length(Sources)):16/little, Encoded/binary>>};
encode_message({emule_info, Version, Tags}) ->
    {emule, ?OP_EMULEINFO,
     <<Version:8, 1:8, (length(Tags)):32/little, (encode_tags(Tags))/binary>>};
encode_message({emule_info_os, Version, Tags}) ->
    {emule, ?OP_EMULEINFO,
     <<Version:8, 16#FF:8, (length(Tags)):32/little, (encode_tags(Tags))/binary>>};
encode_message({emule_info_answer, Version, Tags}) ->
    {emule, ?OP_EMULEINFOANSWER,
     <<Version:8, 1:8, (length(Tags)):32/little, (encode_tags(Tags))/binary>>};
encode_message({emule_info_answer_os, Version, Tags}) ->
    {emule, ?OP_EMULEINFOANSWER,
     <<Version:8, 16#FF:8, (length(Tags)):32/little, (encode_tags(Tags))/binary>>};
encode_message({compressed_part, Hash, Start, Size, Data})
  when byte_size(Hash) =:= 16, Start >= 0, Start =< 16#FFFFFFFF,
       Size >= 0, Size =< 16#FFFFFFFF, is_binary(Data), byte_size(Data) > 0 ->
    {emule, ?OP_COMPRESSEDPART, <<Hash:16/binary, Start:32/little, Size:32/little, Data/binary>>};
encode_message({queue_ranking, Rank}) when Rank >= 0, Rank =< 16#FFFF ->
    {emule, ?OP_QUEUERANKING, <<Rank:16/little, 0:80>>};
encode_message({compressed_part_i64, Hash, Start, Size, Data})
  when byte_size(Hash) =:= 16, Start >= 0, Size >= 0, Size =< 16#FFFFFFFF,
       is_binary(Data), byte_size(Data) > 0 ->
    {emule, ?OP_COMPRESSEDPART_I64,
     <<Hash:16/binary, Start:64/little, Size:32/little, Data/binary>>};
encode_message({sending_part_i64, Hash, Start, Data})
  when byte_size(Hash) =:= 16, is_binary(Data), byte_size(Data) > 0, Start >= 0,
       Start + byte_size(Data) =< 16#FFFFFFFFFFFFFFFF ->
    End = Start + byte_size(Data),
    {emule, ?OP_SENDINGPART_I64, <<Hash:16/binary, Start:64/little, End:64/little, Data/binary>>};
encode_message({request_parts_i64, Hash, Ranges}) when byte_size(Hash) =:= 16 ->
    {emule, ?OP_REQUESTPARTS_I64, encode_ranges(Hash, Ranges, 8)}.

encode_ip_port({<<_:4/binary>> = Ip, Port}) when is_integer(Port), Port >= 0, Port =< 65535 ->
    <<Ip/binary, Port:16/little>>;
encode_ip_port(Entry) ->
    error({bad_ip_port, Entry}).

encode_source({Id, Port}) when is_integer(Id), Id >= 0, Id =< 16#FFFFFFFF,
                                   is_integer(Port), Port >= 0, Port =< 65535 ->
    <<Id:32/little, Port:16/little>>;
encode_source(Other) ->
    error({bad_source, Other}).

encode_file_entry({Hash, Id, Port, Tags}) when byte_size(Hash) =:= 16 ->
    <<Hash:16/binary, (encode_source({Id, Port}))/binary,
      (length(Tags)):32/little, (encode_tags(Tags))/binary>>;
encode_file_entry(Other) ->
    error({bad_file_entry, Other}).

encode_ranges(Hash, Ranges, Width) when is_list(Ranges), length(Ranges) =< 3 ->
    Max = 1 bsl (Width * 8) - 1,
    lists:all(fun({S, E}) when is_integer(S), is_integer(E),
                             S >= 0, E > S, E =< Max -> true;
                 (_) -> false
              end, Ranges) orelse error({bad_ranges, Ranges}),
    Padded = Ranges ++ lists:duplicate(3 - length(Ranges), {0, 0}),
    Starts = [<<S:(Width * 8)/little>> || {S, _} <- Padded],
    Ends = [<<E:(Width * 8)/little>> || {_, E} <- Padded],
    iolist_to_binary([Hash | Starts ++ Ends]).

%% --- message decoding -------------------------------------------------------

-spec decode_server(byte(), binary()) -> {ok, term()} | {error, term()}.
decode_server(Opcode, Payload) ->
    %% Preserve the legacy subscriber shape even for extended callbacks.
    case decode_server_full(Opcode, Payload) of
        {ok,{callback_requested,Ip,Port,_,_}} -> {ok,{callback_requested,Ip,Port}};
        Result -> Result
    end.

decode_server_full(Opcode, Payload) when is_integer(Opcode), is_binary(Payload) ->
    try
        {ok, server_message(Opcode, Payload)}
    catch
        throw:bad -> {error, {bad_payload, Opcode}}
    end.

server_message(?OP_LOGINREQUEST, <<Hash:16/binary, _Id:32/little, Port:16/little,
                                   Count:32/little, TagBin/binary>>) ->
    {login_request, Hash, Port, tags_all(TagBin, Count)};
server_message(?OP_REJECT, <<Reason:8>>) ->
    {reject, Reason};
server_message(?OP_GETSERVERLIST, <<>>) ->
    get_serverlist;
server_message(?OP_SERVERLIST, <<Count:8, Rest/binary>>) ->
    {server_list, take_servers(Rest, Count, [])};
server_message(?OP_OFFERFILES, <<Count:32/little, Rest/binary>>) ->
    {offer_files, take_file_entries(Rest, Count, [])};
server_message(?OP_GETSOURCES, <<Hash:16/binary, 0:32/little, Size:64/little>>) ->
    {get_sources, Hash, Size};
server_message(?OP_GETSOURCES, <<Hash:16/binary, Size:32/little>>) ->
    {get_sources, Hash, Size};
server_message(?OP_CALLBACKREQUEST, <<Id:32/little>>) ->
    {callback_request, Id};
server_message(?OP_SERVERSTATUS, <<Users:32/little, Files:32/little, _/binary>>) ->
    {server_status, Users, Files};
%% aMule ServerSocket.cpp, OP_CALLBACKREQUESTED. Never downgrade a
%% partially transmitted extension to a plaintext callback.
server_message(?OP_CALLBACKREQUESTED, <<Ip:4/binary, Port:16/little, Flags, User:16/binary, _/binary>>) ->
    {callback_requested, Ip, Port, Flags, User};
server_message(?OP_CALLBACKREQUESTED, <<Ip:4/binary, Port:16/little>>) ->
    {callback_requested, Ip, Port};
server_message(?OP_CALLBACK_FAIL, <<>>) ->
    callback_fail;
server_message(?OP_SERVERMESSAGE, <<Len:16/little, Msg:Len/binary>>) ->
    {server_message, Msg};
server_message(?OP_IDCHANGE, <<Id:32/little>>) ->
    {id_change, Id};
server_message(?OP_IDCHANGE, <<Id:32/little, Flags:32/little, _/binary>>) ->
    {id_change, Id, Flags};
server_message(?OP_FOUNDSOURCES, <<Hash:16/binary, Count:8, Rest/binary>>) ->
    {found_sources, Hash, take_peers(Rest, Count, [])};
server_message(Opcode, Payload) ->
    case lists:member(Opcode, known_server_opcodes()) of
        true -> throw(bad);
        false -> {unknown, Opcode, Payload}
    end.

known_server_opcodes() ->
    [?OP_LOGINREQUEST, ?OP_REJECT, ?OP_GETSERVERLIST, ?OP_SERVERLIST,
     ?OP_OFFERFILES, ?OP_GETSOURCES, ?OP_CALLBACKREQUEST, ?OP_SERVERSTATUS,
     ?OP_CALLBACKREQUESTED, ?OP_CALLBACK_FAIL, ?OP_SERVERMESSAGE,
     ?OP_IDCHANGE, ?OP_FOUNDSOURCES].

-spec decode_client(protocol(), byte(), binary()) -> {ok, term()} | {error, term()}.
decode_client(Protocol, Opcode, Payload)
  when (Protocol =:= edonkey orelse Protocol =:= emule),
       is_integer(Opcode), is_binary(Payload) ->
    try
        {ok, client_message(Protocol, Opcode, Payload)}
    catch
        throw:bad -> {error, {bad_payload, Opcode}}
    end.

client_message(edonkey, ?OP_HELLO, <<16:8, Hash:16/binary, Id:32/little, Port:16/little,
                                     Count:32/little, TagBin/binary>>) ->
    case tags_all_rest(TagBin,Count) of
        {Tags,<<>>} -> {hello,Hash,Id,Port,Tags};
        {Tags,<<IP:4/binary,P:16/little>>} -> {hello,Hash,Id,Port,Tags,{IP,P}};
        _ -> throw(bad)
    end;
client_message(edonkey, ?OP_HELLOANSWER, <<Hash:16/binary, Id:32/little, Port:16/little,
                                           Count:32/little, TagBin/binary>>) ->
    {Tags, Rest} = tags_all_rest(TagBin, Count),
    case Rest of
        <<>> ->
            {hello_answer, Hash, Id, Port, Tags};
        %% some clients append the server carrying the peer (4-byte IP, 2-byte port)
        <<ServerIp:4/binary, ServerPort:16/little>> ->
            {hello_answer, Hash, Id, Port, Tags, {ServerIp, ServerPort}};
        _ ->
            throw(bad)
    end;
client_message(edonkey, ?OP_SENDINGPART, <<Hash:16/binary, Start:32/little, End:32/little,
                                           Data/binary>>) ->
    {sending_part, Hash, Start, block_data(Start, End, Data)};
client_message(edonkey, ?OP_REQUESTPARTS, <<Hash:16/binary, S1:32/little, S2:32/little,
                                            S3:32/little, E1:32/little, E2:32/little,
                                            E3:32/little>>) ->
    {request_parts, Hash, ranges([{S1, E1}, {S2, E2}, {S3, E3}])};
client_message(edonkey, ?OP_FILEREQANSNOFIL, <<Hash:16/binary>>) ->
    {file_req_ans_no_fil, Hash};
client_message(edonkey, ?OP_END_OF_DOWNLOAD, <<Hash:16/binary>>) ->
    {end_of_download, Hash};
client_message(edonkey, ?OP_ASKSHAREDFILES, <<>>) ->
    ask_shared_files;
client_message(edonkey, ?OP_CHANGE_CLIENT_ID, <<NewId:32/little, Ip:4/binary>>) ->
    {change_client_id, NewId, Ip};
client_message(edonkey, ?OP_MESSAGE, <<Len:16/little, Msg:Len/binary>>) ->
    {message, Msg};
client_message(edonkey, ?OP_SETREQFILEID, <<Hash:16/binary>>) ->
    {set_req_file_id, Hash};
client_message(edonkey, ?OP_FILESTATUS, <<Hash:16/binary, Count:16/little, Bits/binary>>) ->
    case byte_size(Bits) =:= (Count + 7) div 8 of
        true -> {file_status, Hash, Count, Bits};
        false -> throw(bad)
    end;
client_message(edonkey, ?OP_HASHSETREQUEST, <<Hash:16/binary>>) ->
    {hashset_request, Hash};
client_message(edonkey, ?OP_HASHSETANSWER, <<Hash:16/binary, Count:16/little, Rest/binary>>) ->
    case byte_size(Rest) =:= Count * 16 of
        true -> {hashset_answer, Hash, [H || <<H:16/binary>> <= Rest]};
        false -> throw(bad)
    end;
client_message(edonkey, ?OP_STARTUPLOADREQ, <<Hash:16/binary>>) ->
    {start_upload_req, Hash};
client_message(edonkey, ?OP_ACCEPTUPLOADREQ, <<>>) ->
    accept_upload_req;
client_message(edonkey, ?OP_CANCELTRANSFER, <<>>) ->
    cancel_transfer;
client_message(edonkey, ?OP_OUTOFPARTREQS, <<>>) ->
    out_of_part_reqs;
client_message(edonkey, ?OP_REQUESTFILENAME, <<Hash:16/binary>>) ->
    {request_filename, Hash};
client_message(edonkey, ?OP_REQFILENAMEANSWER, <<Hash:16/binary, Len:16/little,
                                                 Name:Len/binary>>) ->
    {req_filename_answer, Hash, Name};
client_message(edonkey, ?OP_QUEUERANK, <<Rank:32/little>>) ->
    {queue_rank, Rank};
client_message(edonkey, ?OP_ASKSHAREDDIRS, <<>>) ->
    ask_shared_dirs;
client_message(emule,?OP_BUDDYPING,<<>>) -> buddy_ping;
client_message(emule,?OP_BUDDYPONG,<<>>) -> buddy_pong;
client_message(emule,?OP_CALLBACK,<<Buddy:16/binary,File:16/binary,Ip:32/little,Port:16/little>>) when Port>0 ->
    {buddy_callback,Buddy,File,<<Ip:32>>,Port};
client_message(emule,?OP_SECIDENTSTATE,<<State,C:32/little>>) when State=<2,(State=:=0 orelse C>0) ->
    {sec_ident,State,C};
client_message(emule,?OP_PUBLICKEY,<<N,Key:N/binary>>) when N>0,N=<80 ->
    {public_key,Key};
client_message(emule,?OP_SIGNATURE,<<N,Sig:N/binary>>) when N>0,N=<249 ->
    {signature,Sig,0};
client_message(emule,?OP_SIGNATURE,<<N,Sig:N/binary,K>>) when N>0,N=<248,
    (K=:=10 orelse K=:=20 orelse K=:=30) -> {signature,Sig,K};
client_message(emule, ?OP_EMULEINFO, <<Version:8, 1:8, Count:32/little, TagBin/binary>>) ->
    {emule_info, Version, tags_all(TagBin, Count)};
client_message(emule, ?OP_EMULEINFO, <<Version:8, 16#FF:8, Count:32/little, TagBin/binary>>) ->
    {emule_info_os, Version, tags_all(TagBin, Count)};
client_message(emule, ?OP_EMULEINFOANSWER, <<Version:8, 1:8, Count:32/little, TagBin/binary>>) ->
    {emule_info_answer, Version, tags_all(TagBin, Count)};
client_message(emule, ?OP_EMULEINFOANSWER, <<Version:8, 16#FF:8, Count:32/little,
                                             TagBin/binary>>) ->
    {emule_info_answer_os, Version, tags_all(TagBin, Count)};
client_message(emule,?OP_FWCHECKUDPREQ,<<In:16/little,Out:16/little,K:32/little>>) when In>0 ->
    {kad_udp_check,In,Out,K};
client_message(emule,?OP_KAD_FWTCPCHECK_ACK,<<>>) -> kad_tcp_ack;
client_message(emule,?OP_REQUESTSOURCES,<<Hash:16/binary>>) ->
    {request_sources,Hash};
%% SX1 has no version byte. Versions two and three have the same entry
%% width but different ID byte order, resolved by the hello negotiation.
client_message(emule,?OP_ANSWERSOURCES,<<Hash:16/binary,Count:16/little,Data/binary>>)
  when Count > 0, Count =< 501, byte_size(Data) rem Count =:= 0 ->
    Width = byte_size(Data) div Count,
    V = case Width of 12 -> 1; 28 -> 2; 29 -> 4; _ -> throw(bad) end,
    {answer_sources,Width,Hash,[sx_decode(V,E) || <<E:Width/binary>> <= Data]};
client_message(emule, ?OP_MULTIPACKET, <<Hash:16/binary,?OP_REQUESTSOURCES2,V,Opts:16/little>>) when V>0 ->
    {multi_sources2,V,Opts,Hash};
client_message(emule, ?OP_REQUESTSOURCES2, <<V, Options:16/little, Hash:16/binary>>) when V > 0 ->
    {request_sources2, V, Options, Hash};
client_message(emule, ?OP_ANSWERSOURCES2, <<V, Hash:16/binary, Count:16/little, Rest/binary>>)
  when V >= 1, V =< ?SX2_VERSION, Count =< 501 ->
    Width = element(V, {12, 28, 28, 29}),
    byte_size(Rest) =:= Count * Width orelse throw(bad),
    {answer_sources2, V, Hash, [sx_decode(V, Entry) || <<Entry:Width/binary>> <= Rest]};
client_message(emule, ?OP_COMPRESSEDPART, <<Hash:16/binary, Start:32/little, Size:32/little,
                                            Data/binary>>) when byte_size(Data) > 0 ->
    {compressed_part, Hash, Start, Size, Data};
client_message(emule, ?OP_QUEUERANKING, <<Rank:16/little, _Pad:10/binary>>) ->
    {queue_ranking, Rank};
client_message(emule, ?OP_COMPRESSEDPART_I64, <<Hash:16/binary, Start:64/little, Size:32/little,
                                                 Data/binary>>) when byte_size(Data) > 0 ->
    {compressed_part_i64, Hash, Start, Size, Data};
client_message(emule, ?OP_SENDINGPART_I64, <<Hash:16/binary, Start:64/little, End:64/little,
                                             Data/binary>>) ->
    {sending_part_i64, Hash, Start, block_data(Start, End, Data)};
client_message(emule, ?OP_REQUESTPARTS_I64, <<Hash:16/binary, S1:64/little, S2:64/little,
                                              S3:64/little, E1:64/little, E2:64/little,
                                              E3:64/little>>) ->
    {request_parts_i64, Hash, ranges([{S1, E1}, {S2, E2}, {S3, E3}])};
client_message(Protocol, Opcode, Payload) ->
    %% an opcode we know but whose payload does not fit is an error; only
    %% genuinely unmodelled opcodes are carried through as unknown
    case lists:member(Opcode, known_client_opcodes(Protocol)) of
        true -> throw(bad);
        false -> {unknown, Opcode, Payload}
    end.

known_client_opcodes(edonkey) ->
    [?OP_HELLO, ?OP_HELLOANSWER, ?OP_SENDINGPART, ?OP_REQUESTPARTS,
     ?OP_FILEREQANSNOFIL, ?OP_END_OF_DOWNLOAD, ?OP_ASKSHAREDFILES,
     ?OP_CHANGE_CLIENT_ID, ?OP_MESSAGE, ?OP_SETREQFILEID, ?OP_FILESTATUS,
     ?OP_HASHSETREQUEST, ?OP_HASHSETANSWER, ?OP_STARTUPLOADREQ,
     ?OP_ACCEPTUPLOADREQ, ?OP_CANCELTRANSFER, ?OP_OUTOFPARTREQS,
     ?OP_REQUESTFILENAME, ?OP_REQFILENAMEANSWER, ?OP_QUEUERANK,
     ?OP_ASKSHAREDDIRS];
known_client_opcodes(emule) ->
    [?OP_BUDDYPING,?OP_BUDDYPONG,?OP_CALLBACK,?OP_PUBLICKEY,?OP_SIGNATURE,?OP_SECIDENTSTATE,?OP_FWCHECKUDPREQ, ?OP_KAD_FWTCPCHECK_ACK, ?OP_REQUESTSOURCES, ?OP_ANSWERSOURCES, ?OP_REQUESTSOURCES2, ?OP_ANSWERSOURCES2, ?OP_EMULEINFO, ?OP_EMULEINFOANSWER, ?OP_COMPRESSEDPART,
     ?OP_QUEUERANKING, ?OP_COMPRESSEDPART_I64, ?OP_SENDINGPART_I64,
     ?OP_REQUESTPARTS_I64].

%% A block must carry exactly the bytes its start/end claim (end exclusive,
%% as on the wire: aMule decrements it after this check).
block_data(Start, End, Data) when End > Start, byte_size(Data) =:= End - Start ->
    Data;
block_data(_, _, _) ->
    throw(bad).

ranges(Pairs) ->
    [Pair || {S, E} = Pair <- Pairs, E > S, S >= 0].

tags_all(Bin, Count) ->
    case decode_tags(Bin, Count) of
        {ok, Tags, <<>>} -> Tags;
        _ -> throw(bad)
    end.

%% Like tags_all/2 but returns the untouched bytes after the tag list, for
%% messages that may carry an optional tail.
tags_all_rest(Bin, Count) ->
    case decode_tags(Bin, Count) of
        {ok, Tags, Rest} -> {Tags, Rest};
        _ -> throw(bad)
    end.

take_servers(<<>>, 0, Acc) ->
    lists:reverse(Acc);
take_servers(<<Ip:4/binary, Port:16/little, Rest/binary>>, N, Acc) when N > 0 ->
    take_servers(Rest, N - 1, [{Ip, Port} | Acc]);
take_servers(_, _, _) ->
    throw(bad).

take_peers(<<>>, 0, Acc) ->
    lists:reverse(Acc);
take_peers(<<Id:32/little, Port:16/little, Rest/binary>>, N, Acc) when N > 0 ->
    take_peers(Rest, N - 1, [{Id, Port} | Acc]);
take_peers(_, _, _) ->
    throw(bad).

take_file_entries(<<>>, 0, Acc) ->
    lists:reverse(Acc);
take_file_entries(<<Hash:16/binary, Id:32/little, Port:16/little, Count:32/little, Rest0/binary>>,
                  N, Acc) when N > 0 ->
    {Tags, Rest} = tags_all_rest(Rest0, Count),
    take_file_entries(Rest, N - 1, [{Hash, Id, Port, Tags} | Acc]);
take_file_entries(_, _, _) ->
    throw(bad).

%% CKnownFile::CreateSrcInfoPacket and CPartFile::AddClientSources.
%% ID is the numeric wire field (hybrid ID from v3 onward).
sx_entry(V, {Id, Port, Server, ServerPort, User, Flags})
  when Id >= 0, Id =< 16#FFFFFFFF, Port > 0, Port =< 65535,
       Server >= 0, Server =< 16#FFFFFFFF, ServerPort >= 0, ServerPort =< 65535,
       Flags >= 0, Flags =< 255 ->
    Suffix = case V of
                 1 -> <<>>;
                 4 when byte_size(User) =:= 16 -> <<User/binary, Flags>>;
                 _ when byte_size(User) =:= 16 -> User
             end,
    <<Id:32/little, Port:16/little, Server:32/little, ServerPort:16/little, Suffix/binary>>.

sx_decode(V, <<Id:32/little, Port:16/little, Server:32/little, SP:16/little, Tail/binary>>) ->
    {User, Flags} = case V of
                        1 -> {undefined, 0};
                        4 -> <<U:16/binary, F>> = Tail, {U, F};
                        _ -> {Tail, 0}
                    end,
    {Id, Port, Server, SP, User, Flags}.

%% aMule BaseClient.cpp and protocol/ed2k/ClientSoftware.h. The high byte
%% identifies the compatible client. CT_NAME is a nickname, never software.
client(Tags) when is_list(Tags) ->
    case tag(?CT_EMULE_VERSION,Tags) of
        {ok,{Type,V}} when (Type =:= u32 orelse Type =:= u16 orelse Type =:= u8),
                            is_integer(V),V>=0,V=<16#ffffffff ->
            <<Code,Major:7,Minor:7,Patch:3,_Build:7>> = <<V:32>>,
            software(Code,Major,Minor,Patch);
        _ -> null
    end;
client(_) -> null.

software(0,Major,Minor,Patch) when Patch =< 5 ->
    iolist_to_binary([<<"eMule ">>,integer_to_binary(Major),$.,integer_to_binary(Minor),$a+Patch]);
software(Code,Major,Minor,Patch) ->
    Name = case Code of
        2 -> <<"xMule">>;
        3 -> <<"aMule">>;
        6 -> <<"Hydranode">>;
        N when N=:=16#0a; N=:=16#34; N=:=16#98 -> <<"MLDonkey">>;
        _ -> null
    end,
    case Name of
        null -> null;
        _ -> iolist_to_binary([Name,$\s,integer_to_binary(Major),$.,
                               integer_to_binary(Minor),$.,integer_to_binary(Patch)])
    end.
