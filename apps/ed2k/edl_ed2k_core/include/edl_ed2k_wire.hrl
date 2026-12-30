%% eD2k TCP wire constants. Every value was read from the aMule reference
%% implementation (github.com/amule-project/amule, master, 2026-12-29):
%%   Protocols.h          protocol bytes
%%   Packet.cpp           frame header (Header_Struct, GetHeader), PackPacket/UnPackPacket
%%   Client2Server/TCP.h  server opcodes and payload comments
%%   Client2Client/TCP.h  client opcodes and payload comments
%%   tags/TagTypes.h      tag type ids
%%   tags/ClientTags.h    client tag ids, SRVCAP_* server capability flags
%%   tags/FileTags.h      file / Kad tag ids
%%   SafeFile.cpp         tag and string serialization (ReadTag/WriteTag, ReadString)
%%   BaseClient.cpp       OP_HELLO / OP_HELLOANSWER / OP_EMULEINFO layouts
%%   SearchFile.cpp       file-entry layout (hash, id, port, tag count 32)
%% Do not change a value without re-checking that reference.

%% Frame: <<Protocol:8, (PayloadLen + 1):32/little, Opcode:8, Payload/binary>>
%% (Packet.cpp Header_Struct: eDonkeyID, packetlength = size + 1, command).
%% Payloads above this cap are refused before any allocation.
-define(ED2K_MAX_FRAME, 1048576).

%% Protocol bytes (Protocols.h)
-define(OP_EDONKEYHEADER, 16#E3).
-define(OP_EMULEPROT, 16#C5).
-define(OP_PACKEDPROT, 16#D4).

%% Tag types (tags/TagTypes.h). STR1..STR16 are unnamed strings whose
%% length is (type - 16#10): type 16#12 is a 2-byte string (eMule
%% "compressed string types"; aMule's TagTypes.h comment).
-define(TAGTYPE_HASH16, 16#01).
-define(TAGTYPE_STRING, 16#02).
-define(TAGTYPE_UINT32, 16#03).
-define(TAGTYPE_FLOAT32, 16#04).
-define(TAGTYPE_BLOB, 16#07).
-define(TAGTYPE_UINT16, 16#08).
-define(TAGTYPE_UINT8, 16#09).
-define(TAGTYPE_BSOB, 16#0A).
-define(TAGTYPE_UINT64, 16#0B).
-define(TAGTYPE_STR1, 16#11).
-define(TAGTYPE_STR16, 16#20).

%% Client tags (tags/ClientTags.h)
-define(CT_NAME, <<16#01>>).
-define(CT_VERSION, <<16#11>>).
-define(CT_SERVER_FLAGS, <<16#20>>).
-define(CT_EMULE_VERSION, <<16#FB>>).

%% Server capability flags, values for CT_SERVER_FLAGS (tags/ClientTags.h)
-define(SRVCAP_ZLIB, 16#0001).
-define(SRVCAP_IP_IN_LOGIN, 16#0002).
-define(SRVCAP_AUXPORT, 16#0004).
-define(SRVCAP_NEWTAGS, 16#0008).
-define(SRVCAP_UNICODE, 16#0010).
-define(SRVCAP_LARGEFILES, 16#0100).
-define(SRVCAP_SUPPORTCRYPT, 16#0200).
-define(SRVCAP_REQUESTCRYPT, 16#0400).
-define(SRVCAP_REQUIRECRYPT, 16#0800).

%% eMule info tags (tags/ClientTags.h MuleInfo_tags)
-define(ET_COMPRESSION, <<16#20>>).
-define(ET_UDPPORT, <<16#21>>).
-define(ET_UDPVER, <<16#22>>).
-define(ET_SOURCEEXCHANGE, <<16#23>>).
-define(ET_COMMENTS, <<16#24>>).
-define(ET_EXTENDEDREQUEST, <<16#25>>).
-define(ET_COMPATIBLECLIENT, <<16#26>>).
-define(ET_FEATURES, <<16#27>>).
-define(ET_MOD_VERSION, <<16#55>>).

%% File tags (tags/FileTags.h)
-define(TAG_FILENAME, <<16#01>>).
-define(TAG_FILESIZE, <<16#02>>).
-define(TAG_FILETYPE, <<16#03>>).
-define(TAG_FILESIZE_HI, <<16#3A>>).

%% Client-to-server opcodes (ed2k/Client2Server/TCP.h)
-define(OP_LOGINREQUEST, 16#01).
-define(OP_REJECT, 16#05).
-define(OP_GETSERVERLIST, 16#14).
-define(OP_OFFERFILES, 16#15).
-define(OP_GETSOURCES, 16#19).
-define(OP_CALLBACKREQUEST, 16#1C).
-define(OP_SERVERLIST, 16#32).
-define(OP_SERVERSTATUS, 16#34).
-define(OP_CALLBACKREQUESTED, 16#35).
-define(OP_CALLBACK_FAIL, 16#36).
-define(OP_SERVERMESSAGE, 16#38).
-define(OP_IDCHANGE, 16#40).
-define(OP_FOUNDSOURCES, 16#42).

%% Classic client-to-client opcodes, eDonkey namespace (ed2k/Client2Client/TCP.h)
-define(OP_HELLO, 16#01).
-define(OP_SENDINGPART, 16#46).
-define(OP_REQUESTPARTS, 16#47).
-define(OP_FILEREQANSNOFIL, 16#48).
-define(OP_END_OF_DOWNLOAD, 16#49).
-define(OP_ASKSHAREDFILES, 16#4A).
-define(OP_ASKSHAREDFILESANSWER, 16#4B).
-define(OP_HELLOANSWER, 16#4C).
-define(OP_CHANGE_CLIENT_ID, 16#4D).
-define(OP_MESSAGE, 16#4E).
-define(OP_SETREQFILEID, 16#4F).
-define(OP_FILESTATUS, 16#50).
-define(OP_HASHSETREQUEST, 16#51).
-define(OP_HASHSETANSWER, 16#52).
-define(OP_STARTUPLOADREQ, 16#54).
-define(OP_ACCEPTUPLOADREQ, 16#55).
-define(OP_CANCELTRANSFER, 16#56).
-define(OP_OUTOFPARTREQS, 16#57).
-define(OP_REQUESTFILENAME, 16#58).
-define(OP_REQFILENAMEANSWER, 16#59).
-define(OP_QUEUERANK, 16#5C).
-define(OP_ASKSHAREDDIRS, 16#5D).
-define(OP_ASKSHAREDFILESDIR, 16#5E).
-define(OP_ASKSHAREDDIRSANS, 16#5F).
-define(OP_ASKSHAREDFILESDIRANS, 16#60).
-define(OP_ASKSHAREDDENIEDANS, 16#61).

%% eMule client-to-client opcodes, eMule namespace (ed2k/Client2Client/TCP.h)
-define(OP_EMULEINFO, 16#01).
-define(OP_EMULEINFOANSWER, 16#02).
-define(OP_COMPRESSEDPART, 16#40).
-define(OP_QUEUERANKING, 16#60).
-define(OP_FILEDESC, 16#61).
-define(OP_REQUESTSOURCES, 16#81).
-define(OP_ANSWERSOURCES, 16#82).
-define(OP_REQUESTSOURCES2, 16#83).
-define(OP_ANSWERSOURCES2, 16#84).
-define(OP_PUBLICKEY, 16#85).
-define(OP_SIGNATURE, 16#86).
-define(OP_SECIDENTSTATE, 16#87).
-define(OP_MULTIPACKET, 16#92).
-define(OP_CALLBACK, 16#99).
-define(OP_BUDDYPING, 16#9F).
-define(OP_BUDDYPONG, 16#A0).
-define(OP_AICHREQUEST, 16#9B).
-define(OP_AICHANSWER, 16#9C).
-define(OP_AICHFILEHASHANS, 16#9D).
-define(OP_AICHFILEHASHREQ, 16#9E).
-define(OP_COMPRESSEDPART_I64, 16#A1).
-define(OP_SENDINGPART_I64, 16#A2).
-define(OP_REQUESTPARTS_I64, 16#A3).

%% aMule include/tags/ClientTags.h, BaseClient.cpp and
%% include/protocol/ed2k/Constants.h
-define(CT_EMULE_MISCOPTIONS1, <<16#FA>>).
-define(CT_EMULE_MISCOPTIONS2, <<16#FE>>).
-define(SUPPORTS_SX2, (1 bsl 10)).
-define(SX2_VERSION, 4).
-define(SX_LIMIT, 50).

%% aMule protocol/kad2/Client2Client/TCP.h and tags/ClientTags.h
-define(OP_FWCHECKUDPREQ, 16#A7).
-define(OP_KAD_FWTCPCHECK_ACK, 16#A8).
-define(CT_EMULE_UDPPORTS, <<16#F9>>).
