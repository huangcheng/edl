%% eD2k Kad (Kademlia) UDP constants. Every value was read from the aMule
%% reference implementation (github.com/amule-project/amule, master,
%% 2026-12-29):
%%   Protocols.h                      OP_KADEMLIAHEADER, OP_KADEMLIAPACKEDPROT
%%   protocol/kad2/Client2Client/UDP.h  Kad2 opcodes
%%   protocol/kad/Client2Client/UDP.h   Kad1 opcodes (listed, not modelled)
%%   protocol/kad2/Constants.h        KADEMLIA_VERSION
%%   kademlia/kademlia/Defines.h      SEARCHTOLERANCE
%%   kademlia/net/KademliaUDPListener.cpp  packet layouts, tags, limits
%%   kademlia/Indexed.cpp             search-result batching (<= 50/packet)
%%   kademlia/kademlia/Search.cpp     TAG_SOURCETYPE values
%%   tags/FileTags.h                  Kad tag ids
%% Do not change a value without re-checking that reference.

%% Datagram: <<Protocol:8, Opcode:8, Payload/binary>> (UDP_Header_Struct).
%% A packed datagram's payload is zlib-compressed (CPacket::PackPacket, sent
%% when the packet exceeds 200 bytes) and decodes as Kad2.
-define(OP_KADEMLIAHEADER, 16#E4).
-define(OP_KADEMLIAPACKEDPROT, 16#E5).

%% Hard cap on a Kad datagram (design doc "64 KiB"): larger datagrams are
%% refused before allocation. This bounds memory; the IPv4 UDP payload maximum
%% (65507) is smaller, so a datagram between the two fails at send time.
-define(ED2K_KAD_MAX_DATAGRAM, 65536).

%% Kad2 opcodes (protocol/kad2/Client2Client/UDP.h)
-define(KADEMLIA2_BOOTSTRAP_REQ, 16#01).
-define(KADEMLIA2_BOOTSTRAP_RES, 16#09).
-define(KADEMLIA2_HELLO_REQ, 16#11).
-define(KADEMLIA2_HELLO_RES, 16#19).
-define(KADEMLIA2_REQ, 16#21).
-define(KADEMLIA2_HELLO_RES_ACK, 16#22).
-define(KADEMLIA2_RES, 16#29).
-define(KADEMLIA2_SEARCH_KEY_REQ, 16#33).
-define(KADEMLIA2_SEARCH_SOURCE_REQ, 16#34).
-define(KADEMLIA2_SEARCH_NOTES_REQ, 16#35).
-define(KADEMLIA2_SEARCH_RES, 16#3B).
-define(KADEMLIA2_PUBLISH_KEY_REQ, 16#43).
-define(KADEMLIA2_PUBLISH_SOURCE_REQ, 16#44).
-define(KADEMLIA2_PUBLISH_NOTES_REQ, 16#45).
-define(KADEMLIA2_PUBLISH_RES, 16#4B).
-define(KADEMLIA2_PUBLISH_RES_ACK, 16#4C).
-define(KADEMLIA_FIREWALLED2_REQ, 16#53).
-define(KADEMLIA2_PING, 16#60).
-define(KADEMLIA2_PONG, 16#61).
-define(KADEMLIA2_FIREWALLUDP, 16#62).

%% Kad1 opcodes (protocol/kad/Client2Client/UDP.h), 16-byte ids. Not modelled
%% by edl_ed2k_kad; a datagram with one of these opcodes decodes as
%% {unknown, Opcode, Payload} so the node can ignore old nodes.
-define(KADEMLIA_BOOTSTRAP_REQ_DEPRECATED, 16#00).
-define(KADEMLIA_BOOTSTRAP_RES_DEPRECATED, 16#08).
-define(KADEMLIA_HELLO_REQ_DEPRECATED, 16#10).
-define(KADEMLIA_HELLO_RES_DEPRECATED, 16#18).
-define(KADEMLIA_REQ_DEPRECATED, 16#20).
-define(KADEMLIA_RES_DEPRECATED, 16#28).
-define(KADEMLIA_SEARCH_REQ, 16#30).
-define(KADEMLIA_SEARCH_NOTES_REQ, 16#32).
-define(KADEMLIA_SEARCH_RES, 16#38).
-define(KADEMLIA_SEARCH_NOTES_RES, 16#3A).
-define(KADEMLIA_PUBLISH_REQ, 16#40).
-define(KADEMLIA_PUBLISH_RES, 16#48).
-define(KADEMLIA_FIREWALLED_REQ, 16#50).
-define(KADEMLIA_FINDBUDDY_REQ, 16#51).
-define(KADEMLIA_CALLBACK_REQ, 16#52).
-define(KADEMLIA_FIREWALLED_RES, 16#58).
-define(KADEMLIA_FIREWALLED_ACK_RES, 16#59).
-define(KADEMLIA_FINDBUDDY_RES, 16#5A).

%% Kad protocol version advertised in HELLO packets (protocol/kad2/Constants.h)
-define(KADEMLIA_VERSION, 16#08).

%% A node indexes a file/source only when the top 32 bits of
%% (myID xor key) are <= SEARCHTOLERANCE, unless the requester is on the LAN
%% (kademlia/kademlia/Defines.h: SEARCHTOLERANCE = 16777216).
-define(KAD_SEARCH_TOLERANCE, 16777216).

%% Kad entry tags (tags/FileTags.h)
-define(TAG_KADMISCOPTIONS, <<16#F2>>).
-define(TAG_BUDDYHASH, <<16#F8>>).
-define(TAG_SERVERPORT, <<16#FA>>).
-define(TAG_SERVERIP, <<16#FB>>).
-define(TAG_SOURCEUPORT, <<16#FC>>).
-define(TAG_SOURCEPORT, <<16#FD>>).
-define(TAG_SOURCEIP, <<16#FE>>).
-define(TAG_SOURCETYPE, <<16#FF>>).

%% TAG_SOURCETYPE values (kademlia/kademlia/Search.cpp):
%%   1 direct source           (HighID)
%%   3 firewalled source       (reached through a buddy)
%%   4 large-file direct source
%%   5 large-file firewalled source
%%   6 firewalled source with direct UDP callback
-define(SOURCETYPE_DIRECT, 1).
-define(SOURCETYPE_FIREWALLED, 3).
-define(SOURCETYPE_LARGE_DIRECT, 4).
-define(SOURCETYPE_LARGE_FIREWALLED, 5).
-define(SOURCETYPE_FIREWALLED_DIRECT_CALLBACK, 6).

%% aMule src/include/protocol/kad/Constants.h and kademlia/kademlia/Defines.h
-define(KADEMLIA_FIND_VALUE, 2).
-define(KADEMLIA_STORE, 4).
-define(KADEMLIA_FIND_NODE, 11).
-define(KAD_K, 10).
-define(KAD_ALPHA, 5).
