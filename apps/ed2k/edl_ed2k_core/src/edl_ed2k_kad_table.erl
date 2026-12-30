%% aMule CRoutingZone::CanSplit (KBASE=4, KK=5). Zone indices are
%% prefixes of distance from our own ID, not prefixes of the contact ID.
-module(edl_ed2k_kad_table).
-include("edl_ed2k_kad.hrl").
-export([insert/3, closest/3, port_vote/3, helper/5]).

insert(Self, {Id, _, _, _, _} = C, Contacts) when Id =/= Self ->
    Rest = [Old || {Other, _, _, _, _} = Old <- Contacts, Other =/= Id],
    D = edl_ed2k_kad:distance(Self, Id),
    case room(D, [edl_ed2k_kad:distance(Self, I) || {I, _, _, _, _} <- Rest], 0) of
        true -> [C | Rest];
        false -> Contacts
    end;
insert(_, _, Contacts) -> Contacts.

room(_, Distances, _) when length(Distances) < ?KAD_K -> true;
room(_, _, 128) -> false;
room(D, Ds, Level) ->
    Shift = 128 - Level,
    (Level < 4 orelse D bsr Shift < 5) andalso
        room(D, [V || V <- Ds, V bsr (Shift - 1) =:= D bsr (Shift - 1)], Level + 1).

closest(Target, Count, Contacts) ->
    Ranked = [{edl_ed2k_kad:distance(Target, Id), C} || {Id, _, _, _, _} = C <- Contacts],
    [C || {_, C} <- lists:sublist(lists:sort(Ranked), Count)].

%% CPrefs::SetExternKadPort accepts two matching observations from
%% distinct addresses and stops after three different responders.
port_vote(Ip,Port,{0,Votes}=State) when map_size(Votes)<3,Port>0,Port=<65535 ->
    case maps:is_key(Ip,Votes) of
        true -> State;
        false ->
            Result = case lists:member(Port,maps:values(Votes)) of true -> Port; false -> 0 end,
            {Result,Votes#{Ip => Port}}
    end;
port_vote(_,_,State) -> State.

%% CUDPFirewallTester::QueryNextClient. A probe must arrive from a new
%% address, before we send that address any UDP traffic (even a HELLO).
helper(Self,Own,Excluded,From,Contacts) ->
    case [{Ip,Tcp} || {Id,<<A,B,C,D>>,Udp,Tcp,V} <- Contacts,
                      V>=6, Tcp>0, Udp>0, Id=/=Self,
                      Ip <- [{A,B,C,D}],Ip=/=Own,Ip=/=From,
                      not maps:is_key(Ip,Excluded),A>0,A<224] of
        [First|_] -> First;
        _ -> none
    end.
