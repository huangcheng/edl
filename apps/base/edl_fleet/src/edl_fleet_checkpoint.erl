%% Keep the existing update handoff API and on-disk format.
-module(edl_fleet_checkpoint).
-export([save/5,load/4,remove/2]).

save(Dir,Name,AAD,Limit,Rows) -> edl_checkpoint:save(Dir,Name,AAD,Limit,Rows).
load(Dir,Name,AAD,Limit) -> edl_checkpoint:load(Dir,Name,AAD,Limit).
remove(Dir,Name) -> edl_checkpoint:remove(Dir,Name).
