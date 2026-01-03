-module(kademlia_full).

-export([
    main/0,
    start_node/0,
    join/2,
    ping/1,
    store/3,
    find_value/2,
    find_node/2
]).

%% -----------------------------
%% Parameters
%% -----------------------------
-define(ID_BITS, 32).   %% 32 bits for test/demo
-define(K, 3).          %% Bucket size
-define(T, 10).         %% Republish time (seconds)

-record(node, {
    id,
    buckets = #{},   %% #{BucketIndex => [{Id,Pid}]}
    store   = #{}    %% #{Key => Value}
}).

%% =========================================================
%% Utils
%% =========================================================

xor_distance(A, B) ->
    A bxor B.

bucket_index(SelfId, OtherId) ->
    D = xor_distance(SelfId, OtherId),
    case D of
        0 -> 0;
        _ -> trunc(math:log2(D))
    end.

random_id() ->
    {ok,_} = application:ensure_all_started(crypto),
    <<Id:?ID_BITS/integer>> = crypto:strong_rand_bytes(?ID_BITS div 8),
    Id.

%% =========================================================
%% Node lifecycle
%% =========================================================

start_node() ->
    Id = random_id(),
    Pid = spawn(fun() -> loop(#node{id = Id}) end),
    {Id, Pid}.

loop(State) ->
    %% Plan initial republish
    erlang:send_after(?T * 1000, self(), republish),
    loop_receive(State).

loop_receive(State) ->
    receive
        %% -------------------------
        %% PING
        %% -------------------------
        {ping, From, ReqId} ->
            From ! {pong, State#node.id, ReqId},
            loop_receive(State);

        %% -------------------------
        %% JOIN
        %% -------------------------
        {join, BootstrapPid} ->
            ReqId = random_id(),
            BootstrapPid ! {ping, self(), ReqId},
            receive
                {pong, BootId, ReqId} ->
                    D = xor_distance(State#node.id, BootId),
                    io:format("Node ~p joined network (distance = ~p)~n",
                              [State#node.id, D]),
                    NewState = add_peer(State, BootId, BootstrapPid),
                    loop_receive(NewState)
            after 1000 ->
                loop_receive(State)
            end;

        %% -------------------------
        %% STORE
        %% -------------------------
        {store, Key, Value} ->
            NewStore = maps:put(Key, Value, State#node.store),
            io:format("Node ~p stored ~p : ~p~n",
                      [State#node.id, Key, Value]),
            loop_receive(State#node{store = NewStore});

        %% -------------------------
        %% FIND VALUE
        %% -------------------------
        {find_value, Key, From, ReqId} ->
            case maps:get(Key, State#node.store, undefined) of
                undefined ->
                    From ! {not_found, closest(State, Key), ReqId};
                V ->
                    From ! {found, V, ReqId}
            end,
            loop_receive(State);

        %% -------------------------
        %% FIND NODE
        %% -------------------------
        {find_node, Target, From, ReqId} ->
            From ! {nodes, closest(State, Target), ReqId},
            loop_receive(State);

        %% -------------------------
        %% REPUBLISH
        %% -------------------------
        republish ->
            lists:foreach(
                fun({Key, Value}) ->
                    lists:foreach(
                        fun({_,Pid}) -> Pid ! {store, Key, Value} end,
                        lists:flatten(maps:values(State#node.buckets))
                    )
                end,
                maps:to_list(State#node.store)
            ),
            %% Replanify republish
            erlang:send_after(?T * 1000, self(), republish),
            loop_receive(State)
    end.

%% =========================================================
%% Routing
%% =========================================================

add_peer(State, PeerId, PeerPid) ->
    Index = bucket_index(State#node.id, PeerId),
    Bucket = maps:get(Index, State#node.buckets, []),
    NewBucket =
        case lists:keyfind(PeerId, 1, Bucket) of
            false ->
                lists:sublist([{PeerId, PeerPid} | Bucket], ?K);
            _ -> Bucket
        end,
    State#node{
        buckets = maps:put(Index, NewBucket, State#node.buckets)
    }.

closest(State, Target) ->
    Peers = lists:flatten(maps:values(State#node.buckets)),
    Sorted =
        lists:sort(
          fun({A,_},{B,_}) ->
              xor_distance(A, Target) < xor_distance(B, Target)
          end, Peers),
    lists:sublist(Sorted, ?K).

%% =========================================================
%% API (interface)
%% =========================================================

join(BootPid, NodePid) ->
    NodePid ! {join, BootPid},
    ok.

ping(Pid) ->
    ReqId = random_id(),
    Pid ! {ping, self(), ReqId},
    receive
        {pong, Id, ReqId} -> Id
    after 1000 -> timeout
    end.

store(NodePid, Key, Value) ->
    ReqId = random_id(),
    NodePid ! {find_node, Key, self(), ReqId},
    receive
        {nodes, Nodes, ReqId} ->
            lists:foreach(
              fun({_,Pid}) -> Pid ! {store, Key, Value} end,
              Nodes)
    after 1000 -> ok
    end.

find_value(NodePid, Key) ->
    ReqId = random_id(),
    NodePid ! {find_value, Key, self(), ReqId},
    receive
        {found, V, ReqId} -> V;
        {not_found, Nodes, ReqId} -> lookup_value(Nodes, Key)
    after 1000 -> undefined
    end.

lookup_value([], _) -> undefined;
lookup_value([{_,Pid}|Rest], Key) ->
    ReqId = random_id(),
    Pid ! {find_value, Key, self(), ReqId},
    receive
        {found, V, ReqId} -> V
    after 500 ->
        lookup_value(Rest, Key)
    end.

find_node(NodePid, Target) ->
    ReqId = random_id(),
    NodePid ! {find_node, Target, self(), ReqId},
    receive
        {nodes, L, ReqId} -> L
    after 1000 -> []
    end.

%% =========================================================
%% MAIN (demo)
%% =========================================================

main() ->
    io:format("=== Test Kademlia Network ===~n"),

    %% Creer 5 noeuds pour test
    Nodes = [start_node() || _ <- lists:seq(1,5)],
    Ids   = [Id || {Id,_} <- Nodes],
    io:format("Created nodes with IDs: ~p~n", [Ids]),

    %% Bootstrap et join
    [{_,BootPid}|Rest] = Nodes,
    lists:foreach(fun({_,Pid}) -> join(BootPid, Pid) end, Rest),

    %% Stocker une cle
    {Id1,Pid1} = hd(Nodes),
    store(Pid1, some_key, 42),

    %% Verifier la valeur depuis tous les noeuds
    lists:foreach(
      fun({Id,Pid}) ->
          V = find_value(Pid, some_key),
          io:format("Node ~p found value: ~p~n", [Id, V])
      end,
      Nodes),

    %% Trouver les noeuds les plus proches
    [{Id2,Pid2}|_] = Rest,
    Closest = find_node(Pid2, Id1),
    io:format("Node ~p closest nodes to Node1: ~p~n", [Id2, Closest]),

    ok.