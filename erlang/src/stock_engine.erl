-module(stock_engine).
-include("stock.hrl").
-export([new/2, new/3, new/4, shards/1, tabs/1, applied_at/3, ingest/2, dispatch/2, dispatch_timed/2, wait/1, wait_sync/1,
         finish/1]).

-define(BATCH, 2048).
-define(DEFAULT_QUEUE, 256).
-define(MAX_ACK, 32).

-record(eng, {n, pids, tabs, routes = #{}, out, mx, queue = ?DEFAULT_QUEUE}).

new(Shards, OutDir) ->
    new(Shards, OutDir, undefined).

new(Shards, OutDir, Mx) ->
    new(Shards, OutDir, Mx, ?DEFAULT_QUEUE).

new(Shards, OutDir, Mx, Queue) ->
    N = max(1, Shards),
    Q = max(1, Queue),
    Ack = min(?MAX_ACK, max(1, Q div 4)),
    case ensure_dir(OutDir) of
        ok ->
            case start_shards(N - 1, N, OutDir, Mx, Ack, [], []) of
                {ok, Pids, Tabs} ->
                    {ok, #eng{n = N, pids = list_to_tuple(Pids), tabs = Tabs,
                              out = erlang:make_tuple(N, 0), mx = Mx, queue = Q}};
                {error, _} = E ->
                    E
            end;
        {error, _} = E ->
            E
    end.

ensure_dir(none) ->
    ok;
ensure_dir(Dir) ->
    filelib:ensure_dir(filename:join(Dir, "x")).

start_shards(I, _N, _OutDir, _Mx, _Ack, Pids, Tabs) when I < 0 ->
    {ok, Pids, Tabs};
start_shards(I, N, OutDir, Mx, Ack, Pids, Tabs) ->
    Path = case OutDir of
               none -> none;
               _ -> filename:join(OutDir, "history-" ++ integer_to_list(I) ++ ".tsv")
           end,
    Ref = case Mx of
              undefined -> undefined;
              _ -> element(I + 1, Mx)
          end,
    case stock_shard:start(I, Path, self(), Ref, Ack) of
        {ok, Pid, T} -> start_shards(I - 1, N, OutDir, Mx, Ack, [Pid | Pids], [T | Tabs]);
        {error, _} = E -> E
    end.

shards(#eng{n = N}) -> N.

tabs(#eng{tabs = T}) -> T.

applied_at(Store, Jan, #eng{routes = Routes, pids = Pids}) ->
    case Routes of
        #{Store := S} -> stock_shard:call_applied_at(element(S + 1, Pids), Store, Jan);
        _ -> 0
    end.

route(Store, #eng{n = N, routes = Routes} = Eng) ->
    case Routes of
        #{Store := S} ->
            {S, Eng};
        _ ->
            S = map_size(Routes) rem N,
            {S, Eng#eng{routes = Routes#{Store => S}}}
    end.

send(S, Msg, Eng) ->
    #eng{pids = Pids, out = Out, mx = Mx} = Eng1 = wait_credit(S, Eng),
    case Mx of
        undefined -> ok;
        _ -> stock_metrics:acc(element(S + 1, Mx), length(element(2, Msg)))
    end,
    element(S + 1, Pids) ! Msg,
    Eng1#eng{out = setelement(S + 1, Out, element(S + 1, Out) + 1)}.

wait_credit(S, #eng{out = Out, queue = Queue} = Eng) ->
    case element(S + 1, Out) >= Queue of
        false ->
            Eng;
        true ->
            receive
                {ack, I, K} ->
                    wait_credit(S, Eng#eng{out = setelement(I + 1, Out, element(I + 1, Out) - K)})
            end
    end.

dispatch(Events, #eng{n = N} = Eng) ->
    dispatch_loop(Events, erlang:make_tuple(N, {0, []}), Eng).

dispatch_loop([], Bufs, Eng) ->
    flush_bufs(0, tuple_size(Bufs), Bufs, batch, Eng);
dispatch_loop([E | T], Bufs, Eng0) ->
    {S, Eng1} = route(E#ev.store, Eng0),
    {Cnt, L} = element(S + 1, Bufs),
    case Cnt + 1 >= ?BATCH of
        true ->
            Eng2 = send(S, {batch, lists:reverse([E | L])}, Eng1),
            dispatch_loop(T, setelement(S + 1, Bufs, {0, []}), Eng2);
        false ->
            dispatch_loop(T, setelement(S + 1, Bufs, {Cnt + 1, [E | L]}), Eng1)
    end.

dispatch_timed(Events, #eng{n = N} = Eng) ->
    timed_loop(Events, erlang:make_tuple(N, []), Eng).

timed_loop([], Bufs, Eng) ->
    Bufs1 = list_to_tuple([{1, L} || L <- tuple_to_list(Bufs)]),
    flush_bufs(0, tuple_size(Bufs1), Bufs1, timed, Eng);
timed_loop([{E, _, _} = P | T], Bufs, Eng0) ->
    {S, Eng1} = route(E#ev.store, Eng0),
    timed_loop(T, setelement(S + 1, Bufs, [P | element(S + 1, Bufs)]), Eng1).

flush_bufs(I, N, _Bufs, _Tag, Eng) when I >= N ->
    Eng;
flush_bufs(I, N, Bufs, Tag, Eng) ->
    case element(I + 1, Bufs) of
        {_, []} ->
            flush_bufs(I + 1, N, Bufs, Tag, Eng);
        {_, L} ->
            flush_bufs(I + 1, N, Bufs, Tag, send(I, {Tag, lists:reverse(L)}, Eng))
    end.

barrier(Tag, #eng{pids = Pids}) ->
    Ref = make_ref(),
    Ps = tuple_to_list(Pids),
    lists:foreach(fun(P) -> P ! {Tag, self(), Ref} end, Ps),
    lists:foreach(fun(_) -> receive {flushed, Ref, _} -> ok end end, Ps).

wait(Eng) -> barrier(flush, Eng).

wait_sync(Eng) -> barrier(sync, Eng).

ingest(Events, Eng) ->
    Eng1 = dispatch(Events, Eng),
    wait(Eng1),
    Eng1.

finish(#eng{pids = Pids}) ->
    Ref = make_ref(),
    Ps = tuple_to_list(Pids),
    lists:foreach(fun(P) -> P ! {finish, self(), Ref} end, Ps),
    Infos = [receive {finished, Ref, I, Info} -> {I, Info} end || _ <- Ps],
    [Info || {_, Info} <- lists:keysort(1, Infos)].
