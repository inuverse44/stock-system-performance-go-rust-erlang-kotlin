-module(stock_bench).
-include("stock.hrl").
-export([run/2, parse_schedule/1, lat_json/1]).

run(Events, #{replicate := K, shards := N, rate := Rate, out := Out, at := At, fsync := Fsync,
              queries := Q, chunk := Chunk} = Opts) ->
    Schedule = maps:get(schedule, Opts, undefined),
    Speed = maps:get(speed, Opts, 1.0),
    process_flag(fullsweep_after, 65535),
    All = [E#ev{store = E#ev.store + 10000 * R} || E <- Events, R <- lists:seq(0, K - 1)],
    Total = length(All),
    erlang:garbage_collect(),
    Metrics = maps:get(metrics, Opts, undefined),
    Mx = case Metrics of
             undefined -> undefined;
             _ -> stock_metrics:attach(Metrics, max(1, N))
         end,
    case stock_engine:new(N, Out, Mx, maps:get(queue, Opts, 256)) of
        {error, R} ->
            {error, io_lib:format("~p", [R])};
        {ok, Eng} ->
            Start = erlang:monotonic_time(nanosecond),
            case Metrics of
                undefined -> ok;
                _ -> stock_metrics:begin_run(Metrics, Start)
            end,
            case run_dispatch(Schedule, Speed, All, Total, Rate, Chunk, Start, Eng) of
                {error, _} = E0 ->
                    E0;
                {Eng1, SchedStats} ->
                    finish_run(Eng1, SchedStats, Schedule, Speed, Total, K, Rate, Fsync, Start, At, Q, Chunk, Metrics)
            end
    end.

run_dispatch(undefined, _, All, Total, Rate, Chunk, Start, Eng) ->
    Eng1 = case Rate of
               none -> stock_engine:dispatch(All, Eng);
               _ -> paced(All, Total, Rate, Chunk, Start, Eng)
           end,
    {Eng1, none};
run_dispatch(Groups, Speed, All, Total, _, _, Start, Eng) ->
    Covered = lists:sum([C || {C, _} <- Groups]),
    case Covered =:= Total of
        false ->
            {error, io_lib:format("schedule covers ~p events, input has ~p", [Covered, Total])};
        true ->
            scheduled(Groups, All, Speed, Start, Eng, [], [], 0)
    end.

finish_run(Eng1, SchedStats, Schedule, Speed, Total, K, Rate, Fsync, Start, At, Q, Chunk, Metrics) ->
            stock_engine:wait(Eng1),
            case Fsync of
                true -> stock_engine:wait_sync(Eng1);
                false -> ok
            end,
            Elapsed = (erlang:monotonic_time(nanosecond) - Start) / 1.0e9,
            Infos = stock_engine:finish(Eng1),
            Checked = stock:check(Infos),
            MxRes = case Metrics of
                        undefined -> none;
                        _ -> stock_metrics:finish(Metrics, Checked =:= ok)
                    end,
            case Checked of
                {error, _} = E ->
                    E;
                ok ->
                    Extra = sched_json(Schedule, Speed, SchedStats),
                    {ok, report(Total, K, stock_engine:shards(Eng1), Rate, Fsync, Elapsed, Infos,
                                stock_engine:tabs(Eng1), At, Q, Chunk, Extra), MxRes}
            end.

parse_schedule(Bin) ->
    [_ | Lines] = binary:split(Bin, <<"\n">>, [global]),
    sched_lines(Lines, 2, []).

sched_lines([], _, []) ->
    {error, "schedule has no groups"};
sched_lines([], _, Acc) ->
    {ok, lists:reverse(Acc)};
sched_lines([L0 | T], N, Acc) ->
    L = string:trim(L0, trailing, "\r"),
    case L of
        <<>> ->
            sched_lines(T, N + 1, Acc);
        _ ->
            case binary:split(L, <<"\t">>, [global]) of
                [C, O] ->
                    try {binary_to_integer(C), binary_to_integer(O)} of
                        {Ci, Oi} when Ci >= 0, Oi >= 0 -> sched_lines(T, N + 1, [{Ci, Oi} | Acc]);
                        _ -> {error, io_lib:format("schedule line ~p: want count and offset_ns", [N])}
                    catch error:badarg ->
                        {error, io_lib:format("schedule line ~p: want count and offset_ns", [N])}
                    end;
                _ ->
                    {error, io_lib:format("schedule line ~p: want count and offset_ns", [N])}
            end
    end.

scheduled([], _, _, _, Eng, Lags, Procs, Late) ->
    {Eng, {Lags, Procs, Late}};
scheduled([{Count, Off} | Rest], All, Speed, Start, Eng, Lags, Procs, Late) ->
    Due = Start + trunc(Off / Speed),
    wait_until(Due),
    Sent = erlang:monotonic_time(nanosecond),
    {Items, Remaining} = tag(All, Count, Sent, Due, []),
    Eng1 = stock_engine:dispatch_timed(Items, Eng),
    stock_engine:wait(Eng1),
    Done = erlang:monotonic_time(nanosecond),
    Late1 = case Rest of
                [{_, NextOff} | _] when Done > Start + trunc(NextOff / Speed) -> Late + 1;
                _ -> Late
            end,
    scheduled(Rest, Remaining, Speed, Start, Eng1, [max(0, Done - Due) | Lags], [Done - Sent | Procs], Late1).

wait_until(Due) ->
    Wait = Due - erlang:monotonic_time(nanosecond),
    case Wait =< 0 of
        true ->
            ok;
        false ->
            case Wait > 200000 of
                true ->
                    Ms = (Wait - 100000) div 1000000,
                    case Ms > 0 of
                        true -> receive after Ms -> ok end;
                        false -> erlang:yield()
                    end;
                false ->
                    erlang:yield()
            end,
            wait_until(Due)
    end.

tag(L, 0, _, _, Acc) ->
    {lists:reverse(Acc), L};
tag([E | T], N, Sent, Due, Acc) ->
    tag(T, N - 1, Sent, Due, [{E, Sent, Due} | Acc]).

sched_json(undefined, _, _) ->
    "";
sched_json(_, Speed, {Lags, Procs, Late}) ->
    L = list_to_tuple(lists:sort(Lags)),
    P = list_to_tuple(lists:sort(Procs)),
    Max = fun(T) -> case tuple_size(T) of 0 -> 0; Sz -> element(Sz, T) end end,
    lists:flatten(
      io_lib:format(",\"batches\":~p,\"speed\":~p,\"batch_late_count\":~p,\"batch_lag_p50_us\":~.1f,"
                    "\"batch_lag_max_us\":~.1f,\"batch_proc_p50_us\":~.1f,\"batch_proc_max_us\":~.1f",
                    [tuple_size(L), Speed, Late, pct(L, 0.5) / 1.0e3, Max(L) / 1.0e3,
                     pct(P, 0.5) / 1.0e3, Max(P) / 1.0e3])).

paced(All, Total, Rate, Chunk, Start, Eng) ->
    paced(All, 0, Total, Rate, Chunk, Start, Eng).

paced(_, I, Total, _, _, _, Eng) when I >= Total ->
    Eng;
paced(L, I, Total, Rate, Chunk, Start, Eng) ->
    Now = erlang:monotonic_time(nanosecond),
    Due = min(trunc((Now - Start) / 1.0e9 * Rate) + 1, Total),
    case Due =< I of
        true ->
            Next = Start + trunc(I / Rate * 1.0e9),
            Wait = Next - Now,
            case Wait > 200000 of
                true ->
                    Ms = (Wait - 100000) div 1000000,
                    case Ms > 0 of
                        true -> receive after Ms -> ok end;
                        false -> erlang:yield()
                    end;
                false ->
                    erlang:yield()
            end,
            paced(L, I, Total, Rate, Chunk, Start, Eng);
        false ->
            Take = min(Due - I, max(1, Chunk)),
            {Items, Rest} = take(L, I, Take, Rate, Start, []),
            Eng1 = stock_engine:dispatch_timed(Items, Eng),
            paced(Rest, I + Take, Total, Rate, Chunk, Start, Eng1)
    end.

take(L, _, 0, _, _, Acc) ->
    {lists:reverse(Acc), L};
take([E | T], I, N, Rate, Start, Acc) ->
    D = Start + trunc(I / Rate * 1.0e9),
    take(T, I + 1, N - 1, Rate, Start, [{E, erlang:monotonic_time(nanosecond), D} | Acc]).

pct(T, P) ->
    case tuple_size(T) of
        0 -> 0;
        Sz -> element(round((Sz - 1) * P) + 1, T)
    end.

lat_json(Parts) ->
    case [P || P <- Parts, P =/= []] of
        [] ->
            "null";
        Parts1 ->
            L = sort_parts(Parts1),
            N = length(L),
            Nth = fun(P) -> lists:nth(round((N - 1) * P) + 1, L) end,
            io_lib:format("{\"p50_us\":~.1f,\"p99_us\":~.1f,\"max_us\":~.1f}",
                          [Nth(0.5) / 1.0e3, Nth(0.99) / 1.0e3, lists:last(L) / 1.0e3])
    end.

sort_parts(Parts) ->
    Self = self(),
    Refs = [begin
                Ref = make_ref(),
                spawn_link(fun() -> Self ! {Ref, lists:sort(P)} end),
                Ref
            end || P <- Parts],
    lists:merge([receive {Ref, S} -> S end || Ref <- Refs]).

report(Total, K, N, Rate, Fsync, Elapsed, Infos, Tabs, At, Q, Chunk, Extra) ->
    Rows = lists:sum([maps:get(hrows, I) || I <- Infos]),
    LatJ = lat_json([maps:get(lat, I) || I <- Infos]),
    LatSJ = lat_json([maps:get(lat_s, I) || I <- Infos]),
    {Qn, Q50, Q99, Sink} = queries(Tabs, At, Q),
    RateS = case Rate of none -> "null"; _ -> io_lib:format("~p", [Rate]) end,
    lists:flatten(
      io_lib:format("{\"lang\":\"erlang\",\"otp\":\"~s\",\"emu_flavor\":\"~s\",\"schedulers_online\":~p,\"events\":~p,\"replicate\":~p,\"shards\":~p,\"rate\":~s,\"fsync\":~p,"
                    "\"elapsed_s\":~.6f,\"throughput_eps\":~p,\"history_rows\":~p,\"ingest_latency\":~s,"
                    "\"ingest_latency_sched\":~s,\"chunk\":~p,\"query\":{\"n\":~p,\"p50_us\":~.2f,\"p99_us\":~.2f},"
                    "\"checksum\":~p~s}",
                    [erlang:system_info(otp_release), erlang:system_info(emu_flavor), erlang:system_info(schedulers_online), Total, K, N, RateS, Fsync, Elapsed, round(Total / Elapsed), Rows, LatJ, LatSJ, Chunk,
                     Qn, Q50 / 1.0e3, Q99 / 1.0e3, Sink, Extra])).

queries(Pids, At, Q) ->
    Keys0 = lists:append(
              [[{S, J, I} || {S, J} <- stock_shard:call_keys(P)]
               || {I, P} <- lists:zip(lists:seq(1, length(Pids)), Pids)]),
    Keys = list_to_tuple(lists:sort(Keys0)),
    PidT = list_to_tuple(Pids),
    Nk = tuple_size(Keys),
    Count = min(Q, max(Nk, 1) * 1000),
    case Nk of
        0 -> {0, 0, 0, 0};
        _ -> query_loop(Count, 16#2545F4914F6CDD1D, Keys, PidT, Nk, At, [], 0)
    end.

-define(M64, 16#FFFFFFFFFFFFFFFF).

query_loop(0, _, _, _, _, _, Lat, Sink) ->
    T = list_to_tuple(lists:sort(Lat)),
    {tuple_size(T), pct(T, 0.5), pct(T, 0.99), Sink};
query_loop(C, X0, Keys, Tabs, Nk, At, Lat, Sink) ->
    X1 = X0 bxor ((X0 bsl 13) band ?M64),
    X2 = X1 bxor (X1 bsr 7),
    X3 = X2 bxor ((X2 bsl 17) band ?M64),
    {S, J, I} = element(X3 rem Nk + 1, Keys),
    T0 = erlang:monotonic_time(nanosecond),
    B = stock_shard:call_balance(element(I, Tabs), S, J, At),
    Dt = erlang:monotonic_time(nanosecond) - T0,
    query_loop(C - 1, X3, Keys, Tabs, Nk, At, [Dt | Lat], (Sink + B) band ?M64).
