-module(stock_metrics).
-export([due_total/3, start/2, attach/2, begin_run/2, finish/2, lat_bounds/0, bin_of/1, json_string/1,
         acc/2, processed/3, row/2, bytes/2, record/3]).

-define(NBINS, 162).
-define(ACC, 1).
-define(PROC, 17).
-define(SALES, 18).
-define(ROWS, 19).
-define(BYTES, 20).
-define(MAXS, 21).
-define(MAXI, 22).
-define(SCHED, 23).
-define(INGEST, 185).

-record(m, {fd, cfg, shards = {}, start, wall, seq = 0, last_t = 0, err, rated}).

due_total(Groups, Speed, Tns) ->
    due_total(Groups, Speed, Tns, 0).

due_total([], _, _, Acc) ->
    Acc;
due_total([{Count, Off} | T], Speed, Tns, Acc) ->
    case trunc(Off / Speed) =< Tns of
        true -> due_total(T, Speed, Tns, Acc + Count);
        false -> Acc
    end.

lat_bounds() ->
    Mant = [100, 112, 126, 141, 158, 178, 200, 224, 251, 282, 316, 355, 398, 447, 501, 562, 631, 708, 794, 891],
    lists:append([[M * P || M <- Mant] || P <- [10, 100, 1000, 10000, 100000, 1000000, 10000000, 100000000]])
        ++ [100000000000].

bounds() ->
    case persistent_term:get({?MODULE, bounds}, undefined) of
        undefined ->
            B = list_to_tuple(lat_bounds()),
            persistent_term:put({?MODULE, bounds}, B),
            B;
        B ->
            B
    end.

bin_of(V) ->
    B = bounds(),
    search(B, V, 1, tuple_size(B) + 1) - 1.

search(_, _, Lo, Hi) when Lo >= Hi ->
    Lo;
search(B, V, Lo, Hi) ->
    Mid = (Lo + Hi) div 2,
    case element(Mid, B) >= V of
        true -> search(B, V, Lo, Mid);
        false -> search(B, V, Mid + 1, Hi)
    end.

acc(undefined, _) -> ok;
acc(Ref, N) -> atomics:add(Ref, ?ACC, N).

processed(undefined, _, _) -> ok;
processed(Ref, N, Sales) ->
    atomics:add(Ref, ?SALES, Sales),
    atomics:add(Ref, ?PROC, N).

row(undefined, _) -> ok;
row(Ref, Bytes) ->
    atomics:add(Ref, ?ROWS, 1),
    atomics:add(Ref, ?BYTES, Bytes).

bytes(undefined, _) -> ok;
bytes(Ref, N) -> atomics:add(Ref, ?BYTES, N).

record(undefined, _, _) -> ok;
record(Ref, SchedNs, IngestNs) ->
    case SchedNs > atomics:get(Ref, ?MAXS) of
        true -> atomics:put(Ref, ?MAXS, SchedNs);
        false -> ok
    end,
    case IngestNs > atomics:get(Ref, ?MAXI) of
        true -> atomics:put(Ref, ?MAXI, IngestNs);
        false -> ok
    end,
    atomics:add(Ref, ?SCHED + bin_of(SchedNs), 1),
    atomics:add(Ref, ?INGEST + bin_of(IngestNs), 1).

start(Path, Cfg) ->
    Ref = make_ref(),
    Parent = self(),
    Pid = spawn_link(fun() -> init(Parent, Ref, Path, Cfg) end),
    receive
        {started, Ref, ok} -> {ok, Pid};
        {started, Ref, {error, R}} -> {error, R}
    end.

init(Parent, Ref, Path, Cfg) ->
    case file:open(Path, [write, exclusive, raw, binary]) of
        {ok, Fd} ->
            Parent ! {started, Ref, ok},
            Rated = maps:get(rate, Cfg) =/= none orelse maps:get(groups, Cfg, undefined) =/= undefined,
            wait_begin(#m{fd = Fd, cfg = Cfg, rated = Rated});
        {error, R} ->
            Parent ! {started, Ref, {error, R}}
    end.

attach(Pid, N) ->
    Ref = make_ref(),
    Pid ! {attach, self(), Ref, N},
    receive {attached, Ref, T} -> T end.

begin_run(Pid, Start) ->
    Pid ! {begin_run, Start, os:system_time(millisecond), erlang:monotonic_time(nanosecond)},
    ok.

finish(Pid, Ok) ->
    Ref = make_ref(),
    Mon = erlang:monitor(process, Pid),
    Pid ! {stop, self(), Ref, Ok},
    receive
        {finished, Ref, R} ->
            erlang:demonitor(Mon, [flush]),
            R;
        {'DOWN', Mon, process, Pid, _} ->
            receive
                {finished, Ref, R} -> R
            after 0 -> {error, already_finished}
            end
    end.

wait_begin(M) ->
    receive
        {attach, From, Ref, N} ->
            Rated = M#m.rated,
            Size = case Rated of true -> ?INGEST + ?NBINS - 1; false -> ?MAXI end,
            T = list_to_tuple([atomics:new(Size, [{signed, false}]) || _ <- lists:seq(1, N)]),
            From ! {attached, Ref, T},
            wait_begin(M#m{shards = T});
        {begin_run, Start, WallNow, MonoNow} ->
            Wall = WallNow - (MonoNow - Start) div 1000000,
            M1 = M#m{start = Start, wall = Wall},
            M2 = tick(write_start(M1)),
            loop(M2, 1);
        {stop, From, Ref, Ok} ->
            M1 = M#m{start = erlang:monotonic_time(nanosecond), wall = os:system_time(millisecond)},
            conclude(M1, From, Ref, Ok)
    end.

loop(M, K) ->
    Target = M#m.start + K * 1000000000,
    case wait_tick(Target) of
        {stop, From, Ref, Ok} -> conclude(M, From, Ref, Ok);
        go -> loop(tick(M), K + 1)
    end.

wait_tick(Target) ->
    Wait = Target - erlang:monotonic_time(nanosecond),
    case Wait =< 0 of
        true ->
            check_stop(0, go);
        false ->
            case Wait > 200000 of
                true ->
                    Ms = min((Wait - 100000) div 1000000, 20),
                    case check_stop(Ms, go) of
                        go -> wait_tick(Target);
                        S -> S
                    end;
                false ->
                    erlang:yield(),
                    wait_tick(Target)
            end
    end.

check_stop(Ms, Default) ->
    receive
        {stop, From, Ref, Ok} -> {stop, From, Ref, Ok}
    after Ms -> Default
    end.

conclude(M, From, Ref, Ok) ->
    M1 = case M#m.seq of
             0 -> write_start(M);
             _ -> M
         end,
    M2 = tick(M1),
    Status = case Ok andalso M2#m.err =:= undefined of
                 true -> <<"ok">>;
                 false -> <<"error">>
             end,
    {MaxS, MaxI} = maxes(M2),
    Tail = case M2#m.rated of
               true -> [<<",\"lat_sched_max_ns\":">>, integer_to_binary(MaxS),
                        <<",\"lat_ingest_max_ns\":">>, integer_to_binary(MaxI)];
               false -> <<",\"lat_sched_max_ns\":null,\"lat_ingest_max_ns\":null">>
           end,
    M3 = emit(M2, [<<"{\"v\":1,\"kind\":\"end\",\"status\":\"">>, Status, <<"\",\"t_ns\":">>,
                   integer_to_binary(M2#m.last_t), <<",\"ticks\":">>, integer_to_binary(M2#m.seq),
                   Tail, <<"}">>]),
    M4 = case file:close(M3#m.fd) of
             ok -> M3;
             {error, R} -> note(M3, R)
         end,
    From ! {finished, Ref, case M4#m.err of undefined -> ok; E -> {error, E} end}.

maxes(#m{shards = T}) ->
    L = tuple_to_list(T),
    {lists:max([0 | [atomics:get(R, ?MAXS) || R <- L]]), lists:max([0 | [atomics:get(R, ?MAXI) || R <- L]])}.

note(#m{err = undefined} = M, R) -> M#m{err = R};
note(M, _) -> M.

emit(#m{fd = Fd} = M, Data) ->
    case file:write(Fd, [Data, $\n]) of
        ok -> M;
        {error, R} -> note(M, R)
    end.

json_string(Bin) ->
    [$", [esc(C) || <<C>> <= Bin], $"].

esc($") -> <<"\\\"">>;
esc($\\) -> <<"\\\\">>;
esc($\n) -> <<"\\n">>;
esc($\r) -> <<"\\r">>;
esc($\t) -> <<"\\t">>;
esc(C) when C < 16#20 -> iolist_to_binary(io_lib:format("\\u~4.16.0b", [C]));
esc(C) -> <<C>>.

arr(L) ->
    [$[, lists:join($,, [integer_to_binary(X) || X <- L]), $]].

num(R) when is_float(R) -> float_to_binary(R, [short]);
num(R) -> integer_to_binary(R).

write_start(#m{cfg = Cfg, shards = T, wall = Wall, rated = Rated} = M) ->
    Groups = maps:get(groups, Cfg, undefined),
    Rate = case maps:get(rate, Cfg) of none -> <<"null">>; R -> num(R) end,
    {SchedJson, Chunk} = case Groups of
                             undefined ->
                                 {<<"null">>, integer_to_binary(case Rated of true -> 1; false -> 2048 end)};
                             _ ->
                                 {[<<"{\"groups\":">>, integer_to_binary(length(Groups)), <<",\"speed\":">>,
                                   num(maps:get(speed, Cfg)), <<",\"send\":\"group\"}">>], <<"null">>}
                         end,
    Argv = lists:join($,, [json_string(list_to_binary(A)) || A <- maps:get(argv, Cfg)]),
    emit(M, [<<"{\"v\":1,\"kind\":\"start\",\"lang\":\"erlang\",\"runtime_version\":">>,
             json_string(iolist_to_binary(["OTP ", erlang:system_info(otp_release)])),
             <<",\"wall_start_unix_ms\":">>, integer_to_binary(Wall),
             <<",\"interval_ns\":1000000000,\"shards\":">>, integer_to_binary(tuple_size(T)),
             <<",\"replicate\":">>, integer_to_binary(maps:get(replicate, Cfg)),
             <<",\"rate\":">>, Rate, <<",\"schedule\":">>, SchedJson, <<",\"chunk\":">>, Chunk,
             <<",\"total_events\":">>, integer_to_binary(maps:get(total, Cfg)),
             <<",\"lat_bounds_ns\":">>, arr(lat_bounds()), <<",\"argv\":[">>, Argv, <<"]}">>]).

tick(#m{shards = T, rated = Rated, cfg = Cfg, start = Start, seq = Seq} = M) ->
    Refs = tuple_to_list(T),
    Zero = lists:duplicate(?NBINS, 0),
    Reads = [read_shard(R, Rated) || R <- Refs],
    Tns = erlang:monotonic_time(nanosecond) - Start,
    Acc = [A || #{acc := A} <- Reads],
    Proc = [P || #{proc := P} <- Reads],
    Queue = lists:zipwith(fun(A, P) -> A - P end, Acc, Proc),
    Sales = lists:sum([S || #{sales := S} <- Reads]),
    Rows = lists:sum([X || #{rows := X} <- Reads]),
    Bytes = lists:sum([X || #{bytes := X} <- Reads]),
    {Sched, Ingest} = case Rated of
                          true ->
                              {sum_cols([S || #{sched := S} <- Reads]), sum_cols([I || #{ingest := I} <- Reads])};
                          false ->
                              {Zero, Zero}
                      end,
    Total = maps:get(total, Cfg),
    Due = case {Rated, maps:get(groups, Cfg, undefined)} of
              {false, _} -> <<"null">>;
              {true, undefined} -> integer_to_binary(min(trunc(Tns * maps:get(rate, Cfg) / 1.0e9) + 1, Total));
              {true, Groups} -> integer_to_binary(min(due_total(Groups, maps:get(speed, Cfg), Tns), Total))
          end,
    {GcN, _, _} = erlang:statistics(garbage_collection),
    Rt = [<<"{\"run_queue\":">>, integer_to_binary(erlang:statistics(total_run_queue_lengths)),
          <<",\"gc_count_total\":">>, integer_to_binary(GcN),
          <<",\"memory_total_bytes\":">>, integer_to_binary(erlang:memory(total)), <<"}">>],
    HistS = case Rated of true -> arr(Sched); false -> <<"null">> end,
    HistI = case Rated of true -> arr(Ingest); false -> <<"null">> end,
    M1 = emit(M, [<<"{\"v\":1,\"kind\":\"tick\",\"seq\":">>, integer_to_binary(Seq),
                  <<",\"t_ns\":">>, integer_to_binary(Tns), <<",\"due_total\":">>, Due,
                  <<",\"accepted_total\":">>, integer_to_binary(lists:sum(Acc)),
                  <<",\"processed_total\":">>, integer_to_binary(lists:sum(Proc)),
                  <<",\"processed_sales_total\":">>, integer_to_binary(Sales),
                  <<",\"shard_accepted_total\":">>, arr(Acc),
                  <<",\"shard_processed_total\":">>, arr(Proc),
                  <<",\"shard_queue_len\":">>, arr(Queue),
                  <<",\"history_rows_total\":">>, integer_to_binary(Rows),
                  <<",\"history_bytes_total\":">>, integer_to_binary(Bytes),
                  <<",\"lat_sched_hist\":">>, HistS, <<",\"lat_ingest_hist\":">>, HistI,
                  <<",\"rt\":">>, Rt, <<"}">>]),
    M1#m{seq = Seq + 1, last_t = Tns}.

read_shard(R, Rated) ->
    Sales = atomics:get(R, ?SALES),
    Proc = atomics:get(R, ?PROC),
    {Sched, Ingest} = case Rated of
                          true ->
                              {[atomics:get(R, ?SCHED + I) || I <- lists:seq(0, ?NBINS - 1)],
                               [atomics:get(R, ?INGEST + I) || I <- lists:seq(0, ?NBINS - 1)]};
                          false ->
                              {[], []}
                      end,
    Acc = atomics:get(R, ?ACC),
    #{sales => Sales, proc => Proc, sched => Sched, ingest => Ingest, acc => Acc,
      rows => atomics:get(R, ?ROWS), bytes => atomics:get(R, ?BYTES)}.

sum_cols([]) -> lists:duplicate(?NBINS, 0);
sum_cols([H | T]) -> lists:foldl(fun(L, A) -> lists:zipwith(fun(X, Y) -> X + Y end, L, A) end, H, T).
