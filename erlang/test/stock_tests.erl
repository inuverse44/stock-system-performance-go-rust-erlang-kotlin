-module(stock_tests).
-include_lib("eunit/include/eunit.hrl").
-include("../include/stock.hrl").

-define(END, <<"2026-11-16T23:59:59.000000000Z">>).
-define(MID, <<"2026-11-16T12:30:00.000000000Z">>).

dir() ->
    case os:getenv("C6_DIR") of
        false -> "../testdata/c6";
        D -> D
    end.

events() ->
    {ok, Es} = stock_event:parse_file(filename:join(dir(), "events.tsv")),
    Es.

tmp(Name) ->
    D = filename:join(["/tmp", "stock-proto-eunit", Name]),
    ok = filelib:ensure_dir(filename:join(D, "x")),
    D.

run(Name, Batches) ->
    Out = tmp(Name),
    {ok, Eng} = stock_engine:new(1, Out),
    Eng1 = lists:foldl(fun(B, E) -> stock_engine:ingest(B, E) end, Eng, Batches),
    Pids = stock_engine:tabs(Eng1),
    Infos = stock_engine:finish(Eng1),
    ?assertEqual(ok, stock:check(Infos)),
    {Pids, filename:join(Out, "history-0.tsv")}.

read(Path) ->
    {ok, B} = file:read_file(Path),
    B.

canon(Bin) ->
    [Header | Lines] = binary:split(Bin, <<"\n">>, [global, trim]),
    Keyed = [begin
                 [Seq, Store | _] = binary:split(L, <<"\t">>, [global]),
                 {binary_to_integer(Store), binary_to_integer(Seq), L}
             end || L <- Lines],
    iolist_to_binary([[Header, $\n] | [[L, $\n] || {_, _, L} <- lists:sort(Keyed)]]).

history_test() ->
    {_, H} = run("history", [events()]),
    ?assertEqual(read(filename:join(dir(), "expected_history.tsv")), canon(read(H))).

balance_test() ->
    Es = events(),
    lists:foreach(
      fun({At, File}) ->
              {ok, Eng} = stock_engine:new(1, none),
              Eng1 = stock_engine:ingest(Es, Eng),
              Out = filename:join(tmp("balance"), File),
              ok = stock:write_balance(stock_engine:tabs(Eng1), At, Out),
              ?assertEqual(read(filename:join(dir(), "expected_" ++ File)), read(Out))
      end,
      [{?END, "balance_end.csv"}, {?MID, "balance_mid.csv"}]).

idempotent_test() ->
    Es = events(),
    {_, H} = run("twice", [Es, Es]),
    ?assertEqual(read(filename:join(dir(), "expected_history.tsv")), canon(read(H))).

append_only_test() ->
    Es = events(),
    {A, B} = lists:split(length(Es) div 2, Es),
    {_, H1} = run("first", [A]),
    First = read(H1),
    {_, H2} = run("split", [A, B]),
    Whole = read(H2),
    ?assertEqual(First, binary:part(Whole, 0, byte_size(First))),
    ?assertEqual(read(filename:join(dir(), "expected_history.tsv")), canon(Whole)).


ev(Id, Txn, Store, Jan, Strat, Stored, Calc, Qty) ->
    #ev{id = Id, store = Store, jan = Jan, txn = Txn, type = <<"t">>, strat = Strat, prio = 0,
        stored = Stored, etime = Calc, atime = Calc, ctime = Calc, qty = Qty}.

applied_at_test() ->
    {ok, Eng} = stock_engine:new(1, none),
    T1 = <<"2026-11-16T10:00:00.000000000Z">>,
    T2 = <<"2026-11-16T11:00:00.000000000Z">>,
    A = ev(<<"a#0">>, <<"a">>, 101, <<"2002">>, 1, store, T1, -1000),
    V = ev(<<"v#0">>, <<"v">>, 101, <<"2003">>, 5, vendor, T1, 5000),
    Before = os:system_time(nanosecond),
    Eng1 = stock_engine:ingest([A, V], Eng),
    After = os:system_time(nanosecond),
    A1 = stock_engine:applied_at(101, <<"2002">>, Eng1),
    ?assert(A1 >= Before andalso A1 =< After),
    ?assertEqual(0, stock_engine:applied_at(101, <<"2003">>, Eng1)),
    ?assertEqual(0, stock_engine:applied_at(101, <<"9999">>, Eng1)),
    ?assertEqual(0, stock_engine:applied_at(999, <<"2002">>, Eng1)),
    stock_engine:ingest([A], Eng1),
    ?assertEqual(A1, stock_engine:applied_at(101, <<"2002">>, Eng1)),
    B = ev(<<"b#0">>, <<"b">>, 101, <<"2002">>, 1, store, T2, -1000),
    stock_engine:ingest([B], Eng1),
    ?assert(stock_engine:applied_at(101, <<"2002">>, Eng1) > A1).

schedule_header_only_test() ->
    ?assertEqual({error, "schedule has no groups"}, stock_bench:parse_schedule(<<"count\toffset_ns\n">>)),
    ?assertEqual({error, "schedule has no groups"}, stock_bench:parse_schedule(<<>>)).

schedule_parse_test() ->
    ?assertEqual({ok, [{3, 0}, {2, 1000}]}, stock_bench:parse_schedule(<<"count\toffset_ns\n3\t0\n\n2\t1000\n">>)),
    ?assertMatch({error, _}, stock_bench:parse_schedule(<<"count\toffset_ns\n3\n">>)),
    ?assertMatch({error, _}, stock_bench:parse_schedule(<<"count\toffset_ns\nx\t1\n">>)).

bounds_test() ->
    B = stock_metrics:lat_bounds(),
    ?assertEqual(161, length(B)),
    ?assertEqual(1000, lists:nth(1, B)),
    ?assertEqual(1120, lists:nth(2, B)),
    ?assertEqual(1000000000, lists:nth(121, B)),
    ?assertEqual(100000000000, lists:last(B)),
    ?assertEqual(B, lists:sort(B)).

bins_test() ->
    Cases = [{-5, 0}, {0, 0}, {1000, 0}, {1001, 1}, {1120, 1}, {1121, 2}, {999999999, 120},
             {1000000000, 120}, {1000000001, 121}, {100000000000, 160}, {100000000001, 161}],
    lists:foreach(fun({V, Bin}) -> ?assertEqual(Bin, stock_metrics:bin_of(V)) end, Cases).

json_string_test() ->
    Out = iolist_to_binary(stock_metrics:json_string(<<"a\"b\\c\td\ne\r\1f">>)),
    ?assertEqual(<<"\"a\\\"b\\\\c\\td\\ne\\r\\u0001f\"">>, Out).

metrics_finish_twice_test() ->
    Path = filename:join(tmp("metrics-twice"), "m.jsonl"),
    file:delete(Path),
    Cfg = #{argv => ["bench"], rate => none, replicate => 1, total => 0},
    {ok, M} = stock_metrics:start(Path, Cfg),
    stock_metrics:attach(M, 1),
    stock_metrics:begin_run(M, erlang:monotonic_time(nanosecond)),
    ?assertEqual(ok, stock_metrics:finish(M, false)),
    ?assertEqual({error, already_finished}, stock_metrics:finish(M, false)),
    {ok, Bin} = file:read_file(Path),
    ?assertNotEqual(nomatch, binary:match(Bin, <<"\"status\":\"error\"">>)).

due_total_test() ->
    G = [{3, 0}, {7, 1000000000}, {1, 2000000000}],
    ?assertEqual(0, stock_metrics:due_total([], 4.0, 5)),
    ?assertEqual(3, stock_metrics:due_total(G, 4.0, 0)),
    ?assertEqual(3, stock_metrics:due_total(G, 4.0, 249999999)),
    ?assertEqual(10, stock_metrics:due_total(G, 4.0, 250000000)),
    ?assertEqual(11, stock_metrics:due_total(G, 4.0, 9000000000)).

lat_json_test() ->
    ?assertEqual("null", lat_json([])),
    ?assertEqual("null", lat_json([[], []])),
    ?assertEqual("{\"p50_us\":3.0,\"p99_us\":5.0,\"max_us\":5.0}", lat_json([[5000, 1000], [], [3000, 2000, 4000]])).

lat_json_beyond_tuple_limit_test_() ->
    {timeout, 180, fun() ->
        Parts = [lists:duplicate(2200000, K * 1000) || K <- lists:seq(1, 8)],
        ?assert(lists:sum([length(P) || P <- Parts]) > 16777215),
        ?assertEqual("{\"p50_us\":5.0,\"p99_us\":8.0,\"max_us\":8.0}", lat_json(Parts))
    end}.

lat_json(Parts) ->
    lists:flatten(stock_bench:lat_json(Parts)).
