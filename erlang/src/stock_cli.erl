-module(stock_cli).
-export([main/0]).

-record(args, {ins = [], out, at, shards, replicate = 1, rate = none, fsync = false, chunk = 4096, queue = 256,
               schedule, speed = 1.0, metrics_out}).

die(Msg) ->
    io:format(standard_error, "~s~n", [Msg]),
    erlang:halt(2).

main() ->
    Argv = [binary_to_list(unicode:characters_to_binary(A)) || A <- init:get_plain_arguments()],
    case Argv of
        [] -> die("usage: stock-erl ingest|balance|bench ...");
        [Cmd | Rest] -> run(Cmd, parse_args(Rest, #args{}))
    end.

num(S, What) ->
    try list_to_integer(S)
    catch error:badarg ->
        try list_to_float(S)
        catch error:badarg -> die("bad " ++ What)
        end
    end.

int(S, What) ->
    try list_to_integer(S)
    catch error:badarg -> die("bad " ++ What)
    end.

parse_args([], A) ->
    A#args{ins = lists:reverse(A#args.ins)};
parse_args(["--fsync" | T], A) ->
    parse_args(T, A#args{fsync = true});
parse_args([K], _) ->
    die("missing value for " ++ K);
parse_args(["--in", V | T], A) -> parse_args(T, A#args{ins = [V | A#args.ins]});
parse_args(["--out", V | T], A) -> parse_args(T, A#args{out = V});
parse_args(["--at", V | T], A) -> parse_args(T, A#args{at = V});
parse_args(["--shards", V | T], A) -> parse_args(T, A#args{shards = int(V, "--shards")});
parse_args(["--replicate", V | T], A) -> parse_args(T, A#args{replicate = int(V, "--replicate")});
parse_args(["--chunk", V | T], A) -> parse_args(T, A#args{chunk = int(V, "--chunk")});
parse_args(["--queue", V | T], A) ->
    case int(V, "--queue") of
        Q when Q >= 1 -> parse_args(T, A#args{queue = Q});
        _ -> die("bad --queue")
    end;
parse_args(["--metrics-out", V | T], A) -> parse_args(T, A#args{metrics_out = V});
parse_args(["--schedule", V | T], A) -> parse_args(T, A#args{schedule = V});
parse_args(["--speed", V | T], A) -> parse_args(T, A#args{speed = num(V, "--speed") * 1.0});
parse_args(["--rate", V | T], A) -> parse_args(T, A#args{rate = num(V, "--rate") * 1.0});
parse_args([K | _], _) -> die("unknown option " ++ K).

load(Path) ->
    case stock_event:parse_file(Path) of
        {ok, Es} -> Es;
        {error, Msg} -> die(lists:flatten(Msg))
    end.

run(Cmd, #args{ins = []}) when Cmd =:= "ingest"; Cmd =:= "balance"; Cmd =:= "bench" ->
    die("--in is required");
run("ingest", #args{out = undefined}) ->
    die("--out is required");
run("ingest", A) ->
    Eng = new_engine(shards(A), A#args.out),
    Eng1 = lists:foldl(fun(P, E) -> stock_engine:ingest(load(P), E) end, Eng, A#args.ins),
    finish(Eng1),
    erlang:halt(0);
run("balance", #args{at = undefined}) ->
    die("--at is required");
run("balance", #args{out = undefined}) ->
    die("--out is required");
run("balance", A) ->
    case stock_event:valid_instant(list_to_binary(A#args.at)) of
        true -> ok;
        false -> die("--at must look like 2026-11-16T14:59:59.000000000Z")
    end,
    Eng = new_engine(shards(A), none),
    Eng1 = lists:foldl(fun(P, E) -> stock_engine:ingest(load(P), E) end, Eng, A#args.ins),
    finish(Eng1),
    case stock:write_balance(stock_engine:tabs(Eng1), list_to_binary(A#args.at), A#args.out) of
        ok -> erlang:halt(0);
        {error, R} -> die(io_lib:format("~p", [R]))
    end;
run("bench", A) ->
    At = case A#args.at of undefined -> <<"2026-11-16T14:59:59.000000000Z">>; V -> list_to_binary(V) end,
    Out = case A#args.out of undefined -> "/tmp/stock-proto/bench-out"; O -> O end,
    Events = load(hd(A#args.ins)),
    Schedule = load_schedule(A#args.schedule),
    Metrics = start_metrics(A, length(Events), Schedule),
    Chunk = case {Metrics, A#args.rate} of
                {undefined, _} -> A#args.chunk;
                {_, none} -> A#args.chunk;
                _ -> 1
            end,
    Opts = #{replicate => max(1, A#args.replicate), shards => shards(A), rate => A#args.rate, out => Out,
             at => At, fsync => A#args.fsync, queries => 10000, chunk => Chunk, queue => A#args.queue,
             schedule => Schedule, speed => case A#args.speed > 0 of true -> A#args.speed; false -> 1.0 end,
             metrics => Metrics},
    case stock_bench:run(Events, Opts) of
        {ok, Line, MxRes} ->
            io:format("~s~n", [Line]),
            case MxRes of
                {error, R} -> die("error: metrics-out: " ++ reason(R));
                _ -> erlang:halt(0)
            end;
        {error, Msg} ->
            case Metrics of
                undefined -> ok;
                _ -> stock_metrics:finish(Metrics, false)
            end,
            die(lists:flatten(Msg))
    end;
run(_, _) ->
    die("unknown command").

reason(R) when is_atom(R) ->
    case file:format_error(R) of
        "unknown POSIX error" ++ _ -> atom_to_list(R);
        Msg -> Msg
    end;
reason(R) ->
    lists:flatten(io_lib:format("~p", [R])).

start_metrics(#args{metrics_out = undefined}, _, _) ->
    undefined;
start_metrics(#args{schedule = S, rate = R}, _, _) when S =/= undefined, R =/= none ->
    die("error: --metrics-out with --schedule cannot be combined with --rate");
start_metrics(#args{metrics_out = Path} = A, N, Schedule) ->
    Speed = case A#args.speed > 0 of true -> A#args.speed; false -> 1.0 end,
    Cfg = #{argv => init_argv(), rate => A#args.rate, replicate => max(1, A#args.replicate),
            total => N * max(1, A#args.replicate), groups => Schedule, speed => Speed},
    case stock_metrics:start(Path, Cfg) of
        {ok, Pid} -> Pid;
        {error, R} -> die("error: " ++ reason(R))
    end.

init_argv() ->
    [binary_to_list(unicode:characters_to_binary(A)) || A <- init:get_plain_arguments()].

load_schedule(undefined) ->
    undefined;
load_schedule(Path) ->
    case file:read_file(Path) of
        {ok, Bin} ->
            case stock_bench:parse_schedule(Bin) of
                {ok, Groups} -> Groups;
                {error, Msg} -> die(lists:flatten(Msg))
            end;
        {error, R} ->
            die(io_lib:format("~s: ~p", [Path, R]))
    end.

shards(#args{shards = undefined}) -> erlang:system_info(schedulers_online);
shards(#args{shards = N}) -> N.

new_engine(N, Out) ->
    case stock_engine:new(N, Out) of
        {ok, E} -> E;
        {error, R} -> die(io_lib:format("~p", [R]))
    end.

finish(Eng) ->
    case stock:check(stock_engine:finish(Eng)) of
        ok -> ok;
        {error, Msg} -> die(lists:flatten(Msg))
    end.
