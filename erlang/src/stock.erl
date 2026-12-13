-module(stock).
-export([write_balance/3, check/1, balances/2]).

balances(Pids, At) ->
    Ref = make_ref(),
    lists:foreach(fun(P) -> P ! {balances, self(), Ref, At} end, Pids),
    lists:append([receive {balances, Ref, L} -> L end || _ <- Pids]).

write_balance(Pids, At, Path) ->
    All = lists:sort(balances(Pids, At)),
    Lines = [[integer_to_binary(S), $,, J, $,, At, $,, stock_event:fmt_qty(Q), $\n] || {S, J, Q} <- All],
    file:write_file(Path, [<<"store,jan,as_of,qty\n">> | Lines]).

check(Infos) ->
    check(Infos, 0).

check([], _) ->
    ok;
check([#{err := undefined} | T], I) ->
    check(T, I + 1);
check([#{err := E} | _], I) ->
    {error, io_lib:format("shard ~p: write failed: ~p", [I, E])}.
