-module(stock_shard).
-include("stock.hrl").
-export([start/3, start/4, start/5, balance_of/1, call_balance/4, call_balances/2, call_keys/1, call_applied_at/3]).

-define(DEFAULT_ACK, 32).
-define(FLUSH_ROWS, 4096).

-record(st, {idx, parent, txns, rows = #{}, seqs = #{}, fd, buf = [], nbuf = 0,
             hrows = 0, err, lat = [], lat_s = [], handled = 0, mx, ack = ?DEFAULT_ACK}).

start(Idx, Out, Parent) ->
    start(Idx, Out, Parent, undefined).

start(Idx, Out, Parent, Mx) ->
    start(Idx, Out, Parent, Mx, ?DEFAULT_ACK).

start(Idx, Out, Parent, Mx, Ack) ->
    Ref = make_ref(),
    Pid = spawn_link(fun() -> init(Idx, Out, Parent, Ref, Mx, Ack) end),
    receive
        {ready, Ref, {ok, Tabs}} -> {ok, Pid, Tabs};
        {ready, Ref, {error, R}} -> {error, R}
    end.

init(Idx, Out, Parent, Ref, Mx, Ack) ->
    Txns = ets:new(txns, [set, protected]),
    case open(Out) of
        {ok, Fd} ->
            case Fd of
                none -> ok;
                _ -> stock_metrics:bytes(Mx, byte_size(?HIST_HEADER))
            end,
            Parent ! {ready, Ref, {ok, self()}},
            loop(#st{idx = Idx, parent = Parent, txns = Txns, fd = Fd, mx = Mx, ack = Ack});
        {error, R} ->
            Parent ! {ready, Ref, {error, R}}
    end.

open(none) ->
    {ok, none};
open(Path) ->
    case file:open(Path, [write, raw, binary]) of
        {ok, Fd} ->
            case file:write(Fd, ?HIST_HEADER) of
                ok -> {ok, Fd};
                {error, _} = E -> E
            end;
        {error, _} = E ->
            E
    end.

loop(S) ->
    receive
        {batch, Es} ->
            S1 = lists:foldl(fun one/2, S, Es),
            done(S1, Es),
            loop(acked(drain(S1)));
        {timed, Es} ->
            S1 = lists:foldl(fun one_timed/2, S, Es),
            done(S1, [E || {E, _, _} <- Es]),
            loop(acked(drain(S1)));
        {flush, From, Ref} ->
            S1 = do_write(S),
            From ! {flushed, Ref, S1#st.idx},
            loop(S1);
        {sync, From, Ref} ->
            S1 = do_sync(do_write(S)),
            From ! {flushed, Ref, S1#st.idx},
            loop(S1);
        {keys, From, Ref} ->
            From ! {keys, Ref, maps:keys(S#st.rows)},
            loop(S);
        {applied_at, From, Ref, Store, Jan} ->
            From ! {applied_at, Ref, applied_of(S#st.rows, {Store, Jan})},
            loop(S);
        {balance, From, Ref, Store, Jan, At} ->
            From ! {balance, Ref, balance_at(get_rows(S#st.rows, {Store, Jan}), At)},
            loop(S);
        {balances, From, Ref, At} ->
            From ! {balances, Ref, [{St, J, balance_at(get_rows(S#st.rows, {St, J}), At)}
                                    || {St, J} <- maps:keys(S#st.rows)]},
            loop(S);
        {finish, From, Ref} ->
            S1 = close(do_write(S)),
            From ! {finished, Ref, S1#st.idx,
                    #{err => S1#st.err, hrows => S1#st.hrows, lat => S1#st.lat, lat_s => S1#st.lat_s}},
            loop(S1#st{lat = [], lat_s = []})
    end.

close(#st{fd = none} = S) -> S;
close(#st{fd = Fd} = S) -> note(file:close(Fd), S#st{fd = none}).

acked(#st{handled = H, parent = P, idx = I, ack = Ack} = S) ->
    H1 = H + 1,
    case H1 rem Ack of
        0 -> P ! {ack, I, Ack};
        _ -> ok
    end,
    S#st{handled = H1}.

done(#st{mx = undefined}, _) ->
    ok;
done(#st{mx = Mx}, Es) ->
    stock_metrics:processed(Mx, length(Es), sales(Es)).

sales(Es) ->
    case Es of
        [] -> 0;
        _ -> length([E || #ev{strat = 1} = E <- Es])
    end.

one_timed({E, TIn, Due}, S) ->
    S1 = one(E, S),
    Now = erlang:monotonic_time(nanosecond),
    stock_metrics:record(S#st.mx, max(0, Now - Due), max(0, Now - TIn)),
    S1#st{lat = [max(0, Now - TIn) | S1#st.lat], lat_s = [max(0, Now - Due) | S1#st.lat_s]}.

one(#ev{store = Store, id = Id, jan = Jan, txn = Txn, stored = Stored, atime = Arr} = E, S) ->
    TK = {Store, Txn},
    {Events0, Old0} = case ets:lookup(S#st.txns, TK) of
                          [{_, Ev, Ef}] -> {Ev, Ef};
                          [] -> {[], []}
                      end,
    case lists:any(fun(#ev{id = I}) -> I =:= Id end, Events0) of
        true ->
            S;
        false ->
            Rows0 = case Stored of
                        store -> maps:update_with({Store, Jan}, fun(R) -> R end, {0, []}, S#st.rows);
                        _ -> S#st.rows
                    end,
            Events = Events0 ++ [E],
            Old = Old0 ++ [false],
            New = effective(Events),
            ets:insert(S#st.txns, {TK, strip(Events), New}),
            {Cancelled, Applied} = diff(Events, Old, New, [], []),
            Now = case lists:any(fun(#ev{stored = St}) -> St =:= store end, Cancelled ++ Applied) of
                      true -> os:system_time(nanosecond);
                      false -> 0
                  end,
            Rows1 = lists:foldl(fun(X, R) -> drop_row(R, Store, X, Now) end, Rows0, Cancelled),
            Rows2 = lists:foldl(fun(X, R) -> add_row(R, Store, X, Now) end, Rows1, Applied),
            S0 = S#st{rows = Rows2},
            case S0#st.fd of
                none ->
                    S0;
                _ ->
                    S1 = lists:foldl(fun(X, A) -> emit(A, cancel, X, Store, Arr) end, S0, Cancelled),
                    lists:foldl(fun(X, A) -> emit(A, apply, X, Store, Arr) end, S1, Applied)
            end
    end.

strip(Events) ->
    [E#ev{atime = undefined} || E <- Events].

diff([], [], [], C, A) ->
    {lists:reverse(C), lists:reverse(A)};
diff([E | Es], [true | Os], [false | Ns], C, A) ->
    diff(Es, Os, Ns, [E | C], A);
diff([E | Es], [false | Os], [true | Ns], C, A) ->
    diff(Es, Os, Ns, C, [E | A]);
diff([_ | Es], [_ | Os], [_ | Ns], C, A) ->
    diff(Es, Os, Ns, C, A).

effective(Events) ->
    {S2, S3, S4, S5, _} = lists:foldl(fun pick/2, {none, none, none, none, 1}, Events),
    Main = case {S3, S4, S5} of
               {none, none, none} -> none;
               {none, none, {_, I5}} -> I5;
               {none, {_, I4}, _} -> I4;
               {{_, I3}, _, _} -> I3
           end,
    I2 = case S2 of none -> none; {_, X2} -> X2 end,
    mark(Events, 1, I2, Main).

mark([], _, _, _) ->
    [];
mark([#ev{strat = 1} | T], I, I2, M) ->
    [true | mark(T, I + 1, I2, M)];
mark([_ | T], I, I2, M) ->
    [(I =:= I2 orelse I =:= M) | mark(T, I + 1, I2, M)].

pick(#ev{strat = 1}, {A, B, C, D, I}) ->
    {A, B, C, D, I + 1};
pick(#ev{strat = 2, etime = T, id = Id}, {S2, S3, S4, S5, I}) ->
    {better({{T, Id}, I}, S2), S3, S4, S5, I + 1};
pick(#ev{strat = 3, etime = T, id = Id}, {S2, S3, S4, S5, I}) ->
    {S2, better({{T, Id}, I}, S3), S4, S5, I + 1};
pick(#ev{strat = 4, prio = P, etime = T, id = Id}, {S2, S3, S4, S5, I}) ->
    {S2, S3, better({{P, T, Id}, I}, S4), S5, I + 1};
pick(#ev{etime = T, id = Id}, {S2, S3, S4, S5, I}) ->
    {S2, S3, S4, better({{T, Id}, I}, S5), I + 1}.

better(New, none) -> New;
better({K, _} = New, {BK, _} = Best) ->
    case K > BK of
        true -> New;
        false -> Best
    end.

order(#ev{strat = 2}) -> 0;
order(_) -> 1.

get_rows(Rows, Key) ->
    case Rows of
        #{Key := {_, L}} -> L;
        _ -> []
    end.

applied_of(Rows, Key) ->
    case Rows of
        #{Key := {Ns, _}} -> Ns;
        _ -> 0
    end.

drop_row(Rows, Store, #ev{stored = store, jan = Jan, ctime = C, id = Id} = X, Now) ->
    K = {Store, Jan},
    maps:put(K, {Now, delete_row(get_rows(Rows, K), C, order(X), Id)}, Rows);
drop_row(Rows, _, _, _) ->
    Rows.

add_row(Rows, Store, #ev{stored = store, jan = Jan, ctime = C, id = Id, qty = Q} = X, Now) ->
    K = {Store, Jan},
    maps:put(K, {Now, insert_row(get_rows(Rows, K), {C, order(X), Id, Q})}, Rows);
add_row(Rows, _, _, _) ->
    Rows.

insert_row([{C, O, I, _} = H | T], {C2, O2, I2, _} = R) when {C, O, I} > {C2, O2, I2} ->
    [H | insert_row(T, R)];
insert_row(L, R) ->
    [R | L].

delete_row([], _, _, _) -> [];
delete_row([{C, O, I, _} | T], C, O, I) -> T;
delete_row([H | T], C, O, I) -> [H | delete_row(T, C, O, I)].

balance_of(Rows) ->
    bal(Rows, 0).

bal([], T) -> T;
bal([{_, 0, _, Q} | _], T) -> T + Q;
bal([{_, _, _, Q} | R], T) -> bal(R, T + Q).

balance_at(Rows, At) ->
    balance_of(lists:dropwhile(fun({C, _, _, _}) -> C > At end, Rows)).

call_keys(Pid) ->
    Ref = make_ref(),
    Pid ! {keys, self(), Ref},
    receive {keys, Ref, K} -> K end.

call_applied_at(Pid, Store, Jan) ->
    Ref = make_ref(),
    Pid ! {applied_at, self(), Ref, Store, Jan},
    receive {applied_at, Ref, Ns} -> Ns end.

call_balance(Pid, Store, Jan, At) ->
    Ref = make_ref(),
    Pid ! {balance, self(), Ref, Store, Jan, At},
    receive {balance, Ref, B} -> B end.

call_balances(Pid, At) ->
    Ref = make_ref(),
    Pid ! {balances, self(), Ref, At},
    receive {balances, Ref, L} -> L end.

emit(S, Kind, #ev{jan = Jan, id = Id, txn = Txn, type = Type, strat = Strat, qty = Q, etime = ET,
                  ctime = CT, stored = Stored}, Store, Arr) ->
    Bal = balance_of(get_rows(S#st.rows, {Store, Jan})),
    Seq = maps:get(Store, S#st.seqs, 0) + 1,
    {Action, Delta} = case Kind of
                          cancel -> {<<"cancel">>, -Q};
                          apply when Strat =:= 2 -> {<<"set">>, Q};
                          apply -> {<<"apply">>, Q}
                      end,
    Row = [integer_to_binary(Seq), $\t, integer_to_binary(Store), $\t, Jan, $\t, Id, $\t, Txn, $\t,
           Type, $\t, integer_to_binary(Strat), $\t, Action, $\t, integer_to_binary(Delta), $\t,
           ET, $\t, CT, $\t, Arr, $\t, atom_to_binary(Stored), $\t, integer_to_binary(Bal), $\n],
    case S#st.mx of
        undefined -> ok;
        Mx -> stock_metrics:row(Mx, iolist_size(Row))
    end,
    S#st{seqs = maps:put(Store, Seq, S#st.seqs), buf = [Row | S#st.buf], nbuf = S#st.nbuf + 1,
         hrows = S#st.hrows + 1}.

drain(#st{nbuf = N} = S) when N >= ?FLUSH_ROWS -> do_write(S);
drain(S) -> S.

do_write(#st{fd = none} = S) ->
    S#st{buf = [], nbuf = 0};
do_write(#st{buf = []} = S) ->
    S;
do_write(#st{fd = Fd, buf = B} = S) ->
    note(file:write(Fd, lists:reverse(B)), S#st{buf = [], nbuf = 0}).

do_sync(#st{fd = none} = S) -> S;
do_sync(#st{fd = Fd} = S) -> note(file:sync(Fd), S).

note(ok, S) -> S;
note({error, R}, #st{err = undefined} = S) -> S#st{err = R};
note({error, _}, S) -> S.
