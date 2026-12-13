-module(stock_event).
-include("stock.hrl").
-export([parse_file/1, parse/1, fmt_qty/1, valid_instant/1]).

-define(COLS, [<<"event_id">>, <<"store">>, <<"jan">>, <<"txn">>, <<"event_type">>, <<"strategy">>,
               <<"priority">>, <<"stored_at">>, <<"event_time">>, <<"arrival_time">>, <<"calc_time">>,
               <<"qty_milli">>, <<"expect_effective">>]).

parse_file(Path) ->
    case file:read_file(Path) of
        {ok, Bin} ->
            case parse(Bin) of
                {ok, Es} -> {ok, Es};
                {error, Msg} -> {error, io_lib:format("~s: ~s", [Path, Msg])}
            end;
        {error, R} ->
            {error, io_lib:format("~s: ~p", [Path, R])}
    end.

parse(Bin) ->
    [Header | Lines] = binary:split(Bin, <<"\n">>, [global]),
    case binary:split(strip_cr(Header), <<"\t">>, [global]) of
        ?COLS ->
            try {ok, lines(Lines, 2, [])}
            catch throw:{parse_error, N, What} ->
                {error, io_lib:format("line ~p: ~s", [N, What])}
            end;
        _ ->
            {error, "bad header"}
    end.

strip_cr(B) ->
    case byte_size(B) of
        0 -> B;
        S ->
            case binary:last(B) of
                $\r -> binary:part(B, 0, S - 1);
                _ -> B
            end
    end.

lines([], _N, Acc) ->
    lists:reverse(Acc);
lines([L | T], N, Acc) ->
    case string:trim(L) of
        <<>> -> lines(T, N + 1, Acc);
        _ -> lines(T, N + 1, [line(L, N) | Acc])
    end.

line(L, N) ->
    case binary:split(L, <<"\t">>, [global]) of
        [Id, Store, Jan, Txn, Type, Strat, Prio, Stored, ET, AT, CT, Qty, _Exp] ->
            #ev{id = binary:copy(Id),
                store = int(Store, N, "bad store"),
                jan = binary:copy(Jan),
                txn = binary:copy(Txn),
                type = binary:copy(Type),
                strat = strategy(Strat, N),
                prio = int(Prio, N, "bad priority"),
                stored = stored(Stored, N),
                etime = ts(ET, N),
                atime = ts(AT, N),
                ctime = ts(CT, N),
                qty = int(Qty, N, "bad qty_milli")};
        _ ->
            throw({parse_error, N, "wrong column count"})
    end.

int(B, N, What) ->
    try binary_to_integer(B)
    catch error:badarg -> throw({parse_error, N, What})
    end.

strategy(B, N) ->
    case int(B, N, "bad strategy") of
        S when S >= 1, S =< 5 -> S;
        _ -> throw({parse_error, N, "bad strategy"})
    end.

stored(<<"store">>, _) -> store;
stored(<<"vendor">>, _) -> vendor;
stored(<<"center">>, _) -> center;
stored(_, N) -> throw({parse_error, N, "bad stored_at"}).

ts(B, N) ->
    case byte_size(B) =:= 30 andalso binary:last(B) =:= $Z of
        true -> binary:copy(B);
        false -> throw({parse_error, N, "bad timestamp"})
    end.

fmt_qty(Milli) ->
    Sign = case Milli < 0 of true -> <<"-">>; false -> <<>> end,
    A = abs(Milli),
    Frac = integer_to_binary(A rem 1000),
    Pad = binary:copy(<<"0">>, 3 - byte_size(Frac)),
    [Sign, integer_to_binary(A div 1000), $., Pad, Frac].

valid_instant(B) when byte_size(B) =:= 30 ->
    valid_instant(B, 0);
valid_instant(_) ->
    false.

valid_instant(B, 30) when is_binary(B) -> true;
valid_instant(B, I) ->
    C = binary:at(B, I),
    Ok = case I of
             4 -> C =:= $-;
             7 -> C =:= $-;
             10 -> C =:= $T;
             13 -> C =:= $:;
             16 -> C =:= $:;
             19 -> C =:= $.;
             29 -> C =:= $Z;
             _ -> C >= $0 andalso C =< $9
         end,
    Ok andalso valid_instant(B, I + 1).
