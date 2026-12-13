-record(ev, {id, store, jan, txn, type, strat, prio, stored, etime, atime, ctime, qty}).

-define(HIST_HEADER, <<"seq\tstore\tjan\tevent_id\ttxn\tevent_type\tstrategy\taction\tdelta_milli\tevent_time\tcalc_time\tarrival_time\tstored_at\tbalance_after_milli\n">>).
