package stock

import java.io.BufferedWriter
import java.io.File
import java.io.FileOutputStream
import java.io.OutputStreamWriter
import java.util.concurrent.locks.LockSupport

class Options(val shards: Int, val dir: String, val recordLatency: Boolean = false, val fsync: Boolean = false, val metrics: Metrics? = null, val queue: Int = DEFAULT_QUEUE)

class BalanceRow(val store: Int, val jan: String, var qty: Long = 0)

class FeedStats {
    var sent = 0L
    var maxLagNs = 0L
}

class EngineClosedException : IllegalStateException("engine is closed")

class Engine(val opts: Options) {
    val shards = ArrayList<Shard>()
    private val routes = HashMap<Int, Int>()
    private var closed = false

    init {
        val n = if (opts.shards > 0) opts.shards else Runtime.getRuntime().availableProcessors()
        File(opts.dir).mkdirs()
        opts.metrics?.attach(n)
        for (i in 0 until n) {
            val s = Shard(i, File(opts.dir, "history-$i.tsv").path, opts.recordLatency, opts.metrics?.shard(i), opts.queue)
            shards.add(s)
            s.thread.start()
        }
    }

    fun isClosed(): Boolean = closed

    fun routeOf(store: Int): Int = route(store)

    fun barrier() {
        for (s in shards) s.input.put(Batch(KIND_FLUSH, null, 0, 0))
        for (s in shards) s.done.take()
    }

    private fun route(store: Int): Int {
        val i = routes[store]
        if (i != null) return i
        val next = routes.size % shards.size
        routes[store] = next
        return next
    }

    fun ingest(events: List<Event>) = ingestPaced(events, 1, 0.0, null)

    fun ingestPaced(events: List<Event>, replicate: Int, rate: Double, stats: FeedStats?) {
        if (closed) throw EngineClosedException()
        val n = shards.size
        val paced = rate > 0
        val batchSize = if (paced) 1 else 2048
        val pending = Array(n) { ArrayList<Event>(batchSize) }
        fun flush(i: Int, now: Long, due: Long) {
            if (pending[i].isEmpty()) return
            opts.metrics?.shard(i)?.addAccepted(pending[i].size.toLong())
            shards[i].input.put(Batch(KIND_DATA, pending[i], now, due))
            pending[i] = shards[i].free.poll() ?: ArrayList(batchSize)
        }
        var start = 0L
        var interval = 0.0
        if (paced) {
            start = System.nanoTime()
            interval = 1e9 / rate
        }
        val mx = opts.metrics
        if (mx != null) {
            if (!paced) start = System.nanoTime()
            mx.begin(start)
        }
        var count = 0L
        for (idx in 0 until events.size) {
            for (k in 0 until replicate) {
                var ev = events[idx]
                if (k > 0) ev = ev.withStore(ev.store + 10000 * k)
                var now = 0L
                var due = 0L
                if (paced) {
                    due = start + (count * interval).toLong()
                    while (true) {
                        now = System.nanoTime()
                        val d = due - now
                        if (d <= 0) break
                        if (d > 100000) LockSupport.parkNanos(d - 50000)
                    }
                    val lag = now - due
                    if (stats != null && lag > stats.maxLagNs) stats.maxLagNs = lag
                }
                count++
                val si = route(ev.store)
                pending[si].add(ev)
                if (paced) flush(si, now, due) else if (pending[si].size >= batchSize) flush(si, 0, 0)
            }
        }
        for (i in 0 until n) flush(i, 0, 0)
        if (stats != null) stats.sent += count
        for (s in shards) s.input.put(Batch(KIND_FLUSH, null, 0, 0))
        for (s in shards) s.done.take()
    }

    fun close() {
        if (closed) return
        closed = true
        var first: Throwable? = null
        for (s in shards) s.input.put(Batch(KIND_CLOSE, null, 0, 0))
        for (s in shards) s.thread.join()
        for (s in shards) {
            try {
                s.writer.flush()
                if (opts.fsync) s.fos.fd.sync()
                s.writer.close()
            } catch (t: Throwable) {
                if (first == null) first = t
            }
            val e = s.err
            if (e != null && first == null) first = e
        }
        if (first != null) throw first
    }

    fun balance(store: Int, jan: String, at: String): Long {
        val si = routes[store] ?: return 0
        val j = shards[si].stores[store]?.jans?.get(jan) ?: return 0
        return j.balanceAt(at)
    }

    fun appliedAt(store: Int, jan: String): Long {
        val si = routes[store] ?: return 0
        val j = shards[si].stores[store]?.jans?.get(jan) ?: return 0
        return j.appliedNs
    }

    fun keys(): List<BalanceRow> {
        val res = ArrayList<BalanceRow>()
        for (s in shards) {
            for ((store, ss) in s.stores) {
                for (jan in ss.hasStore) res.add(BalanceRow(store, jan))
            }
        }
        res.sortWith { a, b -> if (a.store != b.store) a.store.compareTo(b.store) else a.jan.compareTo(b.jan) }
        return res
    }

    fun balances(at: String): List<BalanceRow> {
        val res = keys()
        for (r in res) r.qty = balance(r.store, r.jan, at)
        return res
    }

    fun historyRows(): Long = shards.sumOf { it.rows }

    fun historyBytes(): Long = shards.sumOf { it.bytes }

    fun latencies(): LongArray = collect { it.lat }

    fun latenciesSched(): LongArray = collect { it.latS }

    private fun collect(pick: (Shard) -> LongBuf): LongArray {
        val total = shards.sumOf { pick(it).n }
        val out = LongArray(total)
        var p = 0
        for (s in shards) {
            val b = pick(s)
            System.arraycopy(b.a, 0, out, p, b.n)
            p += b.n
        }
        return out
    }
}

fun formatQty(milli: Long): String {
    val sign = if (milli < 0) "-" else ""
    val m = Math.abs(milli)
    val frac = (m % 1000).toString().padStart(3, '0')
    return "$sign${m / 1000}.$frac"
}

fun writeBalance(path: String, rows: List<BalanceRow>, at: String) {
    BufferedWriter(OutputStreamWriter(FileOutputStream(path), LATIN1)).use { w ->
        w.write("store,jan,as_of,qty\n")
        for (r in rows) {
            w.write(r.store.toString())
            w.write(",")
            w.write(r.jan)
            w.write(",")
            w.write(at)
            w.write(",")
            w.write(formatQty(r.qty))
            w.write("\n")
        }
    }
}
