package stock

import java.io.BufferedWriter
import java.io.FileOutputStream
import java.io.OutputStreamWriter
import java.util.concurrent.ArrayBlockingQueue

class Row(val id: String, val qty: Long, val calc: String, val later: Int)

class JanState {
    var rows = ArrayList<Row>()
    var appliedNs = 0L

    private fun lowerBound(calc: String, later: Int, id: String): Int {
        var lo = 0
        var hi = rows.size
        while (lo < hi) {
            val mid = (lo + hi) ushr 1
            val r = rows[mid]
            val less = when {
                r.calc != calc -> r.calc < calc
                r.later != later -> r.later < later
                else -> r.id < id
            }
            if (less) lo = mid + 1 else hi = mid
        }
        return lo
    }

    fun insert(r: Row) {
        rows.add(lowerBound(r.calc, r.later, r.id), r)
    }

    fun remove(e: Event) {
        val later = if (e.isSet()) 0 else 1
        val i = lowerBound(e.calcTime, later, e.eventId)
        if (i < rows.size) {
            val r = rows[i]
            if (r.calc == e.calcTime && r.later == later && r.id == e.eventId && r.qty == e.qtyMilli) rows.removeAt(i)
        }
    }

    private fun sumUpTo(n: Int): Long {
        var total = 0L
        var i = n - 1
        while (i >= 0) {
            total += rows[i].qty
            if (rows[i].later == 0) break
            i--
        }
        return total
    }

    fun balanceAt(at: String): Long {
        var lo = 0
        var hi = rows.size
        while (lo < hi) {
            val mid = (lo + hi) ushr 1
            if (rows[mid].calc > at) hi = mid else lo = mid + 1
        }
        return sumUpTo(lo)
    }

    fun balance(): Long = sumUpTo(rows.size)
}

class TxnState {
    val events = ArrayList<Event>(2)
    var eff = BooleanArray(4)
}

class StoreState {
    val seen = HashSet<String>()
    val txns = HashMap<String, TxnState>()
    val jans = HashMap<String, JanState>()
    val hasStore = HashSet<String>()
    var seq = 0L
}

class LongBuf {
    var a = LongArray(1024)
    var n = 0

    fun add(v: Long) {
        if (n == a.size) a = a.copyOf(n * 2)
        a[n++] = v
    }
}

const val DEFAULT_QUEUE = 256
const val KIND_DATA = 0
const val KIND_FLUSH = 1
const val KIND_CLOSE = 2

class Batch(val kind: Int, val events: ArrayList<Event>?, val sent: Long, val due: Long)

class Shard(val id: Int, path: String, val record: Boolean, val mx: ShardMetrics? = null, queue: Int = DEFAULT_QUEUE) {
    val input = ArrayBlockingQueue<Batch>(queue)
    val free = ArrayBlockingQueue<ArrayList<Event>>(512)
    val done = ArrayBlockingQueue<Boolean>(1)
    val stores = HashMap<Int, StoreState>()
    val fos = FileOutputStream(path)
    val writer = BufferedWriter(OutputStreamWriter(fos, LATIN1), 1 shl 20)
    val sb = StringBuilder(512)
    var chars = CharArray(512)
    var effBuf = BooleanArray(16)
    var rows = 0L
    var bytes = 0L
    val lat = LongBuf()
    val latS = LongBuf()
    @Volatile
    var err: Throwable? = null
    val thread = Thread({ run() }, "shard-$id")

    init {
        writer.write(HISTORY_HEADER)
        bytes += HISTORY_HEADER.length
        mx?.addBytes(HISTORY_HEADER.length.toLong())
    }

    private fun fail(t: Throwable) {
        if (err == null) err = t
    }

    fun run() {
        while (true) {
            val b = input.take()
            when (b.kind) {
                KIND_CLOSE -> return
                KIND_FLUSH -> {
                    try {
                        writer.flush()
                    } catch (t: Throwable) {
                        fail(t)
                    }
                    done.put(true)
                }
                else -> {
                    val events = b.events!!
                    val count = events.size
                    var sales = 0L
                    try {
                        for (i in 0 until count) {
                            val ev = events[i]
                            one(ev)
                            if (ev.strategy == 1) sales++
                            if (b.sent != 0L && (record || mx != null)) {
                                val now = System.nanoTime()
                                if (record) {
                                    lat.add(now - b.sent)
                                    latS.add(now - b.due)
                                }
                                mx?.record(now - b.due, now - b.sent)
                            }
                        }
                    } catch (t: Throwable) {
                        fail(t)
                    }
                    if (mx != null) {
                        mx.addProcessed(count.toLong())
                        mx.addSales(sales)
                    }
                    events.clear()
                    free.offer(events)
                }
            }
        }
    }

    private fun timeIdGreater(a: Event, b: Event): Boolean {
        val c = a.eventTime.compareTo(b.eventTime)
        if (c != 0) return c > 0
        return a.eventId > b.eventId
    }

    private fun priorityGreater(a: Event, b: Event): Boolean {
        if (a.priority != b.priority) return a.priority > b.priority
        return timeIdGreater(a, b)
    }

    private fun computeEffective(events: ArrayList<Event>, n: Int, eff: BooleanArray) {
        var best2 = -1
        var best3 = -1
        var best4 = -1
        var best5 = -1
        for (i in 0 until n) {
            val e = events[i]
            eff[i] = false
            when (e.strategy) {
                1 -> eff[i] = true
                2 -> if (best2 < 0 || timeIdGreater(e, events[best2])) best2 = i
                3 -> if (best3 < 0 || timeIdGreater(e, events[best3])) best3 = i
                4 -> if (best4 < 0 || priorityGreater(e, events[best4])) best4 = i
                5 -> if (best5 < 0 || timeIdGreater(e, events[best5])) best5 = i
            }
        }
        if (best2 >= 0) eff[best2] = true
        if (best3 >= 0) eff[best3] = true else if (best4 >= 0) eff[best4] = true else if (best5 >= 0) eff[best5] = true
    }

    private fun one(e: Event) {
        val ss = stores.getOrPut(e.store) { StoreState() }
        if (!ss.seen.add(e.eventId)) return
        if (e.isStoreRow()) ss.hasStore.add(e.jan)
        val st = ss.txns.getOrPut(e.txn) { TxnState() }
        if (st.events.size > 0 && st.events[0].jan != e.jan && err == null) {
            err = IllegalStateException(
                "transaction ${e.txn} (store ${e.store}) has more than one JAN: ${st.events[0].jan}, ${e.jan}",
            )
        }
        st.events.add(e)
        val n = st.events.size
        if (st.eff.size < n) st.eff = st.eff.copyOf(2 * n)
        if (effBuf.size < n) effBuf = BooleanArray(2 * n)
        val oldEff = st.eff
        val newEff = effBuf
        computeEffective(st.events, n, newEff)
        val jan = ss.jans.getOrPut(e.jan) { JanState() }
        var changed = false
        for (i in 0 until n - 1) {
            if (oldEff[i] && !newEff[i] && st.events[i].isStoreRow()) {
                jan.remove(st.events[i])
                changed = true
            }
        }
        for (i in 0 until n) {
            if (newEff[i] && (i == n - 1 || !oldEff[i]) && st.events[i].isStoreRow()) {
                val x = st.events[i]
                jan.insert(Row(x.eventId, x.qtyMilli, x.calcTime, if (x.isSet()) 0 else 1))
                changed = true
            }
        }
        if (changed) jan.appliedNs = unixNanoNow()
        val bal = jan.balance()
        for (i in 0 until n - 1) {
            if (oldEff[i] && !newEff[i]) {
                val x = st.events[i]
                emit(ss, x, "cancel", -x.qtyMilli, e.arrivalTime, bal)
            }
        }
        for (i in 0 until n) {
            if (newEff[i] && (i == n - 1 || !oldEff[i])) {
                val x = st.events[i]
                emit(ss, x, if (x.isSet()) "set" else "apply", x.qtyMilli, e.arrivalTime, bal)
            }
        }
        System.arraycopy(newEff, 0, oldEff, 0, n)
    }

    private fun emit(ss: StoreState, x: Event, action: String, delta: Long, arrival: String, bal: Long) {
        ss.seq++
        val b = sb
        b.setLength(0)
        b.append(ss.seq).append('\t')
        b.append(x.store).append('\t')
        b.append(x.jan).append('\t')
        b.append(x.eventId).append('\t')
        b.append(x.txn).append('\t')
        b.append(x.eventType).append('\t')
        b.append(x.strategy).append('\t')
        b.append(action).append('\t')
        b.append(delta).append('\t')
        b.append(x.eventTime).append('\t')
        b.append(x.calcTime).append('\t')
        b.append(arrival).append('\t')
        b.append(STORED_NAMES[x.storedAt]).append('\t')
        b.append(bal).append('\n')
        val len = b.length
        if (chars.size < len) chars = CharArray(2 * len)
        b.getChars(0, len, chars, 0)
        try {
            writer.write(chars, 0, len)
        } catch (t: Throwable) {
            fail(t)
        }
        rows++
        bytes += len
        mx?.addRow(len.toLong())
    }
}

fun unixNanoNow(): Long {
    val t = java.time.Instant.now()
    return t.epochSecond * 1_000_000_000L + t.nano
}
