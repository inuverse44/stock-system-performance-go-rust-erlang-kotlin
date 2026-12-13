package stock

import java.io.OutputStream
import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicLongArray
import java.util.concurrent.locks.LockSupport

const val NBINS = 162

private val LAT_MANTISSAS = longArrayOf(100, 112, 126, 141, 158, 178, 200, 224, 251, 282, 316, 355, 398, 447, 501, 562, 631, 708, 794, 891)

val LAT_BOUNDS: LongArray = buildLatBounds()

private fun buildLatBounds(): LongArray {
    val out = LongArray(NBINS - 1)
    var n = 0
    var pow = 10L
    for (e in 0 until 8) {
        for (m in LAT_MANTISSAS) out[n++] = m * pow
        pow *= 10
    }
    out[n] = 100_000_000_000L
    return out
}

fun binOf(v: Long): Int {
    var lo = 0
    var hi = LAT_BOUNDS.size
    while (lo < hi) {
        val mid = (lo + hi) ushr 1
        if (LAT_BOUNDS[mid] >= v) hi = mid else lo = mid + 1
    }
    return lo
}

private const val STRIDE = 16
private const val ACCEPTED = 1
private const val PROCESSED = 2
private const val SALES = 3
private const val ROWS = 4
private const val BYTES = 5

class ShardMetrics(rated: Boolean) {
    private val c = AtomicLongArray((BYTES + 2) * STRIDE)
    val sched = AtomicLongArray(if (rated) NBINS else 0)
    val ingest = AtomicLongArray(if (rated) NBINS else 0)
    @Volatile
    var maxSched = 0L
    @Volatile
    var maxIngest = 0L

    fun addAccepted(n: Long) { c.addAndGet(ACCEPTED * STRIDE, n) }

    fun addProcessed(n: Long) { c.addAndGet(PROCESSED * STRIDE, n) }

    fun addSales(n: Long) { c.addAndGet(SALES * STRIDE, n) }

    fun addRow(bytes: Long) {
        c.addAndGet(ROWS * STRIDE, 1)
        c.addAndGet(BYTES * STRIDE, bytes)
    }

    fun addBytes(n: Long) { c.addAndGet(BYTES * STRIDE, n) }

    fun accepted(): Long = c.get(ACCEPTED * STRIDE)

    fun processed(): Long = c.get(PROCESSED * STRIDE)

    fun sales(): Long = c.get(SALES * STRIDE)

    fun rows(): Long = c.get(ROWS * STRIDE)

    fun bytes(): Long = c.get(BYTES * STRIDE)

    fun record(schedNs: Long, ingestNs: Long) {
        if (sched.length() == 0) return
        if (schedNs > maxSched) maxSched = schedNs
        if (ingestNs > maxIngest) maxIngest = ingestNs
        sched.incrementAndGet(binOf(schedNs))
        ingest.incrementAndGet(binOf(ingestNs))
    }
}

class MetricsConfig(val argv: List<String>, val rate: Double, val replicate: Int, val totalEvents: Long, val groups: List<Group> = emptyList(), val speed: Double = 1.0)

class Metrics(private val out: OutputStream, private val cfg: MetricsConfig) {
    private var sm: Array<ShardMetrics> = emptyArray()
    private val started = CountDownLatch(1)
    private val gate = Any()
    private var begun = false
    private var startNs = 0L
    private var wallMs = 0L
    @Volatile
    private var stopped = false
    private var seq = 0L
    private var lastT = 0L
    @Volatile
    var error: Throwable? = null
        private set
    private var buf = StringBuilder(1 shl 16)
    private var finished = false
    private val gcBeans = ManagementFactory.getGarbageCollectorMXBeans()
    private val thread = Thread({ run() }, "metrics")

    init {
        thread.isDaemon = true
        thread.start()
    }

    fun attach(n: Int) {
        sm = Array(n) { ShardMetrics(rated()) }
    }

    fun shard(i: Int): ShardMetrics = sm[i]

    private val dueNs: LongArray
    private val dueCum: LongArray

    init {
        val sp = if (cfg.speed > 0) cfg.speed else 1.0
        dueNs = LongArray(cfg.groups.size)
        dueCum = LongArray(cfg.groups.size)
        var cum = 0L
        for (i in cfg.groups.indices) {
            cum += cfg.groups[i].count
            dueNs[i] = (cfg.groups[i].offsetNs / sp).toLong()
            dueCum[i] = cum
        }
    }

    fun scheduled(): Boolean = cfg.groups.isNotEmpty()

    fun rated(): Boolean = cfg.rate > 0 || scheduled()

    fun dueTotal(tns: Long): Long {
        var lo = 0
        var hi = dueNs.size
        while (lo < hi) {
            val mid = (lo + hi) ushr 1
            if (dueNs[mid] <= tns) lo = mid + 1 else hi = mid
        }
        return if (lo == 0) 0L else dueCum[lo - 1]
    }

    fun begin(start: Long) {
        synchronized(gate) {
            if (begun) return
            begun = true
            startNs = start
            wallMs = System.currentTimeMillis() - (System.nanoTime() - start) / 1_000_000
        }
        started.countDown()
    }

    private fun run() {
        while (!started.await(50, java.util.concurrent.TimeUnit.MILLISECONDS)) {
            if (stopped) return
        }
        writeStart()
        writeTick()
        var k = 1L
        while (true) {
            val target = startNs + k * 1_000_000_000L
            while (true) {
                if (stopped) return
                var d = target - System.nanoTime()
                if (d <= 0) break
                if (d > 200_000) {
                    if (d > 20_000_000) d = 20_000_000
                    LockSupport.parkNanos(d - 100_000)
                } else {
                    Thread.onSpinWait()
                }
            }
            writeTick()
            k++
        }
    }

    private fun emit() {
        buf.append('\n')
        try {
            out.write(buf.toString().toByteArray(StandardCharsets.UTF_8))
            out.flush()
        } catch (t: Throwable) {
            if (error == null) error = t
        }
        buf.setLength(0)
    }

    private fun str(s: String) {
        val b = buf
        b.append('"')
        for (ch in s) {
            when {
                ch == '"' -> b.append("\\\"")
                ch == '\\' -> b.append("\\\\")
                ch == '\n' -> b.append("\\n")
                ch == '\r' -> b.append("\\r")
                ch == '\t' -> b.append("\\t")
                ch.code < 0x20 -> b.append("\\u00").append("0123456789abcdef"[ch.code shr 4]).append("0123456789abcdef"[ch.code and 15])
                else -> b.append(ch)
            }
        }
        b.append('"')
    }

    private fun arr(v: LongArray) {
        buf.append('[')
        for (i in v.indices) {
            if (i > 0) buf.append(',')
            buf.append(v[i])
        }
        buf.append(']')
    }

    private fun writeStart() {
        val b = buf
        b.append("{\"v\":1,\"kind\":\"start\",\"lang\":\"kotlin\",\"runtime_version\":")
        str("java " + System.getProperty("java.version") + " kotlin " + KotlinVersion.CURRENT)
        b.append(",\"wall_start_unix_ms\":").append(wallMs)
        b.append(",\"interval_ns\":1000000000,\"shards\":").append(sm.size)
        b.append(",\"replicate\":").append(cfg.replicate)
        b.append(",\"rate\":")
        if (cfg.rate > 0) b.append(formatSpeed(cfg.rate)) else b.append("null")
        b.append(",\"schedule\":")
        if (scheduled()) {
            b.append("{\"groups\":").append(cfg.groups.size).append(",\"speed\":").append(formatSpeed(if (cfg.speed > 0) cfg.speed else 1.0)).append(",\"send\":\"group\"}")
        } else {
            b.append("null")
        }
        b.append(",\"chunk\":")
        if (scheduled()) b.append("null") else b.append(if (cfg.rate > 0) 1 else 2048)
        b.append(",\"total_events\":").append(cfg.totalEvents)
        b.append(",\"lat_bounds_ns\":")
        arr(LAT_BOUNDS)
        b.append(",\"argv\":[")
        for (i in cfg.argv.indices) {
            if (i > 0) b.append(',')
            str(cfg.argv[i])
        }
        b.append("]}")
        emit()
    }

    private fun writeTick() {
        val n = sm.size
        val acc = LongArray(n)
        val proc = LongArray(n)
        val sched = LongArray(NBINS)
        val ingest = LongArray(NBINS)
        var sales = 0L
        var rows = 0L
        var bytes = 0L
        val rated = rated()
        for (i in 0 until n) {
            val s = sm[i]
            sales += s.sales()
            proc[i] = s.processed()
            if (rated) {
                for (j in 0 until NBINS) {
                    sched[j] += s.sched.get(j)
                    ingest[j] += s.ingest.get(j)
                }
            }
            acc[i] = s.accepted()
            rows += s.rows()
            bytes += s.bytes()
        }
        val tns = System.nanoTime() - startNs
        var accT = 0L
        var procT = 0L
        val queue = LongArray(n)
        for (i in 0 until n) {
            accT += acc[i]
            procT += proc[i]
            queue[i] = acc[i] - proc[i]
        }
        var gcCount = 0L
        var gcMs = 0L
        for (g in gcBeans) {
            gcCount += maxOf(g.collectionCount, 0)
            gcMs += maxOf(g.collectionTime, 0)
        }
        val rtm = Runtime.getRuntime()
        val b = buf
        b.append("{\"v\":1,\"kind\":\"tick\",\"seq\":").append(seq)
        seq++
        b.append(",\"t_ns\":").append(tns)
        b.append(",\"due_total\":")
        if (rated) {
            var due = if (scheduled()) dueTotal(tns) else (tns.toDouble() * cfg.rate / 1e9).toLong() + 1
            if (due > cfg.totalEvents) due = cfg.totalEvents
            b.append(due)
        } else {
            b.append("null")
        }
        b.append(",\"accepted_total\":").append(accT)
        b.append(",\"processed_total\":").append(procT)
        b.append(",\"processed_sales_total\":").append(sales)
        b.append(",\"shard_accepted_total\":")
        arr(acc)
        b.append(",\"shard_processed_total\":")
        arr(proc)
        b.append(",\"shard_queue_len\":")
        arr(queue)
        b.append(",\"history_rows_total\":").append(rows)
        b.append(",\"history_bytes_total\":").append(bytes)
        b.append(",\"lat_sched_hist\":")
        if (rated) arr(sched) else b.append("null")
        b.append(",\"lat_ingest_hist\":")
        if (rated) arr(ingest) else b.append("null")
        b.append(",\"rt\":{\"gc_count_total\":").append(gcCount)
        b.append(",\"gc_time_total_ns\":").append(gcMs * 1_000_000L)
        b.append(",\"heap_used_bytes\":").append(rtm.totalMemory() - rtm.freeMemory())
        b.append("}}")
        emit()
        lastT = tns
    }

    fun finish(ok: Boolean): Throwable? {
        synchronized(gate) {
            if (finished) return error
            finished = true
        }
        begin(System.nanoTime())
        stopped = true
        LockSupport.unpark(thread)
        thread.join()
        if (seq == 0L) writeStart()
        writeTick()
        val status = if (!ok || error != null) "error" else "ok"
        var maxS = 0L
        var maxI = 0L
        for (s in sm) {
            if (s.maxSched > maxS) maxS = s.maxSched
            if (s.maxIngest > maxI) maxI = s.maxIngest
        }
        val b = buf
        b.append("{\"v\":1,\"kind\":\"end\",\"status\":\"").append(status).append("\",\"t_ns\":").append(lastT)
        b.append(",\"ticks\":").append(seq)
        if (rated()) {
            b.append(",\"lat_sched_max_ns\":").append(maxS)
            b.append(",\"lat_ingest_max_ns\":").append(maxI)
        } else {
            b.append(",\"lat_sched_max_ns\":null,\"lat_ingest_max_ns\":null")
        }
        b.append('}')
        emit()
        try {
            out.close()
        } catch (t: Throwable) {
            if (error == null) error = t
        }
        return error
    }
}

fun openMetricsFile(path: String): OutputStream =
    Files.newOutputStream(Path.of(path), StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)
