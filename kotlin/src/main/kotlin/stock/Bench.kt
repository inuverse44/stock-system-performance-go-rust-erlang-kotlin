package stock

import java.io.File
import java.lang.management.ManagementFactory
import java.util.Random

class BenchConfig(
    val events: List<Event>,
    val replicate: Int,
    val shards: Int,
    val rate: Double,
    val dir: String,
    val fsync: Boolean,
    val queryAt: String,
    val queries: Int,
    val schedule: List<Group> = emptyList(),
    val speed: Double = 1.0,
    val metrics: Metrics? = null,
    val queue: Int = DEFAULT_QUEUE,
)

private fun percentile(sorted: LongArray, p: Double): Long {
    if (sorted.isEmpty()) return 0
    return sorted[((sorted.size - 1) * p).toInt()]
}

private fun jsonStr(s: String): String = "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\""

fun bench(c: BenchConfig): String {
    val replicate = if (c.replicate < 1) 1 else c.replicate
    File(c.dir).mkdirs()
    try {
        return benchRun(c, replicate)
    } finally {
        c.metrics?.finish(false)
    }
}

private fun benchRun(c: BenchConfig, replicate: Int): String {
    val eng = Engine(Options(c.shards, c.dir, c.rate > 0 || c.schedule.isNotEmpty(), c.fsync, c.metrics, c.queue))
    val stats = FeedStats()
    val all = ArrayList<Event>(c.events.size * replicate)
    for (ev in c.events) {
        for (k in 0 until replicate) all.add(if (k == 0) ev else ev.withStore(ev.store + 10000 * k))
    }
    System.gc()
    val gcBeans = ManagementFactory.getGarbageCollectorMXBeans()
    val gcCount0 = gcBeans.sumOf { it.collectionCount }
    val gcMs0 = gcBeans.sumOf { it.collectionTime }
    val wallStart = System.currentTimeMillis()
    val t0 = System.nanoTime()
    val sst = ScheduleStats()
    if (c.schedule.isNotEmpty()) {
        eng.ingestScheduled(all, c.schedule, c.speed, sst)
        stats.sent = sst.sent
    } else {
        eng.ingestPaced(all, 1, c.rate, stats)
    }
    eng.close()
    c.metrics?.finish(true)
    val elapsed = (System.nanoTime() - t0) / 1e9
    val gcCountMeasured = gcBeans.sumOf { it.collectionCount } - gcCount0
    val gcMsMeasured = gcBeans.sumOf { it.collectionTime } - gcMs0
    val sb = StringBuilder()
    sb.append("{\"lang\":\"kotlin\"")
    sb.append(",\"kotlin_version\":").append(jsonStr(KotlinVersion.CURRENT.toString()))
    sb.append(",\"java_version\":").append(jsonStr(System.getProperty("java.version")))
    sb.append(",\"java_vm\":").append(jsonStr(System.getProperty("java.vm.name") + " " + System.getProperty("java.vm.version")))
    sb.append(",\"num_cpu\":").append(Runtime.getRuntime().availableProcessors())
    sb.append(",\"max_heap_bytes\":").append(Runtime.getRuntime().maxMemory())
    sb.append(",\"input_events\":").append(c.events.size)
    sb.append(",\"replicate\":").append(replicate)
    sb.append(",\"shards\":").append(eng.shards.size)
    sb.append(",\"rate\":").append(c.rate)
    sb.append(",\"fsync\":").append(c.fsync)
    sb.append(",\"events_ingested\":").append(stats.sent)
    sb.append(",\"history_rows\":").append(eng.historyRows())
    sb.append(",\"history_bytes\":").append(eng.historyBytes())
    sb.append(",\"ingest_seconds\":").append(elapsed)
    sb.append(",\"events_per_sec\":").append(stats.sent / elapsed)
    var latP50 = 0L
    var latP99 = 0L
    var latMax = 0L
    var sP50 = 0L
    var sP99 = 0L
    var sMax = 0L
    if (c.rate > 0 || c.schedule.isNotEmpty()) {
        val lat = eng.latencies()
        lat.sort()
        latP50 = percentile(lat, 0.5)
        latP99 = percentile(lat, 0.99)
        if (lat.isNotEmpty()) latMax = lat[lat.size - 1]
        val ls = eng.latenciesSched()
        ls.sort()
        sP50 = percentile(ls, 0.5)
        sP99 = percentile(ls, 0.99)
        if (ls.isNotEmpty()) sMax = ls[ls.size - 1]
    }
    sb.append(",\"ingest_latency_p50_ns\":").append(latP50)
    sb.append(",\"ingest_latency_p99_ns\":").append(latP99)
    sb.append(",\"ingest_latency_max_ns\":").append(latMax)
    sb.append(",\"sched_latency_p50_ns\":").append(sP50)
    sb.append(",\"sched_latency_p99_ns\":").append(sP99)
    sb.append(",\"sched_latency_max_ns\":").append(sMax)
    sb.append(",\"dispatch_lag_max_ns\":").append(stats.maxLagNs)
    if (c.schedule.isNotEmpty()) {
        val lag = sst.lagNs.a.copyOf(sst.lagNs.n)
        lag.sort()
        val proc = sst.procNs.a.copyOf(sst.procNs.n)
        proc.sort()
        sb.append(",\"batches\":").append(lag.size)
        sb.append(",\"speed\":").append(formatSpeed(c.speed))
        sb.append(",\"batch_late_count\":").append(sst.lateCount)
        sb.append(",\"batch_lag_p50_ns\":").append(percentile(lag, 0.5))
        sb.append(",\"batch_lag_max_ns\":").append(lag[lag.size - 1])
        sb.append(",\"batch_proc_p50_ns\":").append(percentile(proc, 0.5))
        sb.append(",\"batch_proc_max_ns\":").append(proc[proc.size - 1])
    } else {
        sb.append(",\"batch_late_count\":0")
    }
    val keys = eng.keys()
    var qCount = 0
    var qP50 = 0L
    var qP99 = 0L
    if (keys.isNotEmpty() && c.queries > 0) {
        val rng = Random(1)
        val qs = LongArray(c.queries)
        for (i in qs.indices) {
            val k = keys[rng.nextInt(keys.size)]
            val q0 = System.nanoTime()
            eng.balance(k.store, k.jan, c.queryAt)
            qs[i] = System.nanoTime() - q0
        }
        qs.sort()
        qCount = qs.size
        qP50 = percentile(qs, 0.5)
        qP99 = percentile(qs, 0.99)
    }
    sb.append(",\"query_count\":").append(qCount)
    sb.append(",\"query_latency_p50_ns\":").append(qP50)
    sb.append(",\"query_latency_p99_ns\":").append(qP99)
    val rt = ManagementFactory.getRuntimeMXBean()
    sb.append(",\"jvm_start_to_measure_ms\":").append(wallStart - rt.startTime)
    sb.append(",\"jvm_input_args\":").append(jsonStr(rt.inputArguments.joinToString(" ")))
    var gcCount = 0L
    var gcMs = 0L
    val names = ArrayList<String>()
    for (g in ManagementFactory.getGarbageCollectorMXBeans()) {
        names.add(g.name)
        gcCount += g.collectionCount
        gcMs += g.collectionTime
    }
    sb.append(",\"gc_names\":").append(jsonStr(names.joinToString(",")))
    sb.append(",\"gc_count\":").append(gcCount)
    sb.append(",\"gc_time_ms\":").append(gcMs)
    sb.append(",\"gc_count_measured\":").append(gcCountMeasured)
    sb.append(",\"gc_time_ms_measured\":").append(gcMsMeasured)
    sb.append("}")
    return sb.toString()
}

fun formatSpeed(v: Double): String = if (v == Math.rint(v) && Math.abs(v) < 1e15) v.toLong().toString() else v.toString()
