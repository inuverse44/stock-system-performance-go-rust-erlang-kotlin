package stock

import java.util.concurrent.locks.LockSupport

class Group(val count: Int, val offsetNs: Long)

class ScheduleStats {
    var sent = 0L
    var lateCount = 0
    val lagNs = LongBuf()
    val procNs = LongBuf()
}

fun parseSchedule(text: String): List<Group> {
    val groups = ArrayList<Group>()
    val lines = text.split("\n")
    for (i in lines.indices) {
        val line = lines[i].trimEnd('\r')
        if (line.isEmpty() || i == 0) continue
        val f = line.split("\t")
        if (f.size != 2) throw IllegalArgumentException("schedule line ${i + 1}: want 2 columns")
        val c = f[0].toIntOrNull()
        if (c == null || c < 0) throw IllegalArgumentException("schedule line ${i + 1}: bad count")
        val o = f[1].toLongOrNull()
        if (o == null || o < 0) throw IllegalArgumentException("schedule line ${i + 1}: bad offset")
        groups.add(Group(c, o))
    }
    if (groups.isEmpty()) throw IllegalArgumentException("schedule has no groups")
    return groups
}

fun Engine.ingestScheduled(events: List<Event>, groups: List<Group>, speed: Double, stats: ScheduleStats?) {
    if (isClosed()) throw EngineClosedException()
    var total = 0L
    for (g in groups) total += g.count
    if (total != events.size.toLong()) {
        throw IllegalArgumentException("schedule covers $total events, input has ${events.size}")
    }
    val sp = if (speed > 0) speed else 1.0
    val n = shards.size
    val start = System.nanoTime()
    opts.metrics?.begin(start)
    var pos = 0
    for (gi in groups.indices) {
        val g = groups[gi]
        val due = start + (g.offsetNs / sp).toLong()
        var now: Long
        while (true) {
            now = System.nanoTime()
            val d = due - now
            if (d <= 0) break
            if (d > 100000) LockSupport.parkNanos(d - 50000)
        }
        val pending = Array(n) { ArrayList<Event>() }
        for (k in pos until pos + g.count) {
            val ev = events[k]
            pending[routeOf(ev.store)].add(ev)
        }
        pos += g.count
        for (si in 0 until n) {
            if (pending[si].isNotEmpty()) {
                opts.metrics?.shard(si)?.addAccepted(pending[si].size.toLong())
                shards[si].input.put(Batch(KIND_DATA, pending[si], now, due))
            }
        }
        barrier()
        val done = System.nanoTime()
        if (stats != null) {
            stats.lagNs.add(done - due)
            stats.procNs.add(done - now)
            if (gi + 1 < groups.size && done > start + (groups[gi + 1].offsetNs / sp).toLong()) stats.lateCount++
            stats.sent += g.count
        }
    }
}
