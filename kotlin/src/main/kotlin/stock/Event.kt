package stock

import java.nio.charset.StandardCharsets

val EVENT_COLUMNS = listOf(
    "event_id", "store", "jan", "txn", "event_type", "strategy", "priority",
    "stored_at", "event_time", "arrival_time", "calc_time", "qty_milli",
    "expect_effective",
)

const val HISTORY_HEADER =
    "seq\tstore\tjan\tevent_id\ttxn\tevent_type\tstrategy\taction\tdelta_milli\tevent_time\tcalc_time\tarrival_time\tstored_at\tbalance_after_milli\n"

const val STORED_STORE = 0
val STORED_NAMES = arrayOf("store", "vendor", "center")

val LATIN1 = StandardCharsets.ISO_8859_1

class Event(
    val eventId: String,
    val store: Int,
    val jan: String,
    val txn: String,
    val eventType: String,
    val strategy: Int,
    val priority: Int,
    val storedAt: Int,
    val eventTime: String,
    val arrivalTime: String,
    val calcTime: String,
    val qtyMilli: Long,
) {
    fun isStoreRow(): Boolean = storedAt == STORED_STORE

    fun isSet(): Boolean = strategy == 2

    fun withStore(newStore: Int): Event =
        Event(eventId, newStore, jan, txn, eventType, strategy, priority, storedAt, eventTime, arrivalTime, calcTime, qtyMilli)
}

private fun validTs(s: String): Boolean = s.length == 30 && s[29] == 'Z'

private fun forEachLine(reader: java.io.Reader, action: (String, Boolean) -> Unit) {
    val buf = CharArray(1 shl 16)
    val cur = StringBuilder()
    while (true) {
        val n = reader.read(buf)
        if (n < 0) break
        var start = 0
        for (i in 0 until n) {
            if (buf[i] == '\n') {
                cur.append(buf, start, i - start)
                action(cur.toString(), true)
                cur.setLength(0)
                start = i + 1
            }
        }
        cur.append(buf, start, n - start)
    }
    if (cur.isNotEmpty()) action(cur.toString(), false)
}

fun parseEventsFrom(reader: java.io.Reader): ArrayList<Event> {
    val types = HashMap<String, String>()
    val events = ArrayList<Event>()
    val f = arrayOfNulls<String>(13)
    var lineNo = 0
    forEachLine(reader) { line, terminated ->
        lineNo++
        if (lineNo == 1) {
            if (!terminated) throw IllegalArgumentException("no header")
            if (line.trimEnd('\r') != EVENT_COLUMNS.joinToString("\t")) {
                throw IllegalArgumentException("bad header")
            }
            return@forEachLine
        }
        if (line.isBlank()) return@forEachLine
        val lineEnd = line.length
        var p = 0
        var n = 0
        while (n < 12) {
            val t = line.indexOf('\t', p)
            if (t < 0) break
            f[n] = line.substring(p, t)
            p = t + 1
            n++
        }
        if (n != 12) throw IllegalArgumentException("line $lineNo: expected 13 columns")
        f[12] = line.substring(p, lineEnd)
        val store = f[1]!!.toIntOrNull() ?: throw IllegalArgumentException("line $lineNo: store")
        val strategy = f[5]!!.toIntOrNull() ?: throw IllegalArgumentException("line $lineNo: strategy")
        val priority = f[6]!!.toIntOrNull() ?: throw IllegalArgumentException("line $lineNo: priority")
        val qty = f[11]!!.toLongOrNull() ?: throw IllegalArgumentException("line $lineNo: qty_milli")
        val stored = STORED_NAMES.indexOf(f[7]!!)
        if (stored < 0) throw IllegalArgumentException("line $lineNo: bad stored_at")
        if (!validTs(f[8]!!) || !validTs(f[9]!!) || !validTs(f[10]!!)) {
            throw IllegalArgumentException("line $lineNo: bad timestamp")
        }
        val typeName = f[4]!!
        val type = types.getOrPut(typeName) { typeName }
        events.add(
            Event(f[0]!!, store, f[2]!!, f[3]!!, type, strategy, priority, stored, f[8]!!, f[9]!!, f[10]!!, qty),
        )
    }
    if (lineNo == 0) throw IllegalArgumentException("no header")
    return events
}

fun parseEvents(data: String): ArrayList<Event> = parseEventsFrom(java.io.StringReader(data))

fun loadEvents(path: String): ArrayList<Event> =
    java.nio.file.Files.newBufferedReader(java.nio.file.Paths.get(path), LATIN1).use { parseEventsFrom(it) }
