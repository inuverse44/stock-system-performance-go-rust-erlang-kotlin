package stock

import java.io.File
import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class EngineTest {
    private val c6 = File("..", "testdata/c6")
    private val tEnd = "2026-11-16T23:59:59.000000000Z"
    private val tMid = "2026-11-16T12:30:00.000000000Z"

    private fun merged(dir: File): String {
        val lines = File(dir, "history-0.tsv").readText(LATIN1).split("\n").filter { it.isNotEmpty() }
        val body = lines.drop(1).sortedWith(compareBy({ it.split("\t")[1].toInt() }, { it.split("\t")[0].toLong() }))
        return (listOf(lines[0]) + body).joinToString("\n") + "\n"
    }

    private fun run(files: List<File>, dir: File): Engine {
        val eng = Engine(Options(1, dir.path))
        for (f in files) eng.ingest(loadEvents(f.path))
        eng.close()
        return eng
    }

    @Test
    fun historyMatchesExpected() {
        val dir = Files.createTempDirectory("kt-hist-").toFile()
        try {
            run(listOf(File(c6, "events.tsv")), dir)
            val got = merged(dir)
            assertEquals(File(c6, "expected_history.tsv").readText(LATIN1), got)
        } finally {
            dir.deleteRecursively()
        }
    }

    @Test
    fun balancesMatchExpected() {
        val dir = Files.createTempDirectory("kt-bal-").toFile()
        try {
            val eng = run(listOf(File(c6, "events.tsv")), dir)
            for ((name, at) in listOf("end" to tEnd, "mid" to tMid)) {
                val out = File(dir, "balance_$name.csv")
                writeBalance(out.path, eng.balances(at), at)
                assertEquals(File(c6, "expected_balance_$name.csv").readText(LATIN1), out.readText(LATIN1))
            }
        } finally {
            dir.deleteRecursively()
        }
    }

    @Test
    fun duplicateIngestAddsNothing() {
        val dir = Files.createTempDirectory("kt-dup-").toFile()
        try {
            val f = File(c6, "events.tsv")
            run(listOf(f, f), dir)
            val got = merged(dir)
            assertEquals(File(c6, "expected_history.tsv").readText(LATIN1), got)
        } finally {
            dir.deleteRecursively()
        }
    }

    @Test
    fun formatQtyKeepsSign() {
        assertEquals("-0.500", formatQty(-500))
        assertEquals("12.034", formatQty(12034))
    }

    @Test
    fun appliedAtIsLastApplyTime() {
        val header = "event_id\tstore\tjan\ttxn\tevent_type\tstrategy\tpriority\tstored_at\tevent_time\tarrival_time\tcalc_time\tqty_milli\texpect_effective\n"
        val vendorOnly = "v1#0\t101\t2001\tv1\torder\t5\t0\tvendor\t2026-11-16T10:00:00.000000000Z\t2026-11-17T00:00:01.000000000Z\t2026-11-16T10:00:00.000000000Z\t10000\t0\n"
        val first = "s1#0\t101\t2002\ts1\torder\t5\t0\tvendor\t2026-11-16T10:00:00.000000000Z\t2026-11-17T00:00:01.000000000Z\t2026-11-16T10:00:00.000000000Z\t10000\t0\n" +
            "s1#1\t101\t2002\ts1\tASN\t4\t10\tstore\t2026-11-16T11:00:00.000000000Z\t2026-11-17T00:00:02.000000000Z\t2026-11-16T11:00:00.000000000Z\t10000\t1\n"
        val later = "s2#0\t101\t2002\ts2\torder\t5\t0\tvendor\t2026-11-16T12:00:00.000000000Z\t2026-11-17T00:00:03.000000000Z\t2026-11-16T12:00:00.000000000Z\t5000\t0\n" +
            "s2#1\t101\t2002\ts2\tASN\t4\t10\tstore\t2026-11-16T13:00:00.000000000Z\t2026-11-17T00:00:04.000000000Z\t2026-11-16T13:00:00.000000000Z\t5000\t1\n"
        val dir = Files.createTempDirectory("kt-applied-").toFile()
        try {
            val eng = Engine(Options(1, dir.path))
            val t0 = unixNanoNow()
            eng.ingest(parseEvents(header + vendorOnly + first))
            val t1 = unixNanoNow()
            val a1 = eng.appliedAt(101, "2002")
            assertTrue(a1 in t0..t1, "applied_at $a1 not in [$t0, $t1]")
            assertEquals(0L, eng.appliedAt(101, "2001"))
            assertEquals(0L, eng.appliedAt(999, "2002"))
            eng.ingest(parseEvents(header + first))
            assertEquals(a1, eng.appliedAt(101, "2002"))
            eng.ingest(parseEvents(header + later))
            assertTrue(eng.appliedAt(101, "2002") > a1)
            eng.close()
        } finally {
            dir.deleteRecursively()
        }
    }

    @Test
    fun parseScheduleReadsGroups() {
        val g = parseSchedule("count\toffset_ns\n3\t0\n2\t1000000000\n\n")
        assertEquals(listOf(3, 2), g.map { it.count })
        assertEquals(listOf(0L, 1000000000L), g.map { it.offsetNs })
        assertFailsWith<IllegalArgumentException> { parseSchedule("count\toffset_ns\n1\n") }
        assertFailsWith<IllegalArgumentException> { parseSchedule("count\toffset_ns\n-1\t0\n") }
        assertFailsWith<IllegalArgumentException> { parseSchedule("count\toffset_ns\n1\tx\n") }
    }

    @Test
    fun scheduledIngestMatchesExpectedHistory() {
        val dir = Files.createTempDirectory("kt-sched-").toFile()
        try {
            val events = loadEvents(File(c6, "events.tsv").path)
            val half = events.size / 2
            val groups = listOf(Group(half, 0L), Group(events.size - half, 2000000L))
            val eng = Engine(Options(1, dir.path, true))
            val st = ScheduleStats()
            eng.ingestScheduled(events, groups, 1.0, st)
            eng.close()
            assertEquals(events.size.toLong(), st.sent)
            assertEquals(2, st.lagNs.n)
            assertEquals(File(c6, "expected_history.tsv").readText(LATIN1), merged(dir))
            assertEquals(events.size, eng.latencies().size)
        } finally {
            dir.deleteRecursively()
        }
    }

    @Test
    fun scheduleThatDoesNotCoverTheInputIsRejected() {
        val dir = Files.createTempDirectory("kt-sched-bad-").toFile()
        try {
            val events = loadEvents(File(c6, "events.tsv").path)
            val eng = Engine(Options(1, dir.path))
            assertFailsWith<IllegalArgumentException> { eng.ingestScheduled(events, listOf(Group(events.size - 1, 0L)), 1.0, null) }
            eng.close()
        } finally {
            dir.deleteRecursively()
        }
    }

    @Test
    fun headerOnlyScheduleIsRejected() {
        val e = assertFailsWith<IllegalArgumentException> { parseSchedule("count\toffset_ns\n") }
        assertEquals("schedule has no groups", e.message)
    }

    @Test
    fun speedIsFormattedWithoutTrailingZero() {
        assertEquals("2000", formatSpeed(2000.0))
        assertEquals("1", formatSpeed(1.0))
        assertEquals("0.5", formatSpeed(0.5))
    }
}
