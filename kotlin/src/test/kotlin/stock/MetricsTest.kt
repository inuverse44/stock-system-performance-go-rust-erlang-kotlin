package stock

import java.io.ByteArrayOutputStream
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class MetricsTest {
    @Test
    fun boundsMatchTheSpec() {
        assertEquals(NBINS - 1, LAT_BOUNDS.size)
        assertEquals(1000L, LAT_BOUNDS[0])
        assertEquals(1120L, LAT_BOUNDS[1])
        assertEquals(1_000_000_000L, LAT_BOUNDS[120])
        assertEquals(100_000_000_000L, LAT_BOUNDS[160])
        for (i in 1 until LAT_BOUNDS.size) assertTrue(LAT_BOUNDS[i - 1] < LAT_BOUNDS[i])
    }

    @Test
    fun binsMatchTheSpecTable() {
        val cases = listOf(
            -5L to 0, 0L to 0, 1000L to 0, 1001L to 1, 1120L to 1, 1121L to 2,
            999_999_999L to 120, 1_000_000_000L to 120, 1_000_000_001L to 121,
            100_000_000_000L to 160, 100_000_000_001L to 161,
        )
        for ((v, bin) in cases) assertEquals(bin, binOf(v), "v=$v")
    }

    @Test
    fun startLineEscapesArgv() {
        val out = ByteArrayOutputStream()
        val m = Metrics(out, MetricsConfig(listOf("bench", "a\"b\\c\td", "café"), 0.0, 1, 10))
        m.attach(2)
        m.begin(System.nanoTime())
        m.finish(true)
        val lines = out.toString("UTF-8").trim().split("\n")
        assertEquals(listOf("bench", "a\"b\\c\td", "caf\u00e9"), argvOf(lines.first()))
        assertTrue(lines.first().contains("\"rate\":null"))
        assertTrue(lines.first().contains("\"chunk\":2048"))
        assertTrue(lines.last().contains("\"kind\":\"end\",\"status\":\"ok\""))
        assertTrue(lines.size >= 3)
    }

    @Test
    fun ratedRunUsesChunkOneAndHistograms() {
        val out = ByteArrayOutputStream()
        val m = Metrics(out, MetricsConfig(listOf("bench"), 50000.0, 1, 10))
        m.attach(1)
        m.begin(System.nanoTime())
        m.shard(0).addAccepted(3)
        m.shard(0).record(1500, 1500)
        m.shard(0).addProcessed(3)
        m.finish(true)
        val lines = out.toString("UTF-8").trim().split("\n")
        assertTrue(lines.first().contains("\"rate\":50000,\"schedule\":null,\"chunk\":1"))
        assertTrue(lines.last().contains("\"lat_sched_max_ns\":1500"))
    }

    @Test
    fun scheduledRunCountsDueFromTheSchedule() {
        val out = ByteArrayOutputStream()
        val groups = listOf(Group(3, 0L), Group(7, 1_000_000_000L), Group(1, 2_000_000_000L))
        val m = Metrics(out, MetricsConfig(listOf("bench"), 0.0, 1, 11, groups, 4.0))
        assertEquals(0L, m.dueTotal(-1))
        assertEquals(3L, m.dueTotal(0))
        assertEquals(3L, m.dueTotal(249_999_999))
        assertEquals(10L, m.dueTotal(250_000_000))
        assertEquals(11L, m.dueTotal(9_000_000_000))
        m.attach(1)
        m.begin(System.nanoTime())
        m.finish(true)
        val first = out.toString("UTF-8").trim().split("\n").first()
        assertTrue(first.contains("\"rate\":null,\"schedule\":{\"groups\":3,\"speed\":4,\"send\":\"group\"},\"chunk\":null"))
    }

    private fun argvOf(line: String): List<String> {
        val key = "\"argv\":["
        var i = line.indexOf(key) + key.length
        val out = ArrayList<String>()
        while (line[i] != ']') {
            if (line[i] == ',') i++
            i++
            val sb = StringBuilder()
            while (line[i] != '"') {
                if (line[i] == '\\') {
                    i++
                    when (val c = line[i]) {
                        'n' -> sb.append('\n')
                        'r' -> sb.append('\r')
                        't' -> sb.append('\t')
                        'u' -> {
                            sb.append(line.substring(i + 1, i + 5).toInt(16).toChar())
                            i += 4
                        }
                        else -> sb.append(c)
                    }
                } else {
                    sb.append(line[i])
                }
                i++
            }
            i++
            out.add(sb.toString())
        }
        return out
    }
}
