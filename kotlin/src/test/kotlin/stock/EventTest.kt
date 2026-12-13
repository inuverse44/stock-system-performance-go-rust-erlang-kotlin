package stock

import java.nio.file.Files
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class EventTest {
    private val header = EVENT_COLUMNS.joinToString("\t")

    private fun row(i: Int, tail: String = "0"): String =
        "e#$i\t101\t2001\ttx$i\torder\t5\t0\tvendor\t2026-11-16T10:00:00.000000000Z\t2026-11-17T00:00:01.000000000Z\t2026-11-16T10:00:00.000000000Z\t${i * 10L}\t$tail"

    private fun ids(events: List<Event>) = events.map { it.eventId + "/" + it.qtyMilli }

    @Test
    fun fileAndStringGiveTheSameEventsAcrossBufferBoundaries() {
        val text = header + "\n" + (0 until 3000).joinToString("") { row(it) + "\n" }
        val f = Files.createTempFile("kt-events-", ".tsv")
        try {
            Files.write(f, text.toByteArray(LATIN1))
            val fromFile = loadEvents(f.toString())
            assertEquals(3000, fromFile.size)
            assertEquals(ids(parseEvents(text)), ids(fromFile))
            assertEquals("e#2999/29990", ids(fromFile).last())
        } finally {
            Files.delete(f)
        }
    }

    @Test
    fun lastLineWithoutNewlineIsRead() {
        val events = parseEvents(header + "\n" + row(1) + "\n" + row(2))
        assertEquals(listOf("e#1/10", "e#2/20"), ids(events))
    }

    @Test
    fun blankLinesAreSkippedAndLineNumbersCountThem() {
        val events = parseEvents(header + "\n\n" + row(1) + "\n   \n" + row(2) + "\n")
        assertEquals(2, events.size)
        val e = assertFailsWith<IllegalArgumentException> { parseEvents(header + "\n\n" + "a\tb\n") }
        assertEquals("line 3: expected 13 columns", e.message)
    }

    @Test
    fun carriageReturnStaysInTheLastColumnAndHeaderTrimsIt() {
        val events = parseEvents(header + "\r\n" + row(1) + "\r\n")
        assertEquals(1, events.size)
    }

    @Test
    fun missingOrBadHeaderIsRefused() {
        assertEquals("no header", assertFailsWith<IllegalArgumentException> { parseEvents("") }.message)
        assertEquals("no header", assertFailsWith<IllegalArgumentException> { parseEvents(header) }.message)
        assertEquals("bad header", assertFailsWith<IllegalArgumentException> { parseEvents("x\n" + row(1) + "\n") }.message)
    }

    @Test
    fun headerOnlyWithNewlineGivesNoEvents() {
        assertEquals(0, parseEvents(header + "\n").size)
    }
}
