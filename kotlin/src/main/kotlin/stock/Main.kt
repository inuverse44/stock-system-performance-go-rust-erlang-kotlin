package stock

import java.io.File
import java.nio.file.Files
import kotlin.system.exitProcess

private fun fail(msg: String): Nothing {
    System.err.println("error: $msg")
    exitProcess(1)
}

private fun validTime(s: String): Boolean {
    if (s.length != 30 || s[10] != 'T' || s[19] != '.' || s[29] != 'Z') return false
    return try {
        java.time.Instant.parse(s)
        true
    } catch (e: Exception) {
        false
    }
}

private class Args(argv: Array<String>) {
    val ins = ArrayList<String>()
    var out = ""
    var shards = 0
    var at = ""
    var replicate = 1
    var rate = 0.0
    var schedule = ""
    var speed = 1.0
    var metricsOut = ""
    var fsync = false
    var queue = DEFAULT_QUEUE
    var queries = 10000

    init {
        var i = 0
        fun value(name: String): String {
            if (i + 1 >= argv.size) fail("$name needs a value")
            i++
            return argv[i]
        }
        while (i < argv.size) {
            when (val a = argv[i].trimStart('-')) {
                "in" -> ins.add(value(a))
                "out" -> out = value(a)
                "shards" -> shards = value(a).toIntOrNull() ?: fail("bad --shards")
                "at" -> at = value(a)
                "replicate" -> replicate = value(a).toIntOrNull() ?: fail("bad --replicate")
                "rate" -> rate = value(a).toDoubleOrNull() ?: fail("bad --rate")
                "schedule" -> schedule = value(a)
                "speed" -> speed = value(a).toDoubleOrNull() ?: fail("bad --speed")
                "metrics-out" -> metricsOut = value(a)
                "fsync" -> fsync = true
                "queue" -> queue = value(a).toIntOrNull()?.takeIf { it >= 1 } ?: fail("bad --queue")
                "queries" -> queries = value(a).toIntOrNull() ?: fail("bad --queries")
                else -> fail("unknown option ${argv[i]}")
            }
            i++
        }
    }
}

private fun ingestAll(eng: Engine, ins: List<String>) {
    for (p in ins) eng.ingest(loadEvents(p))
}

fun main(argv: Array<String>) {
    if (argv.isEmpty()) {
        System.err.println("usage: stock ingest|balance|bench ...")
        exitProcess(2)
    }
    val cmd = argv[0]
    val a = Args(argv.copyOfRange(1, argv.size))
    if (a.ins.isEmpty()) fail("--in is required")
    if (a.at.isNotEmpty() && !validTime(a.at)) fail("--at must look like 2026-11-16T14:59:59.000000000Z")
    try {
        when (cmd) {
            "ingest" -> {
                if (a.out.isEmpty()) fail("--out is required")
                val eng = Engine(Options(a.shards, a.out))
                ingestAll(eng, a.ins)
                eng.close()
            }
            "balance" -> {
                if (a.out.isEmpty() || a.at.isEmpty()) fail("--out and --at are required")
                val dir = Files.createTempDirectory("stock-balance-").toFile()
                try {
                    val eng = Engine(Options(a.shards, dir.path))
                    ingestAll(eng, a.ins)
                    eng.close()
                    writeBalance(a.out, eng.balances(a.at), a.at)
                } finally {
                    dir.deleteRecursively()
                }
            }
            "bench" -> {
                val evs = loadEvents(a.ins[0])
                var dir = a.out
                var tmp: File? = null
                if (dir.isEmpty()) {
                    tmp = Files.createTempDirectory(File("/tmp").toPath(), "stock-bench-").toFile()
                    dir = tmp.path
                }
                val qat = if (a.at.isEmpty()) "2026-11-16T14:59:59.000000000Z" else a.at
                val groups = if (a.schedule.isEmpty()) emptyList() else parseSchedule(File(a.schedule).readText())
                var mx: Metrics? = null
                if (a.metricsOut.isNotEmpty()) {
                    if (a.schedule.isNotEmpty() && a.rate > 0) {
                        System.err.println("error: --metrics-out with --schedule cannot be combined with --rate")
                        exitProcess(2)
                    }
                    val mf = try {
                        openMetricsFile(a.metricsOut)
                    } catch (t: java.nio.file.FileAlreadyExistsException) {
                        System.err.println("error: open " + a.metricsOut + ": file exists")
                        exitProcess(2)
                    } catch (t: Throwable) {
                        System.err.println("error: " + (t.message ?: t.toString()))
                        exitProcess(2)
                    }
                    val rep = if (a.replicate < 1) 1 else a.replicate
                    mx = Metrics(mf, MetricsConfig(argv.toList(), a.rate, rep, evs.size.toLong() * rep, groups, a.speed))
                }
                try {
                    println(bench(BenchConfig(evs, a.replicate, a.shards, a.rate, dir, a.fsync, qat, a.queries, groups, a.speed, mx, a.queue)))
                } finally {
                    tmp?.deleteRecursively()
                }
                val merr = mx?.error
                if (merr != null) {
                    System.err.println("error: metrics-out: " + (merr.message ?: merr.toString()))
                    exitProcess(2)
                }
            }
            else -> fail("unknown command $cmd")
        }
    } catch (t: Throwable) {
        fail(t.message ?: t.toString())
    }
    exitProcess(0)
}
