import java.util.Arrays
import scala.scalanative.posix.sys.resource
import scala.scalanative.unsafe._

object Test {
  final case class BenchConfig(
      mode: String = "both",
      threads: Int = 8,
      batchSize: Int = 10000,
      chunkMb: Int = 32,
      filePath: String =
        sys.props.getOrElse("user.home", "") + "/Downloads/trip_data/trip_data_1.csv"
  )

  final case class RunResult(
      mode: String,
      elapsedMs: Double,
      userCpuMs: Double,
      sysCpuMs: Double,
      totalRows: Long,
      validRows: Long,
      batchCount: Long,
      uniqueBatchKeys: Long,
      sumDist: Double,
      sumSpeed: Double,
      maxDist: Double,
      checksum: Long,
      p50Ms: Double,
      p95Ms: Double,
      p99Ms: Double,
      maxBatchMs: Double
  )

  def main(args: Array[String]): Unit = {
    val cfg = parseArgs(args)
    println(
      s"Config: mode=${cfg.mode}, threads=${cfg.threads}, batchSize=${cfg.batchSize}, " +
        s"chunkMb=${cfg.chunkMb}, file=${cfg.filePath}"
    )

    val csv = MappedCsv.open(cfg.filePath)
    try {
      val chunks = csv.splitChunks(cfg.chunkMb.toLong * 1024L * 1024L)
      val fileMb = csv.size.toDouble / (1024.0 * 1024.0)
      println(f"Mapped ${fileMb}%.1f MB into ${chunks.length} newline-aligned chunks")

      val modes: Seq[String] = cfg.mode match {
        case "managed"  => Seq("managed")
        case "zone"     => Seq("zone")
        case "safezone" => Seq("safezone")
        case "both"     => Seq("managed", "zone")
        case "all"      => Seq("managed", "zone", "safezone")
        case other =>
          throw new IllegalArgumentException(
            s"Unknown mode: $other (expected managed|zone|safezone|both|all)"
          )
      }

      val results = modes.map { m =>
        val r = runMode(m, csv, chunks, cfg)
        printResult(r, fileMb)
        r
      }

      if (results.length > 1) {
        val ref = results.head
        var allOk = true
        results.tail.foreach { r =>
          val ok =
            ref.totalRows == r.totalRows &&
              ref.validRows == r.validRows &&
              ref.uniqueBatchKeys == r.uniqueBatchKeys &&
              ref.checksum == r.checksum &&
              math.abs(ref.maxDist - r.maxDist) < 1e-9
          if (!ok) allOk = false
          println(
            f"Verification (${r.mode} vs ${ref.mode}): ${if (ok) "OK (exact match)" else "MISMATCH!"} | " +
              f"speedup = ${ref.elapsedMs / r.elapsedMs}%.2fx"
          )
        }
        if (!allOk) sys.exit(1)
      }
    } finally {
      csv.close()
    }
  }

  private def runMode(
      mode: String,
      csv: MappedCsv,
      chunks: Array[ByteChunk],
      cfg: BenchConfig
  ): RunResult = {
    val (u0, s0) = readCpuTimesMs()
    val t0 = System.nanoTime()

    val summaries = mode match {
      case "managed" =>
        ManagedRunner.run(csv, chunks, cfg.threads, cfg.batchSize)
      case "zone" =>
        ZoneSmallRunner.run(csv, chunks, cfg.threads, cfg.batchSize)
      case "safezone" =>
        SafeZoneRunner.run(csv, chunks, cfg.threads, cfg.batchSize)
      case other =>
        throw new IllegalArgumentException(
          s"Unknown mode: $other (expected managed|zone|safezone|both|all)"
        )
    }

    val elapsedMs = (System.nanoTime() - t0).toDouble / 1e6
    val (u1, s1) = readCpuTimesMs()

    var totalRows = 0L
    var validRows = 0L
    var batchCount = 0L
    var uniqueBatchKeys = 0L
    var sumDist = 0.0
    var sumSpeed = 0.0
    var maxDist = 0.0
    var checksum = 0L
    var totalLat = 0

    var i = 0
    while (i < summaries.length) {
      val sm = summaries(i)
      totalRows += sm.totalRows
      validRows += sm.validRows
      batchCount += sm.batchCount
      uniqueBatchKeys += sm.uniqueBatchKeys
      sumDist += sm.sumDist
      sumSpeed += sm.sumSpeed
      if (sm.maxDist > maxDist) maxDist = sm.maxDist
      checksum ^= sm.checksum
      totalLat += sm.latencies.length
      i += 1
    }

    val allLat = new Array[Long](totalLat)
    var offset = 0
    i = 0
    while (i < summaries.length) {
      val lats = summaries(i).latencies
      System.arraycopy(lats, 0, allLat, offset, lats.length)
      offset += lats.length
      i += 1
    }
    Arrays.sort(allLat)

    def pct(p: Double): Double = {
      if (allLat.isEmpty) 0.0
      else {
        val idx = math.min(allLat.length - 1, (p * (allLat.length - 1)).toInt)
        allLat(idx).toDouble / 1e6
      }
    }

    RunResult(
      mode = mode,
      elapsedMs = elapsedMs,
      userCpuMs = u1 - u0,
      sysCpuMs = s1 - s0,
      totalRows = totalRows,
      validRows = validRows,
      batchCount = batchCount,
      uniqueBatchKeys = uniqueBatchKeys,
      sumDist = sumDist,
      sumSpeed = sumSpeed,
      maxDist = maxDist,
      checksum = checksum,
      p50Ms = pct(0.50),
      p95Ms = pct(0.95),
      p99Ms = pct(0.99),
      maxBatchMs = pct(1.0)
    )
  }

  private def printResult(r: RunResult, fileMb: Double): Unit = {
    val sec = r.elapsedMs / 1000.0
    val mbPerSec = fileMb / sec
    val rowsPerSec = r.totalRows.toDouble / sec
    println(s"=== Mode: ${r.mode} ===")
    println(f"  Wall time:    ${r.elapsedMs}%.1f ms ($sec%.2f s)")
    println(f"  CPU time:     user=${r.userCpuMs}%.1f ms, sys=${r.sysCpuMs}%.1f ms")
    println(f"  Throughput:   $mbPerSec%.1f MB/s | ${rowsPerSec / 1e6}%.3f M rows/s")
    println(
      f"  Batch lat:    p50=${r.p50Ms}%.2f ms, p95=${r.p95Ms}%.2f ms, " +
        f"p99=${r.p99Ms}%.2f ms, max=${r.maxBatchMs}%.2f ms (${r.batchCount} batches)"
    )
    println(
      f"  Totals:       rows=${r.totalRows}, valid=${r.validRows}, " +
        f"batchKeys=${r.uniqueBatchKeys}, maxDist=${r.maxDist}%.2f, checksum=0x${r.checksum.toHexString}"
    )
  }

  private def readCpuTimesMs(): (Double, Double) = Zone.acquire { implicit z =>
    val ru = alloc[resource.rusage]()
    if (resource.getrusage(resource.RUSAGE_SELF, ru) != 0) (0.0, 0.0)
    else {
      val ut = ru._1._1.toLong.toDouble * 1000.0 + ru._1._2.toLong.toDouble / 1000.0
      val st = ru._2._1.toLong.toDouble * 1000.0 + ru._2._2.toLong.toDouble / 1000.0
      (ut, st)
    }
  }

  private def parseArgs(args: Array[String]): BenchConfig = {
    var cfg = BenchConfig()
    var i = 0
    while (i < args.length) {
      args(i) match {
        case "--mode" if i + 1 < args.length =>
          cfg = cfg.copy(mode = args(i + 1)); i += 2
        case "--threads" if i + 1 < args.length =>
          cfg = cfg.copy(threads = args(i + 1).toInt); i += 2
        case "--batch-size" if i + 1 < args.length =>
          cfg = cfg.copy(batchSize = args(i + 1).toInt); i += 2
        case "--chunk-mb" if i + 1 < args.length =>
          cfg = cfg.copy(chunkMb = args(i + 1).toInt); i += 2
        case "--file" if i + 1 < args.length =>
          cfg = cfg.copy(filePath = args(i + 1)); i += 2
        case other =>
          throw new IllegalArgumentException(s"Unknown argument: $other")
      }
    }
    cfg
  }
}
