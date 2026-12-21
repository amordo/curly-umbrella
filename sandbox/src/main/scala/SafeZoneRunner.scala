import java.util.concurrent.atomic.AtomicInteger
import scala.scalanative.memory.SafeZone
import scala.scalanative.unsafe.Ptr

final class SafeZoneTrip(
    val medallion: Array[Byte],
    val hackLicense: Array[Byte],
    val vendorId: Array[Byte],
    val pickupHour: Int,
    val passengerCount: Int,
    val tripTimeSecs: Int,
    val tripDistance: Double,
    val pickupLon: Double,
    val pickupLat: Double,
    val dropoffLon: Double,
    val dropoffLat: Double
) {
  var next: SafeZoneTrip = null
}

final class SafeZoneAgg(
    val key: Array[Byte],
    val hour: Int,
    val hash: Int,
    var count: Int,
    var sumDist: Double,
    var sumSpeed: Double,
    var maxDist: Double,
    var next: SafeZoneAgg
)

/** RBMM SafeZone variant: allocates regular Scala objects and Byte arrays
 *  inside scala.scalanative.memory.SafeZone (single-threaded safe; stock
 *  SafeZone C MemoryPool is not synchronized for multi-threading).
 */
object SafeZoneRunner {
  private inline val NumBuckets = 4096
  private inline val BucketMask = 4095

  def run(
      csv: MappedCsv,
      chunks: Array[ByteChunk],
      threads: Int,
      batchSize: Int
  ): Array[WorkerSummary] = {
    if (threads == 1) {
      val summary = new WorkerSummary
      val nextChunk = new AtomicInteger(0)
      workerLoop(csv.base, chunks, nextChunk, batchSize, summary)
      Array(summary)
    } else {
      val nextChunk = new AtomicInteger(0)
      val summaries = Array.fill(threads)(new WorkerSummary)
      val workers = new Array[Thread](threads)

      var t = 0
      while (t < threads) {
        val idx = t
        workers(idx) = new Thread(
          () => workerLoop(csv.base, chunks, nextChunk, batchSize, summaries(idx)),
          s"safezone-worker-$idx"
        )
        workers(idx).start()
        t += 1
      }

      var j = 0
      while (j < threads) {
        workers(j).join()
        j += 1
      }
      summaries
    }
  }

  private def workerLoop(
      base: Ptr[Byte],
      chunks: Array[ByteChunk],
      nextChunk: AtomicInteger,
      batchSize: Int,
      summary: WorkerSummary
  ): Unit = {
    val fields = new CsvParser.RowFields
    val state = new Array[Long](2) // state(0) = pos, state(1) = batchCount
    var chunkIdx = nextChunk.getAndIncrement()
    while (chunkIdx < chunks.length) {
      val chunk = chunks(chunkIdx)
      state(0) = chunk.start
      val end = chunk.end

      while (state(0) < end) {
        val t0 = System.nanoTime()
        state(1) = 0L

        SafeZone { sz ?=>
          val head = readBatch(sz, base, end, batchSize, fields, state)
          if (state(1) > 0L) {
            processBatch(sz, head, summary)
          }
        }

        val batchCount = state(1)
        if (batchCount > 0L) {
          summary.totalRows += batchCount
          summary.batchCount += 1L
          summary.recordBatchLatency(System.nanoTime() - t0)
        }
      }

      chunkIdx = nextChunk.getAndIncrement()
    }
  }

  private def copyToArray(base: Ptr[Byte], start: Long, dst: Array[Byte]): Unit = {
    var i = 0
    val len = dst.length
    while (i < len) {
      dst(i) = !(base + start + i.toLong)
      i += 1
    }
  }

  private def readBatch(
      sz: SafeZone,
      base: Ptr[Byte],
      end: Long,
      batchSize: Int,
      fields: CsvParser.RowFields,
      state: Array[Long]
  ): SafeZoneTrip = {
    var pos = state(0)
    var batchCount = 0
    var head: SafeZoneTrip = null
    var tail: SafeZoneTrip = null

    while (pos < end && batchCount < batchSize) {
      val lineStart = pos
      var lineEnd = pos
      while (lineEnd < end && !(base + lineEnd) != '\n'.toByte) {
        lineEnd += 1L
      }
      val nextPos = if (lineEnd < end) lineEnd + 1L else end
      var trimmedEnd = lineEnd
      if (trimmedEnd > lineStart && !(base + trimmedEnd - 1L) == '\r'.toByte) {
        trimmedEnd -= 1L
      }

      if (trimmedEnd > lineStart && CsvParser.splitRow(base, lineStart, trimmedEnd, fields)) {
        val medLen = (fields.ends(0) - fields.starts(0)).toInt
        val medArr = sz.alloc(new Array[Byte](medLen))
        copyToArray(base, fields.starts(0), medArr)

        val hackLen = (fields.ends(1) - fields.starts(1)).toInt
        val hackArr = sz.alloc(new Array[Byte](hackLen))
        copyToArray(base, fields.starts(1), hackArr)

        val vendorLen = (fields.ends(2) - fields.starts(2)).toInt
        val vendorArr = sz.alloc(new Array[Byte](vendorLen))
        copyToArray(base, fields.starts(2), vendorArr)

        val trip = sz.alloc(
          new SafeZoneTrip(
            medArr,
            hackArr,
            vendorArr,
            CsvParser.parseHour(base, fields.starts(5), fields.ends(5)),
            CsvParser.parseInt(base, fields.starts(7), fields.ends(7)),
            CsvParser.parseInt(base, fields.starts(8), fields.ends(8)),
            CsvParser.parseDouble(base, fields.starts(9), fields.ends(9)),
            CsvParser.parseDouble(base, fields.starts(10), fields.ends(10)),
            CsvParser.parseDouble(base, fields.starts(11), fields.ends(11)),
            CsvParser.parseDouble(base, fields.starts(12), fields.ends(12)),
            CsvParser.parseDouble(base, fields.starts(13), fields.ends(13))
          )
        )

        if (tail == null) {
          head = trip
          tail = trip
        } else {
          tail.next = trip
          tail = trip
        }
        batchCount += 1
      }
      pos = nextPos
    }

    state(0) = pos
    state(1) = batchCount.toLong
    head
  }

  private def processBatch(
      sz: SafeZone,
      head: SafeZoneTrip,
      summary: WorkerSummary
  ): Unit = {
    val buckets = sz.alloc(new Array[SafeZoneAgg](NumBuckets))
    var valid = 0L
    var uniqueKeys = 0L
    var cur = head

    while (cur != null) {
      if (
        CsvParser.isValidTrip(
          cur.tripTimeSecs,
          cur.tripDistance,
          cur.pickupLon,
          cur.pickupLat,
          cur.dropoffLon,
          cur.dropoffLat
        )
      ) {
        valid += 1L
        val dist = cur.tripDistance
        val speed = dist / (cur.tripTimeSecs.toDouble / 3600.0)
        val hour = cur.pickupHour
        val key = cur.medallion
        val hash = CsvParser.hashByteArrayHour(key, hour)
        val slot = hash & BucketMask

        var entry = buckets(slot)
        var found: SafeZoneAgg = null
        while (entry != null && found == null) {
          if (entry.hash == hash && entry.hour == hour && CsvParser.bytesEqual(entry.key, key)) {
            found = entry
          } else {
            entry = entry.next
          }
        }

        if (found == null) {
          val agg = sz.alloc(
            new SafeZoneAgg(key, hour, hash, 1, dist, speed, dist, buckets(slot))
          )
          buckets(slot) = agg
          uniqueKeys += 1L
        } else {
          found.count += 1
          found.sumDist += dist
          found.sumSpeed += speed
          if (dist > found.maxDist) found.maxDist = dist
        }
      }
      cur = cur.next
    }

    summary.validRows += valid
    summary.uniqueBatchKeys += uniqueKeys

    var slot = 0
    while (slot < NumBuckets) {
      var agg = buckets(slot)
      while (agg != null) {
        summary.sumDist += agg.sumDist
        summary.sumSpeed += agg.sumSpeed
        if (agg.maxDist > summary.maxDist) summary.maxDist = agg.maxDist
        summary.checksum ^= ((agg.hash.toLong << 32) ^ agg.count.toLong)
        agg = agg.next
      }
      slot += 1
    }
  }
}
