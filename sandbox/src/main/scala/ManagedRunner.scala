import java.util.HashMap
import java.util.concurrent.atomic.AtomicInteger
import scala.scalanative.unsafe.Ptr

final class ManagedTrip(
    val medallion: String,
    val hackLicense: String,
    val vendorId: String,
    val pickupHour: Int,
    val passengerCount: Int,
    val tripTimeSecs: Int,
    val tripDistance: Double,
    val pickupLon: Double,
    val pickupLat: Double,
    val dropoffLon: Double,
    val dropoffLat: Double
)

final class MedallionHourKey(
    val medallion: String,
    val hour: Int,
    val precomputedHash: Int
) {
  override def hashCode(): Int = precomputedHash
  override def equals(other: Any): Boolean = other match {
    case o: MedallionHourKey =>
      hour == o.hour && precomputedHash == o.precomputedHash && medallion == o.medallion
    case _ => false
  }
}

final class BatchAgg(
    var count: Int,
    var sumDist: Double,
    var sumSpeed: Double,
    var maxDist: Double
)

object ManagedRunner {
  def run(
      csv: MappedCsv,
      chunks: Array[ByteChunk],
      threads: Int,
      batchSize: Int
  ): Array[WorkerSummary] = {
    val nextChunk = new AtomicInteger(0)
    val summaries = Array.fill(threads)(new WorkerSummary)
    val workers = new Array[Thread](threads)

    var t = 0
    while (t < threads) {
      val idx = t
      workers(idx) = new Thread(
        () => workerLoop(csv.base, chunks, nextChunk, batchSize, summaries(idx)),
        s"managed-worker-$idx"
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

  private def workerLoop(
      base: Ptr[Byte],
      chunks: Array[ByteChunk],
      nextChunk: AtomicInteger,
      batchSize: Int,
      summary: WorkerSummary
  ): Unit = {
    val fields = new CsvParser.RowFields
    var chunkIdx = nextChunk.getAndIncrement()
    while (chunkIdx < chunks.length) {
      val chunk = chunks(chunkIdx)
      var pos = chunk.start
      val end = chunk.end

      while (pos < end) {
        val t0 = System.nanoTime()
        val batch = new Array[ManagedTrip](batchSize)
        var count = 0

        while (pos < end && count < batchSize) {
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
            val medallion = CsvParser.copyAsciiString(base, fields.starts(0), fields.ends(0))
            val hackLicense = CsvParser.copyAsciiString(base, fields.starts(1), fields.ends(1))
            val vendorId = CsvParser.copyAsciiString(base, fields.starts(2), fields.ends(2))
            val pickupHour = CsvParser.parseHour(base, fields.starts(5), fields.ends(5))
            val passengerCount = CsvParser.parseInt(base, fields.starts(7), fields.ends(7))
            val tripTimeSecs = CsvParser.parseInt(base, fields.starts(8), fields.ends(8))
            val tripDistance = CsvParser.parseDouble(base, fields.starts(9), fields.ends(9))
            val pickupLon = CsvParser.parseDouble(base, fields.starts(10), fields.ends(10))
            val pickupLat = CsvParser.parseDouble(base, fields.starts(11), fields.ends(11))
            val dropoffLon = CsvParser.parseDouble(base, fields.starts(12), fields.ends(12))
            val dropoffLat = CsvParser.parseDouble(base, fields.starts(13), fields.ends(13))

            batch(count) = new ManagedTrip(
              medallion,
              hackLicense,
              vendorId,
              pickupHour,
              passengerCount,
              tripTimeSecs,
              tripDistance,
              pickupLon,
              pickupLat,
              dropoffLon,
              dropoffLat
            )
            count += 1
          }
          pos = nextPos
        }

        if (count > 0) {
          processBatch(batch, count, summary)
          summary.totalRows += count.toLong
          summary.batchCount += 1L
          summary.recordBatchLatency(System.nanoTime() - t0)
        }
      }

      chunkIdx = nextChunk.getAndIncrement()
    }
  }

  private def processBatch(
      batch: Array[ManagedTrip],
      count: Int,
      summary: WorkerSummary
  ): Unit = {
    val map = new HashMap[MedallionHourKey, BatchAgg](4096)
    var valid = 0L
    var i = 0
    while (i < count) {
      val trip = batch(i)
      if (
        CsvParser.isValidTrip(
          trip.tripTimeSecs,
          trip.tripDistance,
          trip.pickupLon,
          trip.pickupLat,
          trip.dropoffLon,
          trip.dropoffLat
        )
      ) {
        valid += 1L
        val speed = trip.tripDistance / (trip.tripTimeSecs.toDouble / 3600.0)
        val hash = CsvParser.hashStringHour(trip.medallion, trip.pickupHour)
        val key = new MedallionHourKey(trip.medallion, trip.pickupHour, hash)
        val existing = map.get(key)
        if (existing == null) {
          map.put(key, new BatchAgg(1, trip.tripDistance, speed, trip.tripDistance))
        } else {
          existing.count += 1
          existing.sumDist += trip.tripDistance
          existing.sumSpeed += speed
          if (trip.tripDistance > existing.maxDist) {
            existing.maxDist = trip.tripDistance
          }
        }
      }
      i += 1
    }

    summary.validRows += valid
    summary.uniqueBatchKeys += map.size().toLong
    val it = map.entrySet().iterator()
    while (it.hasNext) {
      val entry = it.next()
      val k = entry.getKey
      val agg = entry.getValue
      summary.sumDist += agg.sumDist
      summary.sumSpeed += agg.sumSpeed
      if (agg.maxDist > summary.maxDist) summary.maxDist = agg.maxDist
      summary.checksum ^= ((k.precomputedHash.toLong << 32) ^ agg.count.toLong)
    }
  }
}
