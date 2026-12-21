import java.util.concurrent.atomic.AtomicInteger
import scala.scalanative.libc.string
import scala.scalanative.unsafe._
import scala.scalanative.unsigned._

/** RBMM Variant A: every single allocation inside each batch's Zone is <= 2048 B,
 *  so 100% of allocations go through MemoryPool 4 KB pages (zero allocLarge).
 */
object ZoneSmallRunner {
  // TripNode layout (112 bytes, <= 2048 B):
  //   0: next (Ptr[Byte], 8)
  //   8: medallionPtr (Ptr[Byte], 8)
  //  16: hackLicensePtr (Ptr[Byte], 8)
  //  24: vendorIdPtr (Ptr[Byte], 8)
  //  32: medallionLen (Int, 4)
  //  36: hackLicenseLen (Int, 4)
  //  40: vendorIdLen (Int, 4)
  //  44: pickupHour (Int, 4)
  //  48: passengerCount (Int, 4)
  //  52: tripTimeSecs (Int, 4)
  //  56: tripDistance (Double, 8)
  //  64: pickupLon (Double, 8)
  //  72: pickupLat (Double, 8)
  //  80: dropoffLon (Double, 8)
  //  88: dropoffLat (Double, 8)
  // Total = 96 bytes
  private inline val TripNodeSize = 96

  private inline val OffTripNext = 0
  private inline val OffTripMedPtr = 8
  private inline val OffTripHackPtr = 16
  private inline val OffTripVendorPtr = 24
  private inline val OffTripMedLen = 32
  private inline val OffTripHackLen = 36
  private inline val OffTripVendorLen = 40
  private inline val OffTripHour = 44
  private inline val OffTripPass = 48
  private inline val OffTripSecs = 52
  private inline val OffTripDist = 56
  private inline val OffTripPLon = 64
  private inline val OffTripPLat = 72
  private inline val OffTripDLon = 80
  private inline val OffTripDLat = 88

  // AggNode layout (64 bytes, <= 2048 B):
  //   0: next (Ptr[Byte], 8)
  //   8: keyPtr (Ptr[Byte], 8)
  //  16: keyLen (Int, 4)
  //  20: hour (Int, 4)
  //  24: hash (Int, 4)
  //  28: count (Int, 4)
  //  32: sumDist (Double, 8)
  //  40: sumSpeed (Double, 8)
  //  48: maxDist (Double, 8)
  // Total = 56 bytes (aligned to 64)
  private inline val AggNodeSize = 64

  private inline val OffAggNext = 0
  private inline val OffAggKeyPtr = 8
  private inline val OffAggKeyLen = 16
  private inline val OffAggHour = 20
  private inline val OffAggHash = 24
  private inline val OffAggCount = 28
  private inline val OffAggSumDist = 32
  private inline val OffAggSumSpeed = 40
  private inline val OffAggMaxDist = 48

  // 4096 buckets split into 16 sub-tables of 256 pointers (256 * 8 = 2048 B each, <= 2048 B)
  private inline val SubTables = 16
  private inline val BucketsPerSub = 256
  private inline val TotalBucketsMask = 4095 // 16 * 256 - 1

  private inline def getPtr(node: Ptr[Byte], off: Int): Ptr[Byte] =
    !((node + off).asInstanceOf[Ptr[Ptr[Byte]]])

  private inline def setPtr(node: Ptr[Byte], off: Int, v: Ptr[Byte]): Unit =
    !((node + off).asInstanceOf[Ptr[Ptr[Byte]]]) = v

  private inline def getInt(node: Ptr[Byte], off: Int): Int =
    !((node + off).asInstanceOf[Ptr[Int]])

  private inline def setInt(node: Ptr[Byte], off: Int, v: Int): Unit =
    !((node + off).asInstanceOf[Ptr[Int]]) = v

  private inline def getDouble(node: Ptr[Byte], off: Int): Double =
    !((node + off).asInstanceOf[Ptr[Double]])

  private inline def setDouble(node: Ptr[Byte], off: Int, v: Double): Unit =
    !((node + off).asInstanceOf[Ptr[Double]]) = v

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
        s"zone-worker-$idx"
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
    val state = new Array[Long](2) // state(0) = pos, state(1) = batchCount
    var chunkIdx = nextChunk.getAndIncrement()
    while (chunkIdx < chunks.length) {
      val chunk = chunks(chunkIdx)
      state(0) = chunk.start
      val end = chunk.end

      while (state(0) < end) {
        val t0 = System.nanoTime()
        state(1) = 0L

        val z = Zone.open()
        try {
          val head = readBatch(z, base, end, batchSize, fields, state)
          if (state(1) > 0L) {
            processBatch(z, head, summary)
          }
        } finally {
          z.close()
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

  private def readBatch(
      z: Zone,
      base: Ptr[Byte],
      end: Long,
      batchSize: Int,
      fields: CsvParser.RowFields,
      state: Array[Long]
  ): Ptr[Byte] = {
    var pos = state(0)
    var batchCount = 0
    var head: Ptr[Byte] = null
    var tail: Ptr[Byte] = null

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
        val node = z.alloc(TripNodeSize)
        setPtr(node, OffTripNext, null)

        val medLen = (fields.ends(0) - fields.starts(0)).toInt
        val medPtr = z.alloc(medLen + 1)
        CsvParser.copyBytesToPtr(base + fields.starts(0), medPtr, medLen)
        !(medPtr + medLen) = 0.toByte

        val hackLen = (fields.ends(1) - fields.starts(1)).toInt
        val hackPtr = z.alloc(hackLen + 1)
        CsvParser.copyBytesToPtr(base + fields.starts(1), hackPtr, hackLen)
        !(hackPtr + hackLen) = 0.toByte

        val vendorLen = (fields.ends(2) - fields.starts(2)).toInt
        val vendorPtr = z.alloc(vendorLen + 1)
        CsvParser.copyBytesToPtr(base + fields.starts(2), vendorPtr, vendorLen)
        !(vendorPtr + vendorLen) = 0.toByte

        setPtr(node, OffTripMedPtr, medPtr)
        setPtr(node, OffTripHackPtr, hackPtr)
        setPtr(node, OffTripVendorPtr, vendorPtr)
        setInt(node, OffTripMedLen, medLen)
        setInt(node, OffTripHackLen, hackLen)
        setInt(node, OffTripVendorLen, vendorLen)
        setInt(node, OffTripHour, CsvParser.parseHour(base, fields.starts(5), fields.ends(5)))
        setInt(node, OffTripPass, CsvParser.parseInt(base, fields.starts(7), fields.ends(7)))
        setInt(node, OffTripSecs, CsvParser.parseInt(base, fields.starts(8), fields.ends(8)))
        setDouble(node, OffTripDist, CsvParser.parseDouble(base, fields.starts(9), fields.ends(9)))
        setDouble(node, OffTripPLon, CsvParser.parseDouble(base, fields.starts(10), fields.ends(10)))
        setDouble(node, OffTripPLat, CsvParser.parseDouble(base, fields.starts(11), fields.ends(11)))
        setDouble(node, OffTripDLon, CsvParser.parseDouble(base, fields.starts(12), fields.ends(12)))
        setDouble(node, OffTripDLat, CsvParser.parseDouble(base, fields.starts(13), fields.ends(13)))

        if (tail == null) {
          head = node
          tail = node
        } else {
          setPtr(tail, OffTripNext, node)
          tail = node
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
      z: Zone,
      head: Ptr[Byte],
      summary: WorkerSummary
  ): Unit = {
    // 2-level bucket directory: 16 * 8 = 128 B root + 16 sub-tables of 2048 B each.
    // Pages from MemoryPool are guaranteed zeroed, so all bucket pointers start as null.
    val root = z.alloc(SubTables * 8)
    var s = 0
    while (s < SubTables) {
      setPtr(root, s * 8, z.alloc(BucketsPerSub * 8))
      s += 1
    }

    var valid = 0L
    var uniqueKeys = 0L
    var cur = head
    while (cur != null) {
      val secs = getInt(cur, OffTripSecs)
      val dist = getDouble(cur, OffTripDist)
      val pLon = getDouble(cur, OffTripPLon)
      val pLat = getDouble(cur, OffTripPLat)
      val dLon = getDouble(cur, OffTripDLon)
      val dLat = getDouble(cur, OffTripDLat)

      if (CsvParser.isValidTrip(secs, dist, pLon, pLat, dLon, dLat)) {
        valid += 1L
        val speed = dist / (secs.toDouble / 3600.0)
        val medPtr = getPtr(cur, OffTripMedPtr)
        val medLen = getInt(cur, OffTripMedLen)
        val hour = getInt(cur, OffTripHour)
        val hash = CsvParser.hashMedallionHour(medPtr, 0L, medLen, hour)
        val bucketIdx = hash & TotalBucketsMask
        val sub = getPtr(root, (bucketIdx >>> 8) * 8)
        val slotOff = (bucketIdx & 255) * 8

        var entry = getPtr(sub, slotOff)
        var found: Ptr[Byte] = null
        while (entry != null && found == null) {
          if (
            getInt(entry, OffAggHash) == hash &&
            getInt(entry, OffAggHour) == hour &&
            getInt(entry, OffAggKeyLen) == medLen &&
            string.memcmp(getPtr(entry, OffAggKeyPtr), medPtr, medLen.toUSize) == 0
          ) {
            found = entry
          } else {
            entry = getPtr(entry, OffAggNext)
          }
        }

        if (found == null) {
          val agg = z.alloc(AggNodeSize)
          setPtr(agg, OffAggNext, getPtr(sub, slotOff))
          setPtr(agg, OffAggKeyPtr, medPtr)
          setInt(agg, OffAggKeyLen, medLen)
          setInt(agg, OffAggHour, hour)
          setInt(agg, OffAggHash, hash)
          setInt(agg, OffAggCount, 1)
          setDouble(agg, OffAggSumDist, dist)
          setDouble(agg, OffAggSumSpeed, speed)
          setDouble(agg, OffAggMaxDist, dist)
          setPtr(sub, slotOff, agg)
          uniqueKeys += 1L
        } else {
          setInt(found, OffAggCount, getInt(found, OffAggCount) + 1)
          setDouble(found, OffAggSumDist, getDouble(found, OffAggSumDist) + dist)
          setDouble(found, OffAggSumSpeed, getDouble(found, OffAggSumSpeed) + speed)
          if (dist > getDouble(found, OffAggMaxDist)) {
            setDouble(found, OffAggMaxDist, dist)
          }
        }
      }
      cur = getPtr(cur, OffTripNext)
    }

    summary.validRows += valid
    summary.uniqueBatchKeys += uniqueKeys

    var subIdx = 0
    while (subIdx < SubTables) {
      val sub = getPtr(root, subIdx * 8)
      var slot = 0
      while (slot < BucketsPerSub) {
        var agg = getPtr(sub, slot * 8)
        while (agg != null) {
          val sumDist = getDouble(agg, OffAggSumDist)
          val sumSpeed = getDouble(agg, OffAggSumSpeed)
          val maxDist = getDouble(agg, OffAggMaxDist)
          summary.sumDist += sumDist
          summary.sumSpeed += sumSpeed
          if (maxDist > summary.maxDist) summary.maxDist = maxDist
          val h = getInt(agg, OffAggHash)
          val c = getInt(agg, OffAggCount)
          summary.checksum ^= ((h.toLong << 32) ^ c.toLong)
          agg = getPtr(agg, OffAggNext)
        }
        slot += 1
      }
      subIdx += 1
    }
  }
}
