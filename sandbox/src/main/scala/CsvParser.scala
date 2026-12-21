import scala.scalanative.libc.string
import scala.scalanative.posix.fcntl
import scala.scalanative.posix.sys.{mman, stat}
import scala.scalanative.posix.unistd
import scala.scalanative.unsafe._
import scala.scalanative.unsigned._

final class MappedCsv private (
    val base: Ptr[Byte],
    val size: Long,
    val dataStart: Long
) {
  def close(): Unit = {
    if (base != null && size > 0L) {
      mman.munmap(base, size.toUSize)
    }
  }

  /** Split [dataStart, size) into newline-aligned byte chunks for parallel workers. */
  def splitChunks(chunkBytes: Long): Array[ByteChunk] = {
    val buf = new scala.collection.mutable.ArrayBuffer[ByteChunk]()
    var pos = dataStart
    while (pos < size) {
      var end = pos + chunkBytes
      if (end >= size) {
        end = size
      } else {
        while (end < size && !(base + end) != '\n'.toByte) {
          end += 1L
        }
        if (end < size) end += 1L
      }
      if (end > pos) {
        buf += ByteChunk(pos, end)
      }
      pos = end
    }
    buf.toArray
  }
}

final case class ByteChunk(start: Long, end: Long)

object MappedCsv {
  def open(path: String): MappedCsv = Zone.acquire { implicit z =>
    val fd = fcntl.open(toCString(path), fcntl.O_RDONLY, 0.toUInt)
    if (fd < 0) {
      throw new RuntimeException(s"Failed to open file: $path")
    }
    try {
      val st = alloc[stat.stat]()
      if (stat.fstat(fd, st) != 0) {
        throw new RuntimeException(s"fstat failed for: $path")
      }
      val fileSize = st._6.toLong
      if (fileSize <= 0L) {
        throw new RuntimeException(s"Empty file: $path")
      }
      val mapped = mman.mmap(
        null,
        fileSize.toUSize,
        mman.PROT_READ,
        mman.MAP_PRIVATE,
        fd,
        0.toSize
      )
      if (mapped == mman.MAP_FAILED) {
        throw new RuntimeException(s"mmap failed for: $path")
      }
      var dataStart = 0L
      while (dataStart < fileSize && !(mapped + dataStart) != '\n'.toByte) {
        dataStart += 1L
      }
      if (dataStart < fileSize) dataStart += 1L
      new MappedCsv(mapped, fileSize, dataStart)
    } finally {
      unistd.close(fd)
    }
  }
}

/** Shared low-level CSV row field scanner and primitive parsers so both
 *  managed and Zone runners execute identical parsing logic.
 */
object CsvParser {
  // NYC bounding box for filtering valid trips
  inline val MinLon = -74.5
  inline val MaxLon = -72.5
  inline val MinLat = 40.4
  inline val MaxLat = 41.2

  /** Mutable reusable cursor holding the 14 field byte ranges of one CSV row. */
  final class RowFields {
    val starts = new Array[Long](14)
    val ends = new Array[Long](14)
  }

  /** Find the end of the current line (excluding trailing \r/\n) and advance nextLineStart. */
  def splitRow(
      base: Ptr[Byte],
      lineStart: Long,
      lineEnd: Long,
      out: RowFields
  ): Boolean = {
    var field = 0
    var pos = lineStart
    var fieldStart = lineStart
    while (pos < lineEnd && field < 13) {
      if (!(base + pos) == ','.toByte) {
        out.starts(field) = fieldStart
        out.ends(field) = pos
        field += 1
        fieldStart = pos + 1L
      }
      pos += 1L
    }
    if (field != 13) return false
    out.starts(13) = fieldStart
    out.ends(13) = lineEnd
    true
  }

  def parseInt(base: Ptr[Byte], start: Long, end: Long): Int = {
    var pos = start
    if (pos >= end) return 0
    var neg = false
    val first = !(base + pos)
    if (first == '-'.toByte) {
      neg = true
      pos += 1L
    } else if (first == '+'.toByte) {
      pos += 1L
    }
    var acc = 0
    while (pos < end) {
      val d = !(base + pos) - '0'.toByte
      if (d < 0 || d > 9) return 0
      acc = acc * 10 + d
      pos += 1L
    }
    if (neg) -acc else acc
  }

  def parseDouble(base: Ptr[Byte], start: Long, end: Long): Double = {
    var pos = start
    if (pos >= end) return 0.0
    var neg = false
    val first = !(base + pos)
    if (first == '-'.toByte) {
      neg = true
      pos += 1L
    } else if (first == '+'.toByte) {
      pos += 1L
    }
    var intPart = 0L
    while (pos < end) {
      val b = !(base + pos)
      if (b == '.'.toByte) {
        pos += 1L
        var fracPart = 0L
        var scale = 1.0
        while (pos < end) {
          val d = !(base + pos) - '0'.toByte
          if (d >= 0 && d <= 9) {
            if (scale < 1e15) {
              fracPart = fracPart * 10L + d
              scale *= 10.0
            }
          }
          pos += 1L
        }
        val res = intPart.toDouble + fracPart.toDouble / scale
        return if (neg) -res else res
      }
      val d = b - '0'.toByte
      if (d >= 0 && d <= 9) {
        intPart = intPart * 10L + d
      }
      pos += 1L
    }
    val res = intPart.toDouble
    if (neg) -res else res
  }

  /** Extract hour (0..23) from "YYYY-MM-DD HH:MM:SS" (bytes 11..12). */
  def parseHour(base: Ptr[Byte], start: Long, end: Long): Int = {
    if (end - start < 13L) return 0
    val h1 = !(base + start + 11L) - '0'.toByte
    val h2 = !(base + start + 12L) - '0'.toByte
    if (h1 < 0 || h1 > 9 || h2 < 0 || h2 > 9) 0
    else h1 * 10 + h2
  }

  /** FNV-1a 32-bit hash over ASCII bytes + hour, identical for managed and Zone. */
  def hashMedallionHour(base: Ptr[Byte], start: Long, len: Int, hour: Int): Int = {
    var h = 0x811c9dc5
    var i = 0
    while (i < len) {
      h ^= (!(base + start + i.toLong) & 0xff)
      h *= 0x01000193
      i += 1
    }
    h ^= (hour & 0xff)
    h *= 0x01000193
    h
  }

  def hashStringHour(s: String, hour: Int): Int = {
    var h = 0x811c9dc5
    var i = 0
    val len = s.length
    while (i < len) {
      h ^= (s.charAt(i).toInt & 0xff)
      h *= 0x01000193
      i += 1
    }
    h ^= (hour & 0xff)
    h *= 0x01000193
    h
  }

  def hashByteArrayHour(arr: Array[Byte], hour: Int): Int = {
    var h = 0x811c9dc5
    var i = 0
    val len = arr.length
    while (i < len) {
      h ^= (arr(i).toInt & 0xff)
      h *= 0x01000193
      i += 1
    }
    h ^= (hour & 0xff)
    h *= 0x01000193
    h
  }

  def bytesEqual(a: Array[Byte], b: Array[Byte]): Boolean = {
    val len = a.length
    if (len != b.length) return false
    var i = 0
    while (i < len) {
      if (a(i) != b(i)) return false
      i += 1
    }
    true
  }

  def isValidTrip(
      tripTimeSecs: Int,
      tripDistance: Double,
      pickupLon: Double,
      pickupLat: Double,
      dropoffLon: Double,
      dropoffLat: Double
  ): Boolean = {
    tripDistance > 0.0 && tripDistance < 500.0 &&
    tripTimeSecs > 0 && tripTimeSecs < 86400 &&
    pickupLon >= MinLon && pickupLon <= MaxLon &&
    pickupLat >= MinLat && pickupLat <= MaxLat &&
    dropoffLon >= MinLon && dropoffLon <= MaxLon &&
    dropoffLat >= MinLat && dropoffLat <= MaxLat
  }

  def copyAsciiString(base: Ptr[Byte], start: Long, end: Long): String = {
    val len = (end - start).toInt
    if (len <= 0) return ""
    val arr = new Array[Byte](len)
    var i = 0
    while (i < len) {
      arr(i) = !(base + start + i.toLong)
      i += 1
    }
    new String(arr, 0, len)
  }

  inline def copyBytesToPtr(src: Ptr[Byte], dst: Ptr[Byte], len: Int): Unit = {
    if (len > 0) {
      string.memcpy(dst, src, len.toUSize)
    }
  }
}

final class WorkerSummary {
  var totalRows: Long = 0L
  var validRows: Long = 0L
  var batchCount: Long = 0L
  var uniqueBatchKeys: Long = 0L
  var sumDist: Double = 0.0
  var sumSpeed: Double = 0.0
  var maxDist: Double = 0.0
  var checksum: Long = 0L

  private var latBuf = new Array[Long](256)
  private var latLen = 0

  def recordBatchLatency(nanos: Long): Unit = {
    if (latLen == latBuf.length) {
      val next = new Array[Long](latBuf.length * 2)
      System.arraycopy(latBuf, 0, next, 0, latLen)
      latBuf = next
    }
    latBuf(latLen) = nanos
    latLen += 1
  }

  def latencies: Array[Long] = {
    val res = new Array[Long](latLen)
    System.arraycopy(latBuf, 0, res, 0, latLen)
    res
  }
}
