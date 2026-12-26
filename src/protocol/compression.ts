import { DynamicBuffer } from '@platformatic/dynamic-buffer'
import { lz4Compress, lz4Decompress, snappyCompress, snappyDecompress } from '@platformatic/wasm-utils'
import zlib from 'node:zlib'
import { UnsupportedCompressionError } from '../errors.ts'

const { gzip, zstdCompressSync, zstdDecompressSync, gzipSync, gunzipSync } = zlib
const { gunzip, zstdDecompress } = zlib

export type SyncCompressionPhase = (data: Buffer | DynamicBuffer) => Buffer
export type AsyncCompressionPhase = (data: Buffer | DynamicBuffer) => Promise<Buffer>
export type CompressionOperation = (data: Buffer) => Buffer
export type CallbackCompressionPhase = (data: Buffer, callback: (error: Error | null, result?: Buffer) => void) => void

export interface CompressionAlgorithmSpecification {
  compress?: AsyncCompressionPhase
  compressSync: SyncCompressionPhase
  decompressSync: SyncCompressionPhase
  // Decompresses on the libuv thread pool, see the asyncDecompression option of the consumer
  decompress?: CallbackCompressionPhase
  bitmask: number
  available?: boolean
}

export const CompressionAlgorithms = {
  NONE: 'none',
  GZIP: 'gzip',
  SNAPPY: 'snappy',
  LZ4: 'lz4',
  ZSTD: 'zstd'
} as const

export const allowedCompressionsAlgorithms = Object.values(CompressionAlgorithms) as CompressionAlgorithmValue[]
export type CompressionAlgorithm = keyof typeof CompressionAlgorithms
export type CompressionAlgorithmValue = (typeof CompressionAlgorithms)[keyof typeof CompressionAlgorithms]

function ensureBuffer (data: Buffer | DynamicBuffer): Buffer {
  return DynamicBuffer.isDynamicBuffer(data) ? (data as DynamicBuffer).buffer : (data as Buffer)
}

function gzipAsync (data: Buffer | DynamicBuffer): Promise<Buffer> {
  const { promise, resolve, reject } = Promise.withResolvers<Buffer>()

  gzip(ensureBuffer(data), (error, result) => {
    if (error) {
      reject(error)
    } else {
      resolve(result)
    }
  })

  return promise
}

/*
  Node.js returns to the main thread after each chunk of output, and with the default chunk of 16 KB a batch of 1 MB
  still costs the main thread a quarter to a half of what decompressing it synchronously costs. So the chunk is sized
  to hold the whole output: gzip records its size, otherwise it is estimated from the compressed size.
*/
const MIN_DECOMPRESSION_CHUNK = 64 * 1024
const MAX_DECOMPRESSION_CHUNK = 8 * 1024 * 1024
const ESTIMATED_COMPRESSION_RATIO = 4

// The last four bytes of a gzip member are the size of its content, modulo 2^32
function gzipContentSize (data: Buffer): number {
  return data.length >= 18 ? data.readUInt32LE(data.length - 4) : 0
}

function decompressAsync (
  operation: typeof gunzip,
  data: Buffer,
  expectedSize: number,
  callback: (error: Error | null, result?: Buffer) => void
): void {
  // One byte more than the output, otherwise a full chunk makes Node.js allocate another one before it can end
  const size = (expectedSize || data.length * ESTIMATED_COMPRESSION_RATIO) + 1
  const chunkSize = Math.min(Math.max(size, MIN_DECOMPRESSION_CHUNK), MAX_DECOMPRESSION_CHUNK)

  operation(data, { chunkSize }, (error, result) => {
    if (error) {
      callback(error)
      return
    }

    // The output keeps its whole chunk alive, so it is copied when the estimate left most of the chunk unused
    if (result.buffer.byteLength - result.byteLength > result.byteLength >> 2) {
      result = Buffer.copyBytesFrom(result)
    }

    callback(null, result)
  })
}

const snappyCompressSync: CompressionOperation = snappyCompress
const lz4CompressFrameSync: CompressionOperation = lz4Compress
const lz4DecompressFrameSync: CompressionOperation = lz4Decompress
const xerialSnappyHeader = Buffer.from([0x82, 0x53, 0x4e, 0x41, 0x50, 0x50, 0x59, 0x00])

function snappyDecompressSync (data: Buffer): Buffer {
  if (!data.subarray(0, xerialSnappyHeader.length).equals(xerialSnappyHeader)) {
    return snappyDecompress(data)
  }

  const decompressed = new DynamicBuffer()
  let offset = 16

  while (offset < data.length) {
    /* c8 ignore next 3 - Hard to test */
    if (offset + 4 > data.length) {
      throw new Error('Invalid xerial snappy chunk length')
    }

    const chunkLength = data.readUInt32BE(offset)
    offset += 4

    /* c8 ignore next 3 - Hard to test */
    if (offset + chunkLength > data.length) {
      throw new Error('Invalid xerial snappy chunk data')
    }

    decompressed.append(snappyDecompress(data.subarray(offset, offset + chunkLength)))
    offset += chunkLength
  }

  return decompressed.buffer
}

export const compressionsAlgorithms = {
  /* c8 ignore next 8 - 'none' is actually never used but this is to please Typescript */
  none: {
    compressSync (data: Buffer | DynamicBuffer): Buffer {
      return ensureBuffer(data)
    },
    decompressSync (data: Buffer | DynamicBuffer): Buffer {
      return ensureBuffer(data)
    },
    bitmask: 0,
    available: true
  },
  gzip: {
    compress: gzipAsync,
    compressSync (data: Buffer | DynamicBuffer): Buffer {
      return gzipSync(ensureBuffer(data))
    },
    decompressSync (data: Buffer | DynamicBuffer): Buffer {
      return gunzipSync(ensureBuffer(data)) as Buffer
    },
    decompress (data: Buffer, callback: (error: Error | null, result?: Buffer) => void): void {
      decompressAsync(gunzip, data, gzipContentSize(data), callback)
    },
    bitmask: 1,
    available: true
  },
  snappy: {
    compressSync (data: Buffer | DynamicBuffer): Buffer {
      return snappyCompressSync(ensureBuffer(data))
    },
    decompressSync (data: Buffer | DynamicBuffer): Buffer {
      return snappyDecompressSync(ensureBuffer(data)) as Buffer
    },
    bitmask: 2,
    available: true
  },
  lz4: {
    compressSync (data: Buffer | DynamicBuffer): Buffer {
      return lz4CompressFrameSync(ensureBuffer(data))
    },
    decompressSync (data: Buffer | DynamicBuffer): Buffer {
      return lz4DecompressFrameSync(ensureBuffer(data))
    },
    bitmask: 3,
    available: true
  },
  zstd: {
    /* c8 ignore next 7 - Tests are only run on Node.js versions that support zstd */
    compressSync (data: Buffer | DynamicBuffer): Buffer {
      if (!zstdCompressSync) {
        throw new UnsupportedCompressionError('zstd is not supported in the current Node.js version')
      }

      return zstdCompressSync(ensureBuffer(data))
    },
    /* c8 ignore next 7 - Tests are only run on Node.js versions that support zstd */
    decompressSync (data: Buffer | DynamicBuffer): Buffer {
      if (!zstdCompressSync) {
        throw new UnsupportedCompressionError('zstd is not supported in the current Node.js version')
      }

      return zstdDecompressSync(ensureBuffer(data))
    },
    /* c8 ignore next 8 - Tests are only run on Node.js versions that support zstd */
    decompress (data: Buffer, callback: (error: Error | null, result?: Buffer) => void): void {
      if (!zstdDecompress) {
        callback(new UnsupportedCompressionError('zstd is not supported in the current Node.js version'))
        return
      }

      decompressAsync(zstdDecompress as typeof gunzip, data, 0, callback)
    },
    bitmask: 4,
    available: typeof zstdCompressSync === 'function'
  }
} as const

export const compressionsAlgorithmsByBitmask = Object.fromEntries(
  Object.values(compressionsAlgorithms).map(a => [a.bitmask, a])
)
