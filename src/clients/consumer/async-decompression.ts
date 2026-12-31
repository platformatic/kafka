import { type FetchRequest, type FetchResponse } from '../../apis/consumer/fetch-v17.ts'
import { type API, type Callback } from '../../apis/definitions.ts'
import { type GenericError, UnsupportedCompressionError } from '../../errors.ts'
import { type Connection } from '../../network/connection.ts'
import { type CompressionAlgorithmSpecification, compressionsAlgorithmsByBitmask } from '../../protocol/compression.ts'
import { IS_COMPRESSED, readRawRecordsBatch } from '../../protocol/records.ts'

/*
  The default of the asyncDecompression option. Below this compressed size a batch is decompressed on the main thread:
  there the trip to the thread pool costs more CPU than it saves.
*/
export const defaultAsyncDecompressionThreshold = 16 * 1024

/*
  Decodes the batches of a Fetch response read with rawRecords.

  A compressed batch of at least threshold bytes is decompressed on the libuv thread pool when its algorithm
  supports it, so the batches of a response are decompressed in parallel. Every other batch is decoded at
  once, as when the response is parsed. The callback runs once every batch is decoded, synchronously when none had to
  wait, so the response is delivered whole and the batches keep their order.
*/
export function readRawRecords (
  response: FetchResponse,
  threshold: number,
  callback: (error: Error | null) => void
): void {
  let pending = 1
  let failed = false

  function done (error: Error | null): void {
    if (failed) {
      return
    }

    if (error) {
      failed = true
      callback(error)
      return
    }

    if (--pending === 0) {
      callback(null)
    }
  }

  try {
    for (const topic of response.responses) {
      for (const partition of topic.partitions) {
        for (const batch of partition.records ?? []) {
          const raw = batch.rawRecords

          // The batch was decoded while the response was parsed
          if (!raw) {
            continue
          }

          const compression = batch.attributes & IS_COMPRESSED

          if (compression === 0) {
            readRawRecordsBatch(batch, raw)
            continue
          }

          const algorithm = compressionsAlgorithmsByBitmask[compression] as CompressionAlgorithmSpecification | undefined

          if (!algorithm) {
            throw new UnsupportedCompressionError(`Unsupported compression algorithm with bitmask ${compression}`)
          }

          if (!algorithm.decompress || raw.length < threshold) {
            readRawRecordsBatch(batch, algorithm.decompressSync(raw))
            continue
          }

          pending++
          algorithm.decompress(raw, (error, records) => {
            if (error || failed) {
              done(error)
              return
            }

            try {
              readRawRecordsBatch(batch, records!)
            } catch (error) {
              done(error as Error)
              return
            }

            done(null)
          })
        }
      }
    }
  } catch (error) {
    done(error as Error)
    return
  }

  done(null)
}

/*
  Wraps the Fetch API so that the response is read raw and then decoded by readRawRecords. A failure to decode is
  reported like a failure to parse the response.
*/
export function withAsyncDecompression (
  api: API<FetchRequest, FetchResponse>,
  threshold: number
): API<FetchRequest, FetchResponse> {
  const raw = api.bind({ rawRecords: true })

  function fetchWithAsyncDecompression (connection: Connection, ...args: unknown[]): void {
    const callback = args.pop() as Callback<FetchResponse>

    raw(connection, ...(args as FetchRequest), (error: Error | null, result?: FetchResponse) => {
      // A response with errors in some partitions is attached to the error
      const response = result ?? ((error as GenericError | null)?.response as FetchResponse | undefined)

      if (!response) {
        callback(error, result!)
        return
      }

      readRawRecords(response, threshold, decodeError => {
        if (decodeError) {
          callback(decodeError, undefined as unknown as FetchResponse)
        } else {
          callback(error, result!)
        }
      })
    })
  }

  return Object.assign(fetchWithAsyncDecompression, {
    async: api.async,
    key: api.key,
    version: api.version
  }) as unknown as API<FetchRequest, FetchResponse>
}
