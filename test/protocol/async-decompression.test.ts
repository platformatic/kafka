import { deepStrictEqual, ok, rejects, strictEqual } from 'node:assert'
import { randomBytes } from 'node:crypto'
import test from 'node:test'
import { type CompressionAlgorithmSpecification, compressionsAlgorithms } from '../../src/index.ts'

function decompress (algorithm: CompressionAlgorithmSpecification, data: Buffer): Promise<Buffer> {
  const { promise, resolve, reject } = Promise.withResolvers<Buffer>()

  algorithm.decompress!(data, (error, result) => {
    if (error) {
      reject(error)
    } else {
      resolve(result!)
    }
  })

  return promise
}

test('only gzip and zstd decompress on the thread pool', () => {
  strictEqual(typeof compressionsAlgorithms.gzip.decompress, 'function')
  strictEqual(typeof compressionsAlgorithms.zstd.decompress, 'function')
  strictEqual('decompress' in compressionsAlgorithms.lz4, false)
  strictEqual('decompress' in compressionsAlgorithms.snappy, false)
})

for (const name of ['gzip', 'zstd'] as const) {
  const algorithm = compressionsAlgorithms[name] as CompressionAlgorithmSpecification

  test(`${name} decompresses asynchronously what it compresses`, async () => {
    const inputs = [
      Buffer.from('test data for compression'),
      // Compresses far more than the estimated ratio, so the output takes several chunks
      Buffer.alloc(4 * 1024 * 1024, 'abcdefgh'),
      // Barely compresses
      randomBytes(256 * 1024)
    ]

    for (const input of inputs) {
      const output = await decompress(algorithm, algorithm.compressSync(input))
      deepStrictEqual(output, input)
      deepStrictEqual(output, algorithm.decompressSync(algorithm.compressSync(input)))
    }
  })

  test(`${name} decompression does not keep alive much more memory than its output`, async () => {
    // The estimated size is four times the compressed one, while this data barely compresses
    const input = randomBytes(256 * 1024)
    const output = await decompress(algorithm, algorithm.compressSync(input))

    deepStrictEqual(output, input)
    ok(output.buffer.byteLength - output.byteLength <= output.byteLength / 4)
  })

  test(`${name} asynchronous decompression reports data in another format`, async () => {
    await rejects(decompress(algorithm, Buffer.from('this is not compressed data at all, just some plain text bytes')))
  })
}
