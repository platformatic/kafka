import { fail } from 'node:assert'
import type { TestContext } from 'node:test'
import { MessagesStreamModes, ProduceAcks } from '../../src/index.ts'
import { createBaselineStore } from '../helpers/baseline-store.ts'
import { runRegressionBenchmark } from '../helpers/benchmark-harness.ts'
import { compareBenchmarkBaseline, type BaselineComparison, type BaselineThresholds } from '../helpers/compare-baseline.ts'
import {
  collectMessages,
  createRegressionConsumer,
  createRegressionProducer,
  createRegressionTopic,
  type BenchmarkResult,
  type ConsumedValue
} from '../helpers/index.ts'

export const performanceLane = process.env.REGRESSION_LANE ?? 'local'

export function performanceIterations (): number {
  return Number(process.env.REGRESSION_PERFORMANCE_MESSAGES ?? process.env.REGRESSION_BENCHMARK_MESSAGES ?? 100)
}

export function performanceSamples (): number {
  return Number(process.env.REGRESSION_PERFORMANCE_SAMPLES ?? 3)
}

export function performanceWarmups (): number {
  return Number(process.env.REGRESSION_PERFORMANCE_WARMUPS ?? 0)
}

export function performanceThresholds (): BaselineThresholds {
  return {
    throughputFailRatio: Number(process.env.REGRESSION_THROUGHPUT_FAIL_RATIO ?? 0.85),
    latencyFailRatio: Number(process.env.REGRESSION_LATENCY_FAIL_RATIO ?? 1.2),
    memoryFailRatio: process.env.REGRESSION_MEMORY_FAIL_RATIO
      ? Number(process.env.REGRESSION_MEMORY_FAIL_RATIO)
      : undefined
  }
}

// How many times slower a message may get when the fetch which holds it grows, see benchmarkSmallBatchesConsumer
export function scalingFailRatio (): number {
  return Number(process.env.REGRESSION_SCALING_FAIL_RATIO ?? 3)
}

/*
  The size of the backlog of the small batches benchmark. It is not driven by REGRESSION_PERFORMANCE_MESSAGES:
  the benchmark only means something when a single fetch holds thousands of record batches, and when the
  backlog is several times the highWaterMark of the stream, so that the delivery is suspended over and over.
*/
export const smallBatchesMessages = 12_000
export const smallBatchesFetchSizes = { small: 64 * 1024, large: 4 * 1024 * 1024 }

export function jsonDeserializers () {
  return {
    key: (data: Buffer | undefined) => data?.toString() ?? '',
    value: (data: Buffer | undefined) => JSON.parse(data?.toString() ?? '{}') as ConsumedValue,
    headerKey: (data: Buffer | undefined) => data?.toString() ?? '',
    headerValue: (data: Buffer | undefined) => data?.toString() ?? ''
  }
}

export async function benchmarkSingleProduce (t: TestContext, iterations = performanceIterations()): Promise<BenchmarkResult> {
  const topic = await createRegressionTopic(t, 1)
  const producer = createRegressionProducer(t)
  const bytes = Array.from({ length: iterations }, (_, id) => Buffer.byteLength(JSON.stringify({ id }))).reduce(
    (total, size) => total + size,
    0
  )

  return runRegressionBenchmark('producer-single', iterations, async () => {
    for (let id = 0; id < iterations; id++) {
      await producer.send({
        messages: [{ topic, key: String(id), value: JSON.stringify({ id }) }],
        acks: ProduceAcks.LEADER
      })
    }

    return { bytes }
  })
}

export async function benchmarkBatchProduce (t: TestContext, iterations = performanceIterations()): Promise<BenchmarkResult> {
  const topic = await createRegressionTopic(t, 1)
  const producer = createRegressionProducer(t)
  const messages = Array.from({ length: iterations }, (_, id) => ({ topic, key: String(id), value: JSON.stringify({ id }) }))
  const bytes = messages.reduce((total, message) => total + Buffer.byteLength(message.value), 0)

  return runRegressionBenchmark('producer-batch', iterations, async () => {
    await producer.send({ messages, acks: ProduceAcks.LEADER })
    return { bytes }
  })
}

export async function benchmarkConsumerStream (t: TestContext, iterations = performanceIterations()): Promise<BenchmarkResult> {
  const topic = await createRegressionTopic(t, 1)
  const producer = createRegressionProducer(t)
  const messages = Array.from({ length: iterations }, (_, id) => ({ topic, key: String(id), value: JSON.stringify({ id }) }))
  const bytes = messages.reduce((total, message) => total + Buffer.byteLength(message.value), 0)
  const consumer = createRegressionConsumer<string, ConsumedValue, string, string>(t, {
    deserializers: jsonDeserializers()
  })

  await producer.send({ messages })
  await consumer.topics.trackAll(topic)
  await consumer.joinGroup()

  const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST, autocommit: false })

  return runRegressionBenchmark('consumer-stream', iterations, async () => {
    await collectMessages(stream, iterations)
    return { bytes }
  })
}

export interface SmallBatchesBenchmark {
  // The fetches which hold the whole backlog
  result: BenchmarkResult
  // The same backlog in fetches of a few hundred record batches
  reference: BenchmarkResult
  // How many times slower a message is in the large fetches
  scalingRatio: number
}

async function seedSmallBatches (t: TestContext, count: number): Promise<{ topic: string; bytes: number }> {
  const topic = await createRegressionTopic(t, 1)
  const producer = createRegressionProducer(t)
  const value = 'x'.repeat(100)

  /*
    One awaited send per message, so that each record gets a record batch of its own. This is what a service
    which produces its events one by one writes, and it is the shape which makes a fetch hold the most batches.
    Concurrent sends are faster, but they stop being one batch each the day the producer coalesces them.
  */
  for (let id = 0; id < count; id++) {
    await producer.send({ messages: [{ topic, key: String(id), value }], acks: ProduceAcks.LEADER })
  }

  await producer.close()
  return { topic, bytes: count * Buffer.byteLength(value) }
}

async function benchmarkBackpressuredConsume (
  t: TestContext,
  name: string,
  topic: string,
  count: number,
  bytes: number,
  maxBytesPerPartition: number
): Promise<BenchmarkResult> {
  const consumer = createRegressionConsumer(t)
  await consumer.topics.trackAll(topic)
  await consumer.joinGroup()

  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.EARLIEST,
    autocommit: false,
    maxBytesPerPartition
  })

  try {
    return await runRegressionBenchmark(name, count, async () => {
      /*
        A for await loop takes one message at a time while the stream pushes a whole fetch synchronously, so
        the queue is full after the first highWaterMark messages and every later read resumes a suspended
        delivery. A data listener would never fill the queue, and would measure nothing of this.
      */
      let received = 0
      let nextOffset = 0n

      for await (const message of stream) {
        if (message.offset !== nextOffset) {
          fail(`${name}: expected offset ${nextOffset}, received ${message.offset}`)
        }

        nextOffset++
        if (++received === count) {
          break
        }
      }

      return { bytes }
    })
  } finally {
    await stream.close()
    await consumer.close(true)
  }
}

/*
  Consumes a backlog of one-record batches under backpressure, in small and in large fetches.

  The time spent on a message must not depend on how many record batches its fetch holds. When resuming a
  suspended delivery walks what was already delivered (#686), a fetch costs the square of its batches: the
  large fetches then get many times slower than the small ones, while a healthy stream is at least as fast
  with them, since they save round trips. That ratio is measured within one run on one machine, so unlike a
  throughput it needs no stored baseline to be checked.
*/
export async function benchmarkSmallBatchesConsumer (
  t: TestContext,
  samples = performanceSamples(),
  warmups = performanceWarmups()
): Promise<SmallBatchesBenchmark> {
  const count = smallBatchesMessages
  const { topic, bytes } = await seedSmallBatches(t, count)
  const { small, large } = smallBatchesFetchSizes
  const runSmall = () =>
    benchmarkBackpressuredConsume(t, 'consumer-stream-small-batches-reference', topic, count, bytes, small)
  const runLarge = () => benchmarkBackpressuredConsume(t, 'consumer-stream-small-batches', topic, count, bytes, large)

  for (let index = 0; index < warmups; index++) {
    await runSmall()
    await runLarge()
  }

  const smallRuns: BenchmarkResult[] = []
  const largeRuns: BenchmarkResult[] = []

  // Interleaved, so that a drift of the machine during the test lands on both sides
  for (let index = 0; index < samples; index++) {
    smallRuns.push(await runSmall())
    largeRuns.push(await runLarge())
  }

  const result = aggregateBenchmarkRuns('consumer-stream-small-batches', largeRuns)
  const reference = aggregateBenchmarkRuns('consumer-stream-small-batches-reference', smallRuns)

  return { result, reference, scalingRatio: result.durationMs / reference.durationMs }
}

export async function runSampledPerformanceBenchmark (
  name: string,
  run: () => Promise<BenchmarkResult>,
  samples = performanceSamples(),
  warmups = performanceWarmups()
): Promise<BenchmarkResult> {
  for (let index = 0; index < warmups; index++) {
    await run()
  }

  const runs: BenchmarkResult[] = []

  for (let index = 0; index < samples; index++) {
    runs.push(await run())
  }

  return aggregateBenchmarkRuns(name, runs)
}

export function aggregateBenchmarkRuns (name: string, runs: BenchmarkResult[]): BenchmarkResult {
  if (runs.length === 0) {
    throw new Error('Cannot aggregate zero benchmark runs.')
  }

  return {
    name,
    startedAt: runs[0]!.startedAt,
    durationMs: median(runs.map(run => run.durationMs))!,
    messages: runs[0]!.messages,
    messagesPerSecond: median(runs.map(run => run.messagesPerSecond))!,
    bytes: runs[0]!.bytes,
    bytesPerSecond: median(runs.map(run => run.bytesPerSecond).filter(value => typeof value === 'number')),
    samples: runs.flatMap(run => run.samples ?? []),
    runs
  }
}

export async function compareWithStoredBaseline (result: BenchmarkResult): Promise<BaselineComparison | undefined> {
  const store = createBaselineStore()
  const baseline = await store.read(performanceLane)
  const previous = baseline?.results[result.name]

  if (previous) {
    return compareBenchmarkBaseline(result, previous, performanceThresholds())
  }

  if (process.env.REGRESSION_REQUIRE_BASELINE === '1') {
    fail(`No regression baseline found for ${performanceLane}/${result.name}.`)
  }

  console.warn(`No regression baseline found for ${performanceLane}/${result.name}; skipping comparison.`)

  return undefined
}

function median (values: number[]): number | undefined
function median (values: Array<number | undefined>): number | undefined
function median (values: Array<number | undefined>): number | undefined {
  const sorted = values.filter(value => typeof value === 'number').sort((a, b) => a - b)

  if (sorted.length === 0) {
    return undefined
  }

  const middle = Math.floor(sorted.length / 2)

  if (sorted.length % 2 === 1) {
    return sorted[middle]
  }

  return (sorted[middle - 1]! + sorted[middle]!) / 2
}
