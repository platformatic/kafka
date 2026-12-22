import { ok, strictEqual } from 'node:assert'
import { test } from 'node:test'
import {
  benchmarkConsumerStream,
  benchmarkSmallBatchesConsumer,
  compareWithStoredBaseline,
  performanceIterations,
  performanceLane,
  performanceSamples,
  runSampledPerformanceBenchmark,
  scalingFailRatio,
  smallBatchesMessages
} from './helpers.ts'
import { writeRegressionArtifact } from '../helpers/index.ts'

test('performance regression: stream consumer throughput stays within baseline envelope', { timeout: 120_000 }, async t => {
  const result = await runSampledPerformanceBenchmark('consumer-stream', () => benchmarkConsumerStream(t))
  const comparison = await compareWithStoredBaseline(result)

  await writeRegressionArtifact(`consumer-stream-performance-${performanceLane}`, { result, comparison })

  strictEqual(result.messages, performanceIterations())
  strictEqual(result.runs?.length, performanceSamples())
  ok(result.messagesPerSecond > 0)
  ok(result.bytesPerSecond === undefined || result.bytesPerSecond > 0)
})

test(
  'performance regression #686: a backpressured consumer of small record batches does not slow down with the size of the fetch',
  { timeout: 300_000 },
  async t => {
    const { result, reference, scalingRatio } = await benchmarkSmallBatchesConsumer(t)

    await writeRegressionArtifact(`consumer-stream-small-batches-performance-${performanceLane}`, {
      result,
      reference,
      scalingRatio
    })

    strictEqual(result.messages, smallBatchesMessages)
    strictEqual(result.runs?.length, performanceSamples())

    /*
      Only the ratio is checked. It holds on any machine and needs no baseline, while the throughput itself
      comes from runs of a few tens of milliseconds, which are too short for the envelope of a baseline.
    */
    ok(
      scalingRatio <= scalingFailRatio(),
      `a message is ${scalingRatio.toFixed(1)} times slower when its fetch holds the whole backlog: ` +
        `large fetches=${Math.round(result.messagesPerSecond)} messages/s, ` +
        `small fetches=${Math.round(reference.messagesPerSecond)} messages/s`
    )
  }
)
