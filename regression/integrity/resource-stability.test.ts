import { ok, strictEqual } from 'node:assert'
import { test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { MessagesStreamModes } from '../../src/index.ts'
import {
  assertResourceStability,
  collectMessages,
  createRegressionConsumer,
  createRegressionProducer,
  createRegressionTopic,
  createResourceSampler,
  produceJsonMessages,
  type ConsumedValue,
  writeRegressionArtifact
} from '../helpers/index.ts'

function jsonDeserializers () {
  return {
    key: (data: Buffer | undefined) => data?.toString() ?? '',
    value: (data: Buffer | undefined) => JSON.parse(data?.toString() ?? '{}') as ConsumedValue,
    headerKey: (data: Buffer | undefined) => data?.toString() ?? '',
    headerValue: (data: Buffer | undefined) => data?.toString() ?? ''
  }
}

test('regression: resource sampler captures stable memory during sustained consume', { timeout: 60_000 }, async t => {
  // This is the CI-friendly counterpart to the heavier memory job. It records the
  // same envelope data and fails on obvious runaway growth during a bounded run.
  const total = 300
  const topic = await createRegressionTopic(t, 1)
  await produceJsonMessages(t, topic, total)

  const consumer = createRegressionConsumer<string, ConsumedValue, string, string>(t, { deserializers: jsonDeserializers() })
  await consumer.topics.trackAll(topic)
  await consumer.joinGroup()

  const sampler = createResourceSampler(50)
  const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST, autocommit: true })
  const messages = await collectMessages(stream, total)
  // Leave one extra sampler interval after the stream closes so the final sample
  // captures post-consume memory instead of only in-flight consumption.
  await sleep(100)
  const samples = sampler.stop()

  await writeRegressionArtifact('resource-stability', { samples, total })

  strictEqual(messages.length, total)
  assertResourceStability(samples)
})

test('regression: a large compressed response is not decoded before it is read', { timeout: 60_000 }, async t => {
  // 40 MB of values which are a few hundred KB once compressed, so that a single fetch returns all of them
  const batches = 40
  const batchSize = 1000
  const topic = await createRegressionTopic(t, 1)
  const producer = createRegressionProducer(t, { compression: 'gzip' })
  const value = 'x'.repeat(1024)
  for (let i = 0; i < batches; i++) {
    await producer.send({ messages: Array.from({ length: batchSize }, () => ({ topic, value })) })
  }

  const consumer = createRegressionConsumer(t)
  const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST, autocommit: false })
  const before = process.memoryUsage().arrayBuffers
  const iterator = stream[Symbol.asyncIterator]()
  await iterator.next()
  const grown = process.memoryUsage().arrayBuffers - before

  ok(grown < 10 * 1024 * 1024, `Reading one message grew the buffers by ${grown} bytes`)

  let count = 1
  while (count < batches * batchSize) {
    await iterator.next()
    count++
  }
  await iterator.return!()
})
