import { deepStrictEqual, rejects, throws } from 'node:assert'
import { test, type TestContext } from 'node:test'
import { kGetApi, kGetBootstrapConnection, kGetConnection, kMetadata } from '../../../src/clients/base/base.ts'
import type { ClusterMetadata } from '../../../src/clients/base/types.ts'
import {
  type BufferFullError,
  type Connection,
  Producer,
  type ProducerOptions,
  TimeoutError,
  UserError
} from '../../../src/index.ts'
import { mockMethod } from '../../helpers.ts'

type ConnectionCallback = (error: Error | null, connection?: Connection) => void
type ResponseCallback = (error: Error | null, response?: unknown) => void

function respondWithOffset (callback: ResponseCallback): void {
  callback(null, {
    throttleTimeMs: 0,
    responses: [{ name: 'test', partitionResponses: [{ index: 0, errorCode: 0, baseOffset: 10n }] }]
  })
}

// A producer whose metadata, connections and Produce API are mocked, so that each test decides when they answer
interface Harness {
  producer: Producer
  connect: (callback: ConnectionCallback) => void
  respond: (callback: ResponseCallback) => void
  writes: number
  producerIds: number
  // Called each time the Produce API has been obtained, once the request was written or not
  onApi: () => void
}

function createMetadata (): ClusterMetadata {
  return {
    id: 'cluster',
    brokers: new Map([[1, { host: '127.0.0.1', port: 9092, rack: null }]]),
    controllerId: 1,
    lastUpdate: Date.now(),
    topics: new Map([
      [
        'test',
        {
          id: 'test',
          partitions: [{ leader: 1, leaderEpoch: 0, replicas: [1], isr: [1], offlineReplicas: [] }],
          partitionsCount: 1,
          lastUpdate: Date.now()
        }
      ]
    ])
  }
}

function createHarness (t: TestContext, options: Partial<ProducerOptions<Buffer, Buffer, Buffer, Buffer>> = {}): Harness {
  const producer = new Producer({
    clientId: 'buffer-limits',
    bootstrapBrokers: ['127.0.0.1:9092'],
    strict: true,
    retries: 100,
    retryDelay: 10,
    ...options
  })

  t.after(() => producer.close(true))

  const harness: Harness = {
    producer,
    connect: callback => callback(null, {} as Connection),
    respond: respondWithOffset,
    writes: 0,
    producerIds: 0,
    onApi: () => {}
  }

  mockMethod(producer, kMetadata, () => true, null, undefined, (_, ...args) => {
    args.at(-1)(null, createMetadata())
    return true
  })

  mockMethod(producer, kGetConnection, () => true, null, undefined, (_, ...args) => {
    harness.connect(args.at(-1))
    return true
  })

  mockMethod(producer, kGetBootstrapConnection, () => true, null, undefined, (_, callback) => {
    callback(null, {} as Connection)
    return true
  })

  mockMethod(producer, kGetApi, () => true, null, undefined, (_, name, callback) => {
    if (name === 'InitProducerId') {
      harness.producerIds++

      const initProducerId = (...apiArgs: unknown[]) => {
        ;(apiArgs.at(-1) as (error: Error | null, response: unknown) => void)(null, {
          producerId: 1n,
          producerEpoch: 0
        })
      }

      callback(null, Object.assign(initProducerId, { version: 0 }))
      return true
    }

    callback(null, (...apiArgs: unknown[]) => {
      harness.writes++
      harness.respond(apiArgs.at(-1) as ResponseCallback)
    })

    harness.onApi()
    return true
  })

  return harness
}

function message (value: string) {
  return { topic: 'test', partition: 0, value: Buffer.from(value) }
}

function isBufferFull (expected: { bufferedMessages: number; bufferedBytes: number }) {
  return (error: BufferFullError) => {
    deepStrictEqual(
      { code: error.code, bufferedMessages: error.bufferedMessages, bufferedBytes: error.bufferedBytes },
      { code: 'PLT_KFK_BUFFER_FULL', ...expected }
    )
    return true
  }
}

// Produce responses wait until release() is called
function holdResponses (harness: Harness): () => void {
  const held: ResponseCallback[] = []

  harness.respond = callback => {
    held.push(callback)
  }

  return () => {
    harness.respond = respondWithOffset

    for (const callback of held.splice(0)) {
      respondWithOffset(callback)
    }
  }
}

// Connection attempts wait until release() is called
function holdConnections (harness: Harness): () => void {
  const held: ConnectionCallback[] = []

  harness.connect = callback => {
    held.push(callback)
  }

  return () => {
    harness.connect = callback => callback(null, {} as Connection)

    for (const callback of held.splice(0)) {
      callback(null, {} as Connection)
    }
  }
}

test('send() should fail with a BufferFullError when maxBufferedMessages would be exceeded', async t => {
  const harness = createHarness(t, { maxBufferedMessages: 3 })
  const release = holdResponses(harness)

  const first = harness.producer.send({ messages: [message('a'), message('b')] })
  const second = harness.producer.send({ messages: [message('c'), message('d')] })
  const third = harness.producer.send({ messages: [message('e')] })

  await rejects(second, isBufferFull({ bufferedMessages: 2, bufferedBytes: 2 }))

  release()
  await Promise.all([first, third])

  // Once the sends have completed, their messages are released
  await harness.producer.send({ messages: [message('f'), message('g'), message('h')] })
})

test('send() should fail with a BufferFullError when maxBufferedBytes would be exceeded', async t => {
  const harness = createHarness(t, { maxBufferedBytes: 10 })
  const release = holdResponses(harness)

  const first = harness.producer.send({ messages: [message('aaaaaa')] })
  const second = harness.producer.send({ messages: [message('bbbbbb')] })
  const third = harness.producer.send({ messages: [message('cccc')] })

  await rejects(second, isBufferFull({ bufferedMessages: 1, bufferedBytes: 6 }))

  release()
  await Promise.all([first, third])

  await harness.producer.send({ messages: [message('dddddddddd')] })
})

test('send() should always fail with a BufferFullError when it has more messages than maxBufferedMessages', async t => {
  const harness = createHarness(t, { maxBufferedMessages: 1 })

  await rejects(
    harness.producer.send({ messages: [message('a'), message('b')] }),
    isBufferFull({ bufferedMessages: 0, bufferedBytes: 0 })
  )
})

test('send() should count the messages of a timed out send until its request is done', async t => {
  const harness = createHarness(t, { maxBufferedMessages: 1, sendTimeout: 50 })
  const release = holdConnections(harness)

  await rejects(harness.producer.send({ messages: [message('a')] }), (error: Error) => error instanceof TimeoutError)

  // The request of the timed out send has not been done yet
  await rejects(harness.producer.send({ messages: [message('b')] }), isBufferFull({ bufferedMessages: 1, bufferedBytes: 1 }))

  release()
  await harness.producer.send({ messages: [message('c')] })
})

test('send() should count the messages waiting for the linger', async t => {
  const harness = createHarness(t, { maxBufferedMessages: 3, linger: 50 })

  const first = harness.producer.send({ messages: [message('a'), message('b')] })
  const second = harness.producer.send({ messages: [message('c'), message('d')] })
  const third = harness.producer.send({ messages: [message('e')] })

  await rejects(second, isBufferFull({ bufferedMessages: 2, bufferedBytes: 2 }))
  await Promise.all([first, third])
})

test('constructor should validate maxBufferedMessages and maxBufferedBytes', () => {
  for (const option of ['maxBufferedMessages', 'maxBufferedBytes']) {
    for (const value of [0, 1.5]) {
      throws(
        () => new Producer({ clientId: 'buffer-limits', bootstrapBrokers: ['127.0.0.1:9092'], strict: true, [option]: value }),
        (error: Error) => error instanceof UserError && error.message.includes(option)
      )
    }
  }
})
