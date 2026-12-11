import { deepStrictEqual, ok, strictEqual } from 'node:assert'
import { once } from 'node:events'
import { connect } from 'node:net'
import { test } from 'node:test'
import {
  CorruptedRecordsBatchError,
  MessagesStreamModes,
  type SocketFactory,
  stringDeserializers,
  stringSerializers
} from '../../../src/index.ts'
import { createConsumer, createProducer, createTopic } from '../../helpers.ts'

const marker = 'check-crcs-marker'

// Changes the first byte of the marker in what is received from the broker, as a corruption in transit would do
const corruptingSocketFactory: SocketFactory = ({ host, port }) => {
  const socket = connect({ host, port })
  const emit = socket.emit

  socket.emit = function (this: typeof socket, event: string | symbol, ...args: unknown[]): boolean {
    if (event === 'data') {
      const chunk = args[0] as Buffer
      const index = chunk.indexOf(marker)

      if (index !== -1) {
        chunk[index] ^= 0xff
      }
    }

    return Reflect.apply(emit, this, [event, ...args])
  } as typeof socket.emit

  return socket
}

async function produce (t: Parameters<typeof createProducer>[0], compression?: 'gzip'): Promise<string> {
  const topic = await createTopic(t, true)
  const producer = createProducer(t, { serializers: stringSerializers })

  await producer.send({
    messages: [
      { topic, key: 'first', value: 'first-value' },
      { topic, key: 'second', value: marker }
    ],
    compression
  })

  return topic
}

for (const compression of [undefined, 'gzip'] as const) {
  test(`checkCrcs should deliver the batches which match their CRC (compression: ${compression ?? 'none'})`, async t => {
    const topic = await produce(t, compression)
    const consumer = createConsumer(t, { deserializers: stringDeserializers, checkCrcs: true })
    const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST, maxFetches: 1 })

    const values: string[] = []
    for await (const message of stream) {
      values.push(message.value)
    }

    deepStrictEqual(values, ['first-value', marker])
  })
}

test('a corrupted batch should be delivered as it is without checkCrcs', async t => {
  const topic = await produce(t)
  const consumer = createConsumer(t, { deserializers: stringDeserializers, socketFactory: corruptingSocketFactory })
  const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST, maxFetches: 1 })

  const values: string[] = []
  for await (const message of stream) {
    values.push(message.value)
  }

  strictEqual(values.length, 2)
  strictEqual(values[0], 'first-value')
  strictEqual(values[1].slice(1), marker.slice(1))
  strictEqual(values[1] === marker, false)
})

test('checkCrcs should fail the stream with a corrupted batch', async t => {
  const topic = await produce(t)
  const consumer = createConsumer(t, {
    deserializers: stringDeserializers,
    socketFactory: corruptingSocketFactory,
    checkCrcs: true
  })
  const stream = await consumer.consume({ topics: [topic], mode: MessagesStreamModes.EARLIEST })

  const values: string[] = []
  stream.on('data', message => values.push(message.value))

  const [error] = await once(stream, 'error')

  ok(error instanceof CorruptedRecordsBatchError)
  strictEqual(error.code, 'PLT_KFK_CORRUPTED_RECORDS_BATCH')
  strictEqual(error.firstOffset, 0n)
  ok(stream.destroyed)

  // Nothing of the batch is delivered, not even the record which was not changed
  deepStrictEqual(values, [])
})
