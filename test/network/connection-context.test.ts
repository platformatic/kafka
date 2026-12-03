import { deepStrictEqual } from 'node:assert/strict'
import { AsyncLocalStorage } from 'node:async_hooks'
import { once } from 'node:events'
import { type AddressInfo, createServer } from 'node:net'
import test, { type TestContext } from 'node:test'
import { connectionsApiChannel, type ConnectionDiagnosticEvent } from '../../src/diagnostic.ts'
import { Connection, type ConnectionOptions } from '../../src/network/connection.ts'
import { Writer } from '../../src/protocol/writer.ts'

async function setup (t: TestContext, options?: ConnectionOptions) {
  const server = createServer(socket => socket.resume())
  const connection = new Connection('test', options)
  t.after(async () => {
    await connection.close()
    await new Promise<void>(resolve => server.close(() => resolve()))
  })
  server.listen(0, '127.0.0.1')
  await once(server, 'listening')
  await connection.connect('127.0.0.1', (server.address() as AddressInfo).port)

  const storage = new AsyncLocalStorage<string>()
  const observations: [phase: string, id: number, store: string | undefined][] = []
  function record (phase: string, id: number) {
    observations.push([phase, id, storage.getStore()])
  }
  for (const phase of ['start', 'end', 'asyncStart', 'asyncEnd', 'error'] as const) {
    const channel = connectionsApiChannel[phase]
    const listener = (message: unknown) => {
      const event = message as ConnectionDiagnosticEvent<{ correlationId: number }>
      if (event.connection === connection) {
        record(phase, event.correlationId)
      }
    }
    channel.subscribe(listener)
    t.after(() => channel.unsubscribe(listener))
  }

  function send (
    id: number,
    store: string | undefined,
    options: { gate?: Promise<void>; noResponse?: boolean; parseError?: Error } = {}
  ) {
    const submit = () =>
      new Promise<Error | null>(resolve => {
        connection.send(
          0,
          0,
          () => {
            record('payload', id)
            const payload = Writer.create().appendInt8(id)
            payload.context.noResponse = options.noResponse
            return options.gate ? options.gate.then(() => payload) : payload
          },
          correlationId => {
            record('parse', correlationId)
            if (options.parseError) throw options.parseError
          },
          false,
          false,
          error => {
            record('callback', id)
            resolve(error)
          }
        )
      })
    return store === undefined ? submit() : storage.run(store, submit)
  }

  return { connection, storage, observations, send }
}

test('Connection.send preserves context when the payload queue is backlogged', async t => {
  const { observations, send } = await setup(t)
  const gate = Promise.withResolvers<void>()
  const first = send(1, 'first', { gate: gate.promise, noResponse: true })
  const second = send(2, 'second', { noResponse: true })
  const third = send(3, undefined, { noResponse: true })
  deepStrictEqual(observations, [['payload', 1, 'first']])
  gate.resolve()

  deepStrictEqual(await Promise.all([first, second, third]), [null, null, null])
  deepStrictEqual(observations, [
    ['payload', 1, 'first'],
    ['start', 1, 'first'],
    ['callback', 1, 'first'],
    ['end', 1, 'first'],
    ['payload', 2, 'second'],
    ['start', 2, 'second'],
    ['callback', 2, 'second'],
    ['end', 2, 'second'],
    ['payload', 3, undefined],
    ['start', 3, undefined],
    ['callback', 3, undefined],
    ['end', 3, undefined]
  ])
})

test('Connection.send preserves context when the request queue is saturated and when handling responses', async t => {
  const { connection, storage, observations, send } = await setup(t, { maxInflights: 1 })

  const parseError = new Error('test response parser error')
  const first = send(1, 'first')
  const second = send(2, 'second', { parseError })
  // Payload creation is synchronous, but the second write must wait for the first response.
  deepStrictEqual(observations, [
    ['payload', 1, 'first'],
    ['start', 1, 'first'],
    ['end', 1, 'first'],
    ['payload', 2, 'second']
  ])

  storage.run('socket', () => {
    // A single socket data event can contain multiple response frames.
    const frames = Writer.create().appendInt32(4).appendInt32(1).appendInt32(4).appendInt32(2)
    connection.socket.emit('data', frames.buffer)
    deepStrictEqual(storage.getStore(), 'socket')
  })

  deepStrictEqual(await Promise.all([first, second]), [null, parseError])
  deepStrictEqual(observations, [
    ['payload', 1, 'first'],
    ['start', 1, 'first'],
    ['end', 1, 'first'],
    ['payload', 2, 'second'],
    ['parse', 1, 'first'],
    ['asyncStart', 1, 'first'],
    ['callback', 1, 'first'],
    ['start', 2, 'second'],
    ['end', 2, 'second'],
    ['asyncEnd', 1, 'first'],
    ['parse', 2, 'second'],
    ['error', 2, 'second'],
    ['asyncStart', 2, 'second'],
    ['callback', 2, 'second'],
    ['asyncEnd', 2, 'second']
  ])
})

test('Connection.send preserves context when the socket drains or closes', async t => {
  const { connection, storage, observations, send } = await setup(t, { handleBackPressure: true })
  // Make each write signal backpressure without relying on OS buffer sizes.
  t.mock.method(connection.socket, 'write', () => false)
  const first = send(1, 'first', { noResponse: true })
  const second = send(2, 'second', { noResponse: true })
  const third = send(3, 'third', { noResponse: true })
  deepStrictEqual(observations, [
    ['payload', 1, 'first'],
    ['start', 1, 'first'],
    ['callback', 1, 'first'],
    ['end', 1, 'first'],
    ['payload', 2, 'second'],
    ['payload', 3, 'third']
  ])

  storage.run('socket', () => connection.socket.emit('drain'))
  deepStrictEqual(await Promise.all([first, second]), [null, null])
  await connection.close()
  deepStrictEqual((await third)?.message, 'Connection closed')
  deepStrictEqual(observations.slice(6), [
    ['start', 2, 'second'],
    ['callback', 2, 'second'],
    ['end', 2, 'second'],
    ['callback', 3, 'third']
  ])
})
