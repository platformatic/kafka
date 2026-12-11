import { deepStrictEqual, ok, strictEqual } from 'node:assert'
import { once } from 'node:events'
import { createServer, type AddressInfo } from 'node:net'
import { test } from 'node:test'
import { baseOptionsValidator, Connection, NetworkError, Writer } from '../../src/index.ts'

for (const headerBytes of [1, 4, 13]) {
  test(
    `Connection refuses an oversized response after its length (${headerBytes} initial bytes)`,
    { timeout: 3000 },
    async t => {
      const closed = Promise.withResolvers<void>()
      const server = createServer(socket => {
        socket.on('close', closed.resolve)
        socket.once('data', () => {
          const response = Buffer.alloc(13)
          response.writeInt32BE(9)
          socket.write(response.subarray(0, headerBytes), () => {
            if (headerBytes < 4) {
              socket.write(response.subarray(headerBytes, 4))
            }
          })
        })
        socket.resume()
        t.after(() => socket.destroy())
      })
      t.after(() => new Promise<void>(resolve => server.close(() => resolve())))
      server.listen(0, '127.0.0.1')
      await once(server, 'listening')
      const port = (server.address() as AddressInfo).port
      const connection = new Connection('test', { maxResponseBytes: 8, maxInflights: 2 })
      t.after(() => connection.close())
      await connection.connect('127.0.0.1', port)

      // Include queued requests as well as requests already written to the socket.
      const requests = Array.from(
        { length: 7 },
        () =>
          new Promise<Error | null>(resolve => {
            connection.send(
              0,
              0,
              () => Writer.create(),
              () => t.assert.fail('Must not parse'),
              false,
              false,
              resolve
            )
          })
      )
      const errors = await Promise.all(requests)
      await closed.promise

      ok(connection.socket.destroyed)
      for (const error of errors) {
        ok(error instanceof NetworkError)
        strictEqual(error, errors[0])
        strictEqual(error.code, 'PLT_KFK_NETWORK')
        strictEqual(error.responseTooLarge, true)
        strictEqual(error.canRetry, false)
        strictEqual(NetworkError.isRetryable(error), false)
        deepStrictEqual(error.broker, { host: '127.0.0.1', port })
      }
    }
  )
}

for (const maxResponseBytes of [8, undefined]) {
  test(`Connection parses a response with maxResponseBytes=${maxResponseBytes}`, { timeout: 3000 }, async t => {
    const server = createServer(socket => {
      socket.once('data', (data: Buffer) => {
        const response = Writer.create().appendInt32(data.readInt32BE(8)).appendInt32(42).prependLength().buffer
        // Exercise a length prefix arriving before the rest of the response.
        socket.write(response.subarray(0, 4), () => socket.end(response.subarray(4)))
      })
      t.after(() => socket.destroy())
    })
    t.after(() => new Promise<void>(resolve => server.close(() => resolve())))
    server.listen(0, '127.0.0.1')
    await once(server, 'listening')
    const connection = new Connection('test', { maxResponseBytes })
    t.after(() => connection.close())
    await connection.connect('127.0.0.1', (server.address() as AddressInfo).port)

    const result = await new Promise<number>((resolve, reject) => {
      connection.send(
        0,
        0,
        () => Writer.create(),
        (_correlationId, _apiKey, _apiVersion, reader) => reader.readInt32(),
        false,
        false,
        (error, value) => (error ? reject(error) : resolve(value!))
      )
    })
    strictEqual(result, 42)
  })
}

test('maxResponseBytes validation', () => {
  const options = { clientId: 'test', bootstrapBrokers: ['localhost:9092'] }
  for (const maxResponseBytes of [0, -1, 'x']) {
    strictEqual(baseOptionsValidator({ ...options, maxResponseBytes }), false)
    ok(baseOptionsValidator.errors?.some(error => error.instancePath === '/maxResponseBytes'))
  }
  for (const maxResponseBytes of [undefined, 1, 8]) {
    strictEqual(baseOptionsValidator({ ...options, maxResponseBytes }), true)
  }
})
