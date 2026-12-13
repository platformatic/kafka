import { ok, rejects, strictEqual } from 'node:assert'
import { once } from 'node:events'
import { readFile } from 'node:fs/promises'
import { type AddressInfo, createConnection, type Socket } from 'node:net'
import { test } from 'node:test'
import { createServer } from 'node:tls'
import { Base, findErrorBy, NetworkError } from '../../src/index.ts'

for (const useSocketFactory of [false, true]) {
  test(`issue-629: should not retry certificate verification failures (socketFactory=${useSocketFactory})`, async t => {
    const server = createServer({
      key: await readFile(new URL('../fixtures/tls-key.pem', import.meta.url)),
      cert: await readFile(new URL('../fixtures/tls-cert.pem', import.meta.url))
    })
    const sockets: Socket[] = []
    let attempts = 0
    server.on('connection', socket => {
      attempts++
      sockets.push(socket)
    })
    t.after(() => {
      for (const socket of sockets) {
        socket.destroy()
      }
      return new Promise<void>(resolve => server.close(() => resolve()))
    })

    server.listen(0, '127.0.0.1')
    await once(server, 'listening')

    const { port } = server.address() as AddressInfo
    const client = new Base({
      clientId: 'issue-629',
      bootstrapBrokers: [`127.0.0.1:${port}`],
      tls: {},
      retries: 3,
      retryDelay: 0,
      socketFactory: useSocketFactory ? ({ host, port, signal }) => createConnection({ host, port, signal }) : undefined
    })
    t.after(() => client.close())

    await rejects(client.metadata({ topics: [] }), error => {
      ok(error instanceof Error)
      const networkError = findErrorBy(error, 'code', NetworkError.code)
      ok(networkError)
      // The self-signed fixture can also fail verification because it has expired.
      ok(['DEPTH_ZERO_SELF_SIGNED_CERT', 'CERT_HAS_EXPIRED'].includes((networkError.cause as NodeJS.ErrnoException).code!))
      strictEqual(networkError.canRetry, false)
      strictEqual(NetworkError.isRetryable(error), false)
      return true
    })
    strictEqual(attempts, 1)
  })
}
