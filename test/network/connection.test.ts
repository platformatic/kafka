import { deepStrictEqual, ok, rejects, strictEqual, throws } from 'node:assert'
import { once } from 'node:events'
import { readFile } from 'node:fs/promises'
import { type AddressInfo, createConnection, createServer as createNetworkServer, type Server, Socket } from 'node:net'
import { Duplex, Readable } from 'node:stream'
import test, { before, type TestContext } from 'node:test'
import { scheduler } from 'node:timers/promises'
import { connect as tlsConnect, createServer as createSecureServer, TLSSocket } from 'node:tls'
import {
  type SaslAuthenticateResponse,
  type SASLAuthenticationAPI
} from '../../src/apis/security/sasl-authenticate-v2.ts'
import { metadataV12, saslHandshakeV1 } from '../../src/apis/index.ts'
import {
  allowedSASLMechanisms,
  AuthenticationError,
  type CallbackWithPromise,
  Connection,
  type ConnectionDiagnosticEvent,
  ConnectionPool,
  connectionsApiChannel,
  connectionsConnectsChannel,
  ConnectionStatuses,
  type ConnectionStatusValue,
  type CredentialProvider,
  findErrorBy,
  instancesChannel,
  NetworkError,
  parseBroker,
  type Reader,
  SASLMechanisms,
  type SASLMechanismValue,
  saslOAuthBearer,
  type SASLOptions,
  saslPlain,
  saslScramSha,
  type SocketFactoryOptions,
  TimeoutError,
  UnexpectedCorrelationIdError,
  UserError,
  Writer
} from '../../src/index.ts'
import { acquireBuffer, clearBufferPool, idlePooledBytes } from '../../src/protocol/buffer-pool.ts'
import { defaultCrypto, type ScramAlgorithm } from '../../src/protocol/sasl/scram-sha.ts'
import { createScramUsers } from '../fixtures/create-users.ts'
import { createAuthenticator, type KerberosCredentials } from '../fixtures/kerberos-authenticator.ts'
import {
  createCreationChannelVerifier,
  createTracingChannelVerifier,
  kafkaSaslBootstrapServers,
  kafkaSaslKerberosBootstrapServers,
  mockConnectionAPI,
  mockedErrorMessage,
  mockedOperationId
} from '../helpers.ts'

// Create passwords as Confluent Kafka images don't support it via environment
const saslBroker = parseBroker(kafkaSaslBootstrapServers[0])
before(() => createScramUsers(saslBroker))

function createServer (t: TestContext): Promise<{ server: Server; port: number }> {
  const server = createNetworkServer()
  const { promise, resolve, reject } = Promise.withResolvers<{ server: Server; port: number }>()
  const sockets: Socket[] = []

  server.once('listening', () => resolve({ server, port: (server.address() as AddressInfo).port }))
  server.once('error', reject)
  server.on('connection', socket => {
    sockets.push(socket)
    socket.resume()
  })

  t.after(async () => {
    for (const socket of sockets) {
      socket.end()
    }
    await new Promise<void>(resolve => server.close(() => resolve()))
  })

  server.listen(0)
  return promise
}

async function createTLSServer (t: TestContext): Promise<{ server: Server; port: number }> {
  let tlsFolder = '../../test/fixtures/'

  if (import.meta.url.includes('dist')) {
    tlsFolder = '../' + tlsFolder
  }

  const server = createSecureServer({
    key: await readFile(new URL(tlsFolder + 'tls-key.pem', import.meta.url)),
    cert: await readFile(new URL(tlsFolder + 'tls-cert.pem', import.meta.url))
  })
  const { promise, resolve, reject } = Promise.withResolvers<{ server: Server; port: number }>()
  const sockets: Socket[] = []

  server.once('listening', () => resolve({ server, port: (server.address() as AddressInfo).port }))
  server.once('error', reject)
  server.on('connection', socket => {
    sockets.push(socket)
  })

  t.after((_, cb) => {
    for (const socket of sockets) {
      socket.end()
    }
    server.close(cb)
  })

  server.listen(0)
  return promise
}

test('Connection constructor', () => {
  const created = createCreationChannelVerifier(instancesChannel.name)
  const connection = new Connection('test-client')

  deepStrictEqual(connection.status, ConnectionStatuses.NONE)
  ok(typeof connection.instanceId === 'number')
  ok(typeof connection.host, undefined)
  ok(typeof connection.port, undefined)
  deepStrictEqual(created(), { type: 'connection', instance: connection })
})

test('Connection.connect should establish a connection', async t => {
  const { port } = await createServer(t)
  const connection = new Connection('test-client')
  t.after(() => connection.close())

  await connection.connect('localhost', port)

  deepStrictEqual(connection.status, ConnectionStatuses.CONNECTED)
  deepStrictEqual(connection.host, 'localhost')
  deepStrictEqual(connection.port, port)
  ok(connection.socket instanceof Socket)
})

test('Connection.connect should support diagnostic channels', async t => {
  const { port } = await createServer(t)
  const connection = new Connection('test-client')
  t.after(() => connection.close())

  const verifyTracingChannel = createTracingChannelVerifier(connectionsConnectsChannel.name, ['connection'], {
    start (context: ConnectionDiagnosticEvent) {
      deepStrictEqual(context, {
        operationId: mockedOperationId,
        connection,
        operation: 'connect',
        host: 'localhost',
        port
      })
    },
    asyncStart (context: ConnectionDiagnosticEvent) {
      deepStrictEqual(context, {
        operationId: mockedOperationId,
        connection,
        operation: 'connect',
        host: 'localhost',
        port
      })
    },
    error (context: ConnectionDiagnosticEvent) {
      ok(typeof context === 'undefined')
    }
  })

  await connection.connect('localhost', port)

  deepStrictEqual(connection.status, ConnectionStatuses.CONNECTED)
  ok(connection.socket instanceof Socket)

  verifyTracingChannel()
})

test('Connection.connect should support diagnostic channels when erroring', async t => {
  const connection = new Connection('test-client')
  t.after(() => connection.close())

  const verifyTracingChannel = createTracingChannelVerifier(connectionsConnectsChannel.name, ['connection'], {
    error (context: ConnectionDiagnosticEvent) {
      deepStrictEqual(
        (context.error as Error).message,
        'Port should be >= 0 and < 65536. Received type number (100000).'
      )
    }
  })

  throws(() => connection.connect('localhost', 100000) as Promise<unknown>)

  deepStrictEqual(connection.status, ConnectionStatuses.ERROR)

  verifyTracingChannel()
})

test('Connection.connect should support diagnostic channel', async t => {
  const { port } = await createServer(t)
  const connection = new Connection('test-client')
  t.after(() => connection.close())

  await connection.connect('localhost', port)

  deepStrictEqual(connection.status, ConnectionStatuses.CONNECTED)
  ok(connection.socket instanceof Socket)
})

test('Connection.connect should return immediately if already connected', async t => {
  const { port } = await createServer(t)
  const connection = new Connection('test-client')
  t.after(() => connection.close())

  await connection.connect('localhost', port)

  const startTime = Date.now()
  await connection.connect('localhost', port)
  const elapsedTime = Date.now() - startTime

  // Should return immediately without waiting
  ok(elapsedTime < 50, `Expected connect to return immediately, but took ${elapsedTime}ms`)
})

test('Connection.connect should handle connection timeout', async t => {
  const connection = new Connection('test-client', { connectTimeout: 100 })
  t.after(() => connection.close())

  // This IP is not routable due to RFC 5737
  await rejects(() => connection.connect('192.0.2.1', 9092) as Promise<unknown>, {
    code: 'PLT_KFK_NETWORK',
    message: 'Connection to 192.0.2.1:9092 timed out.',
    broker: { host: '192.0.2.1', port: 9092 }
  })
})

test('Connection.connect should handle connection error', async t => {
  const connection = new Connection('test-client')
  t.after(() => connection.close())

  await rejects(() => connection.connect('localhost', 100) as Promise<unknown>, {
    code: 'PLT_KFK_NETWORK',
    message: 'Connection to localhost:100 failed.',
    broker: { host: 'localhost', port: 100 }
  })
})

test('Connection.connect should support diagnostic channels when erroring', async t => {
  const connection = new Connection('test-client')
  t.after(() => connection.close())

  const verifyTracingChannel = createTracingChannelVerifier(connectionsConnectsChannel.name as string, ['connection'], {
    start (context: ConnectionDiagnosticEvent) {
      deepStrictEqual(context, {
        operationId: mockedOperationId,
        connection,
        operation: 'connect',
        host: 'localhost',
        port: 100
      })
    },
    asyncStart (context: ConnectionDiagnosticEvent) {
      deepStrictEqual((context.error as Error).message, 'Connection to localhost:100 failed.')
    },
    error (context: ConnectionDiagnosticEvent) {
      deepStrictEqual((context.error as Error).message, 'Connection to localhost:100 failed.')
    }
  })

  await rejects(() => connection.connect('localhost', 100) as Promise<unknown>, {
    code: 'PLT_KFK_NETWORK',
    message: 'Connection to localhost:100 failed.'
  })

  deepStrictEqual(connection.status, ConnectionStatuses.ERROR)
  ok(connection.socket instanceof Socket)

  verifyTracingChannel()
})

test('Connection.ready should resolve when connection is ready', async t => {
  const { port } = await createServer(t)
  const connection = new Connection('test-client')
  t.after(() => connection.close())

  const connectPromise = connection.connect('localhost', port)
  const readyPromise = connection.ready()

  await readyPromise
  await connectPromise
  deepStrictEqual(connection.status, ConnectionStatuses.CONNECTED)
  ok(connection.socket instanceof Socket)
})

test('Connection.ready should reject when connection errors', async t => {
  const connection = new Connection('test-client')
  t.after(() => connection.close())

  const readyPromise = rejects(() => connection.connect('localhost', 100) as Promise<unknown>, {
    code: 'PLT_KFK_NETWORK',
    message: 'Connection to localhost:100 failed.'
  })

  await rejects(() => connection.connect('localhost', 100) as Promise<unknown>, {
    code: 'PLT_KFK_NETWORK',
    message: 'Connection to localhost:100 failed.'
  })

  await readyPromise
})

test('Connection.ready should reject with TimeoutError when connection does not become ready in time', async t => {
  const connection = new Connection('test-client', { connectTimeout: 100 })
  t.after(() => connection.close())

  await rejects(connection.ready(), (error: unknown) => {
    ok(error instanceof TimeoutError)
    strictEqual(error.message, 'Connection ready timed out after 100ms.')
    strictEqual(Object.hasOwn(error, 'broker'), false)
    return true
  })
})

test('Connection.ready should reject with NetworkError when connection closes while waiting', async t => {
  const connection = new Connection('test-client', { connectTimeout: 5000 })
  t.after(() => connection.close())

  const readyPromise = connection.ready()

  // Simulate a close event while waiting for ready
  connection.emit('close')

  await rejects(() => readyPromise as Promise<unknown>, {
    code: 'PLT_KFK_NETWORK',
    message: 'Connection closed while waiting for ready.'
  })
})

test('Connection.close should close the connection', async t => {
  const { port } = await createServer(t)
  const connection = new Connection('test-client')
  t.after(() => connection.close())

  await connection.connect('localhost', port)

  // Calling it multiple times should not be a problem
  const promise = connection.close()
  await connection.close()
  await promise

  ok(connection.socket.closed)
})

test('Connection.close should not wait forever for peer close', async t => {
  const { port } = await createServer(t)
  const connection = new Connection('test-client')
  t.after(() => connection.close())

  await connection.connect('localhost', port)

  let destroySoonCalled = false
  connection.socket.destroySoon = function destroySoon () {
    destroySoonCalled = true
    this.destroy()
    return this
  }

  await connection.close()

  strictEqual(destroySoonCalled, true)
  ok(connection.socket.closed)
})

for (const tls of [false, true]) {
  test(`Connection.connect should enable keep-alive on ${tls ? 'TLS' : 'plaintext'} sockets`, async t => {
    const { port } = tls ? await createTLSServer(t) : await createServer(t)
    const setKeepAlive = t.mock.method(Socket.prototype, 'setKeepAlive')

    const connection = new Connection('test-client', {
      keepAlive: { initialDelay: 1000 },
      tls: tls ? { rejectUnauthorized: false } : undefined
    })
    t.after(() => connection.close())

    await connection.connect('localhost', port)

    const calls = setKeepAlive.mock.calls.filter(call => call.this === connection.socket)
    deepStrictEqual(
      calls.map(call => call.arguments),
      [[true, 1000, undefined, undefined]]
    )
  })
}

test('Connection.connect should pass keep-alive interval and count', async t => {
  const { port } = await createServer(t)
  const calls: unknown[][] = []

  // Stands in for Node.js 24.19+ and 26.4+ so the test runs on every supported version
  const original = Socket.prototype.setKeepAlive
  Socket.prototype.setKeepAlive = function (enable?: boolean, initialDelay?: number, interval?: number, count?: number) {
    calls.push([enable, initialDelay, interval, count])
    return this
  }
  t.after(() => {
    Socket.prototype.setKeepAlive = original
  })

  const connection = new Connection('test-client', { keepAlive: { interval: 2000, count: 3 } })
  t.after(() => connection.close())

  await connection.connect('localhost', port)

  deepStrictEqual(calls, [[true, 0, 2000, 3]])
})

test('Connection should reject keep-alive interval and count on Node.js versions without them', t => {
  const original = Socket.prototype.setKeepAlive
  Socket.prototype.setKeepAlive = function (_enable?: boolean, _initialDelay?: number) {
    return this
  }
  t.after(() => {
    Socket.prototype.setKeepAlive = original
  })

  for (const keepAlive of [{ interval: 2000 }, { count: 3 }]) {
    throws(() => new Connection('test-client', { keepAlive }), UserError)
    throws(() => new ConnectionPool('test-client', { keepAlive }), UserError)
  }

  ok(new Connection('test-client', { keepAlive: { initialDelay: 1000 } }))
})

test('Connection.connect should not enable keep-alive by default', async t => {
  const { port } = await createServer(t)
  const setKeepAlive = t.mock.method(Socket.prototype, 'setKeepAlive')

  const connection = new Connection('test-client')
  t.after(() => connection.close())

  await connection.connect('localhost', port)

  strictEqual(setKeepAlive.mock.calls.filter(call => call.this === connection.socket).length, 0)
})

function openSocket (port: number): Promise<Socket> {
  const socket = createConnection({ host: 'localhost', port })
  const { promise, resolve, reject } = Promise.withResolvers<Socket>()
  socket.once('connect', () => resolve(socket))
  socket.once('error', reject)
  return promise
}

test('Connection.connect should open the socket with socketFactory', async t => {
  const { port } = await createServer(t)
  const calls: SocketFactoryOptions[] = []
  let opened: Socket | undefined

  const connection = new Connection('test-client', {
    connectTimeout: 1000,
    async socketFactory (options) {
      calls.push(options)
      opened = await openSocket(options.port)
      return opened
    }
  })
  t.after(() => connection.close())

  await connection.connect('broker.invalid', port)

  deepStrictEqual(connection.status, ConnectionStatuses.CONNECTED)
  strictEqual(connection.socket, opened)
  strictEqual(calls.length, 1)
  deepStrictEqual(
    { host: calls[0].host, port: calls[0].port, timeout: calls[0].timeout },
    { host: 'broker.invalid', port, timeout: 1000 }
  )
  ok(calls[0].signal instanceof AbortSignal)
  strictEqual(calls[0].signal.aborted, false)
})

test('Connection.send should use the socket returned by socketFactory', async t => {
  const { server, port } = await createServer(t)
  server.on('connection', socket => {
    socket.on('data', () => {
      socket.write(Buffer.from([0, 0, 0, 0, 0, 0, 0, 1]))
    })
  })

  // The signal is passed on, as the documentation suggests: it must not end the connection once it is up
  const connection = new Connection('test-client', {
    socketFactory: ({ port, signal }) => createConnection({ host: 'localhost', port, signal })
  })
  t.after(() => connection.close())

  await connection.connect('broker.invalid', port)
  await scheduler.wait(10)
  ok(!connection.socket.destroyed)

  const result = await new Promise<string>((resolve, reject) => {
    connection.send(
      0,
      0,
      () => Writer.create().appendInt32(42),
      () => 'Success',
      false,
      false,
      (err, returnValue) => (err ? reject(err) : resolve(returnValue!))
    )
  })

  strictEqual(result, 'Success')
})

test('Connection.connect should wait for a socketFactory socket that is still connecting', async t => {
  const { port } = await createServer(t)
  let returned: Socket | undefined

  const connection = new Connection('test-client', {
    socketFactory: ({ port }) => {
      returned = createConnection({ host: 'localhost', port })
      return returned
    }
  })
  t.after(() => connection.close())

  await connection.connect('localhost', port)

  ok(returned)
  strictEqual(returned.connecting, false)
  deepStrictEqual(connection.status, ConnectionStatuses.CONNECTED)
})

for (const { host, tlsServerName, expected } of [
  { host: 'localhost', tlsServerName: undefined, expected: 'localhost' },
  { host: '127.0.0.1', tlsServerName: undefined, expected: false },
  { host: 'localhost', tlsServerName: 'customhost', expected: 'customhost' }
]) {
  test(`Connection.connect should negotiate TLS on a socketFactory socket for ${host} with tlsServerName=${tlsServerName}`, async t => {
    const { server, port } = await createTLSServer(t)
    const servername = Promise.withResolvers()
    server.on('secureConnection', socket => {
      servername.resolve(socket.servername)
    })

    let plain: Socket | undefined
    const connection = new Connection('test-client', {
      tls: { rejectUnauthorized: false },
      tlsServerName,
      async socketFactory ({ port }) {
        plain = await openSocket(port)
        return plain
      }
    })
    t.after(() => connection.close())

    await connection.connect(host, port)

    deepStrictEqual(connection.status, ConnectionStatuses.CONNECTED)
    ok(connection.socket instanceof TLSSocket)
    ok(connection.socket !== plain)
    deepStrictEqual(await servername.promise, expected)
  })
}

test('Connection.connect should apply keep-alive and no-delay to a socketFactory socket', async t => {
  const { port } = await createServer(t)
  const setKeepAlive = t.mock.method(Socket.prototype, 'setKeepAlive')
  const setNoDelay = t.mock.method(Socket.prototype, 'setNoDelay')

  const connection = new Connection('test-client', {
    keepAlive: { initialDelay: 1000 },
    socketFactory: ({ port }) => openSocket(port)
  })
  t.after(() => connection.close())

  await connection.connect('localhost', port)

  const own = <T extends { this: unknown }>(calls: T[]) => calls.filter(call => call.this === connection.socket)
  deepStrictEqual(
    own(setKeepAlive.mock.calls).map(call => call.arguments),
    [[true, 1000, undefined, undefined]]
  )
  deepStrictEqual(
    own(setNoDelay.mock.calls).map(call => call.arguments),
    [[true]]
  )
})

for (const kind of ['throws', 'rejects']) {
  test(`Connection.connect should fail when socketFactory ${kind}`, async t => {
    const cause = Object.assign(new Error('Broker refused.'), { canRetry: false })
    const connection = new Connection('test-client', {
      socketFactory: kind === 'throws'
        ? () => {
            throw cause
          }
        : () => Promise.reject(cause)
    })
    t.after(() => connection.close())

    await rejects(() => connection.connect('localhost', 9092) as Promise<unknown>, (error: NetworkError) => {
      ok(error instanceof NetworkError)
      strictEqual(error.message, 'Connection to localhost:9092 failed.')
      deepStrictEqual(error.broker, { host: 'localhost', port: 9092 })
      strictEqual(error.cause, cause)
      strictEqual(findErrorBy(error, 'canRetry', false), cause)
      return true
    })

    deepStrictEqual(connection.status, ConnectionStatuses.ERROR)
  })
}

for (const value of [undefined, {}]) {
  test(`Connection.connect should fail when socketFactory returns ${JSON.stringify(value)}`, async t => {
    const connection = new Connection('test-client', {
      socketFactory: () => value as unknown as Socket
    })
    t.after(() => connection.close())

    await rejects(() => connection.connect('localhost', 9092) as Promise<unknown>, (error: NetworkError) => {
      ok(error instanceof NetworkError)
      ok(error.cause instanceof UserError)
      strictEqual(error.cause.message, 'socketFactory must return a net.Socket or a stream.Duplex.')
      return true
    })

    deepStrictEqual(connection.status, ConnectionStatuses.ERROR)
  })
}

for (const { label, open } of [
  { label: 'a socket that never connected', open: async () => new Socket() },
  {
    label: 'a destroyed socket',
    open: async (port: number) => {
      const socket = await openSocket(port)
      socket.destroy()
      await once(socket, 'close')
      return socket
    }
  }
]) {
  test(`Connection.connect should fail when socketFactory returns ${label}`, async t => {
    const { port } = await createServer(t)
    let returned: Socket | undefined
    const connection = new Connection('test-client', {
      socketFactory: async ({ port }) => {
        returned = await open(port)
        return returned
      }
    })
    t.after(() => connection.close())

    await rejects(() => connection.connect('localhost', port) as Promise<unknown>, (error: NetworkError) => {
      ok(error.cause instanceof UserError)
      strictEqual(error.cause.message, 'socketFactory must return a socket that is connected or connecting.')
      return true
    })

    deepStrictEqual(connection.status, ConnectionStatuses.ERROR)
    ok(returned?.destroyed)
  })
}

test('Connection.connect should refuse a TLS socket from socketFactory when tls is set', async t => {
  const { port } = await createTLSServer(t)
  let returned: TLSSocket | undefined
  const connection = new Connection('test-client', {
    tls: { rejectUnauthorized: false },
    socketFactory: ({ port }) => {
      returned = tlsConnect({ host: 'localhost', port, rejectUnauthorized: false })
      return returned
    }
  })
  t.after(() => connection.close())

  await rejects(() => connection.connect('localhost', port) as Promise<unknown>, (error: NetworkError) => {
    ok(error.cause instanceof UserError)
    strictEqual(error.cause.message, 'socketFactory must return a plain socket when tls is set: the client negotiates TLS.')
    return true
  })

  ok(returned?.destroyed)
})

test('Connection.connect should fail every waiter when a pending socketFactory times out', async t => {
  const connection = new Connection('test-client', {
    connectTimeout: 100,
    socketFactory: () => new Promise<Socket>(() => {})
  })
  t.after(() => connection.close())

  const first = connection.connect('localhost', 9092) as Promise<void>
  const second = connection.ready()

  const results = await Promise.allSettled([first, second])

  deepStrictEqual(
    results.map(result => result.status),
    ['rejected', 'rejected']
  )
  for (const result of results) {
    strictEqual(((result as PromiseRejectedResult).reason as Error).message, 'Connection to localhost:9092 timed out.')
  }
  deepStrictEqual(connection.status, ConnectionStatuses.ERROR)
})

test('Connection.connect should time out a TLS handshake on a socketFactory socket', async t => {
  // A plain server that accepts and never answers the TLS ClientHello
  const { port } = await createServer(t)
  const connection = new Connection('test-client', {
    connectTimeout: 100,
    tls: { rejectUnauthorized: false },
    socketFactory: ({ port }) => openSocket(port)
  })
  t.after(() => connection.close())

  const first = connection.connect('localhost', port) as Promise<void>
  const second = connection.ready()

  const results = await Promise.allSettled([first, second])

  deepStrictEqual(
    results.map(result => result.status),
    ['rejected', 'rejected']
  )
  deepStrictEqual(connection.status, ConnectionStatuses.ERROR)
})

test('Connection.close should end the connect diagnostics of a pending socketFactory', async () => {
  const connection = new Connection('test-client', {
    socketFactory: () => new Promise<Socket>(() => {})
  })

  const verifyTracingChannel = createTracingChannelVerifier(
    connectionsConnectsChannel.name,
    ['connection'],
    {
      error (context: ConnectionDiagnosticEvent) {
        deepStrictEqual((context.error as Error).message, 'Connection closed while connecting.')
      },
      asyncEnd (context: ConnectionDiagnosticEvent) {
        ok(context, 'the connect must end')
      }
    },
    (_label, data) => data.operation === 'connect'
  )

  const connecting = connection.connect('localhost', 9092) as Promise<void>
  await connection.close()
  await rejects(connecting, NetworkError)

  verifyTracingChannel()
})

test('Connection.connect should destroy a stream returned by socketFactory that is not a Duplex', async t => {
  const stream = new Readable({ read () {} })
  const connection = new Connection('test-client', {
    socketFactory: () => stream as unknown as Duplex
  })
  t.after(() => connection.close())

  await rejects(() => connection.connect('localhost', 9092) as Promise<unknown>, (error: NetworkError) => {
    ok(error.cause instanceof UserError)
    strictEqual(error.cause.message, 'socketFactory must return a net.Socket or a stream.Duplex.')
    return true
  })

  ok(stream.destroyed)
})

// A Duplex bridged to a TCP connection: it is a stream with no file descriptor, like an SSH channel
async function openDuplex (port: number): Promise<Duplex> {
  const tcp = createConnection({ host: 'localhost', port })
  const duplex = new Duplex({
    read () {},
    write (chunk, _encoding, callback) {
      tcp.write(chunk, callback)
    },
    final (callback) {
      tcp.end(() => callback())
    },
    destroy (error, callback) {
      tcp.destroy()
      callback(error)
    }
  })

  tcp.on('data', chunk => duplex.push(chunk))
  tcp.on('end', () => duplex.push(null))
  tcp.on('error', error => duplex.destroy(error))
  await once(tcp, 'connect')

  return duplex
}

// Answers every request with an empty response carrying its correlation id
function echoCorrelationId (server: Server): void {
  server.on('connection', socket => {
    socket.on('data', chunk => {
      const response = Buffer.alloc(8)
      response.writeInt32BE(4, 0)
      response.writeInt32BE(chunk.readInt32BE(8), 4)
      socket.write(response)
    })
  })
}

function sendRequest (connection: Connection): Promise<string> {
  return new Promise<string>((resolve, reject) => {
    connection.send(
      0,
      0,
      () => Writer.create().appendInt32(42),
      () => 'Success',
      false,
      false,
      (err, returnValue) => (err ? reject(err) : resolve(returnValue!))
    )
  })
}

test('Connection should exchange requests over a socketFactory stream that is not a net.Socket', async t => {
  const { server, port } = await createServer(t)
  echoCorrelationId(server)

  let duplex: Duplex | undefined
  const connection = new Connection('test-client', {
    socketFactory: async ({ port }) => {
      duplex = await openDuplex(port)
      return duplex
    }
  })
  t.after(() => connection.close())

  await connection.connect('localhost', port)

  ok(duplex)
  ok(!(duplex instanceof Socket))
  deepStrictEqual(connection.status, ConnectionStatuses.CONNECTED)
  strictEqual(connection.socket, duplex as unknown as Socket)
  strictEqual(await sendRequest(connection), 'Success')
})

test('Connection.connect should not tune a socketFactory stream that is not a net.Socket', async t => {
  const { port } = await createServer(t)
  const setKeepAlive = t.mock.method(Socket.prototype, 'setKeepAlive')
  const setNoDelay = t.mock.method(Socket.prototype, 'setNoDelay')
  const setTimeout = t.mock.method(Socket.prototype, 'setTimeout')

  const connection = new Connection('test-client', {
    keepAlive: { initialDelay: 1000 },
    connectionsMaxIdle: 60000,
    socketFactory: ({ port }) => openDuplex(port)
  })
  t.after(() => connection.close())

  await connection.connect('localhost', port)

  const own = <T extends { this: unknown }>(calls: T[]) => calls.filter(call => call.this === connection.socket)
  deepStrictEqual(own(setKeepAlive.mock.calls), [])
  deepStrictEqual(own(setNoDelay.mock.calls), [])
  deepStrictEqual(own(setTimeout.mock.calls), [])
  deepStrictEqual(connection.status, ConnectionStatuses.CONNECTED)
})

for (const alreadyFinished of [false, true]) {
  test(`Connection.close should end and destroy a socketFactory stream whose peer never ends (finished=${alreadyFinished})`, async t => {
    // The readable side is never ended, so only the writable side can complete the close
    const duplex = new Duplex({
      read () {},
      write (_chunk, _encoding, callback) {
        callback()
      }
    })
    const end = t.mock.method(duplex, 'end')
    const connection = new Connection('test-client', { socketFactory: () => duplex })

    await connection.connect('localhost', 9092)

    if (alreadyFinished) {
      duplex.end()
      await once(duplex, 'finish')
      strictEqual(duplex.writableFinished, true)
    }

    await connection.close()

    ok(duplex.destroyed)
    strictEqual(end.mock.callCount(), 1)
    deepStrictEqual(connection.status, ConnectionStatuses.CLOSED)
  })
}

test('Connection should close a socketFactory stream that is not a net.Socket after connectionsMaxIdle', { timeout: 3000 }, async t => {
  const { port } = await createServer(t)
  const connection = new Connection('test-client', {
    connectionsMaxIdle: 100,
    socketFactory: ({ port }) => openDuplex(port)
  })
  t.after(() => connection.close())

  let statusOnIdle: ConnectionStatusValue | undefined
  connection.once('idle', () => {
    statusOnIdle = connection.status
  })

  await connection.connect('localhost', port)
  await once(connection, 'close')

  strictEqual(statusOnIdle, ConnectionStatuses.CLOSING)
  strictEqual(connection.status, ConnectionStatuses.CLOSED)
})

test('Connection should keep a socketFactory stream open while it is used before connectionsMaxIdle', { timeout: 5000 }, async t => {
  const { server, port } = await createServer(t)
  echoCorrelationId(server)

  const connection = new Connection('test-client', {
    connectionsMaxIdle: 300,
    socketFactory: ({ port }) => openDuplex(port)
  })
  t.after(() => connection.close())

  let idle = false
  connection.once('idle', () => {
    idle = true
  })

  await connection.connect('localhost', port)

  // Well past connectionsMaxIdle in total, but never idle for as long
  for (let i = 0; i < 6; i++) {
    await scheduler.wait(100)
    await sendRequest(connection)
  }

  strictEqual(idle, false)
  deepStrictEqual(connection.status, ConnectionStatuses.CONNECTED)

  await once(connection, 'idle')
  deepStrictEqual(connection.status, ConnectionStatuses.CLOSING)
})

test('Connection should keep a socketFactory stream open while it only writes', { timeout: 5000 }, async t => {
  // The server never answers: only the writes can refresh the idle timer
  const { port } = await createServer(t)
  const connection = new Connection('test-client', {
    connectionsMaxIdle: 300,
    socketFactory: ({ port }) => openDuplex(port)
  })
  t.after(() => connection.close())

  let idle = false
  connection.once('idle', () => {
    idle = true
  })

  await connection.connect('localhost', port)

  for (let i = 0; i < 7; i++) {
    await scheduler.wait(100)
    await new Promise<void>((resolve, reject) => {
      connection.send(
        0,
        0,
        () => {
          const writer = Writer.create().appendInt32(42)
          writer.context.noResponse = true
          return writer
        },
        () => undefined,
        false,
        false,
        err => (err ? reject(err) : resolve())
      )
    })
  }

  strictEqual(idle, false)
  deepStrictEqual(connection.status, ConnectionStatuses.CONNECTED)

  await once(connection, 'idle')
})

test('Connection should keep a socketFactory stream open after it reads', { timeout: 5000 }, async t => {
  // The response arrives after 400ms. Without the refresh on read, the timer armed by the write would fire at 500ms
  const { server, port } = await createServer(t)
  server.on('connection', socket => {
    socket.on('data', chunk => {
      setTimeout(() => {
        const response = Buffer.alloc(8)
        response.writeInt32BE(4, 0)
        response.writeInt32BE(chunk.readInt32BE(8), 4)
        socket.write(response)
      }, 400)
    })
  })

  const connection = new Connection('test-client', {
    connectionsMaxIdle: 500,
    socketFactory: ({ port }) => openDuplex(port)
  })
  t.after(() => connection.close())

  let idle = false
  connection.once('idle', () => {
    idle = true
  })

  await connection.connect('localhost', port)
  strictEqual(await sendRequest(connection), 'Success')

  // About 300ms after the response: idle would already have fired without the refresh
  await scheduler.wait(300)
  strictEqual(idle, false)
  deepStrictEqual(connection.status, ConnectionStatuses.CONNECTED)

  await once(connection, 'idle')
})

test('Connection should not emit idle for a socketFactory stream after close', async t => {
  const { port } = await createServer(t)
  const connection = new Connection('test-client', {
    connectionsMaxIdle: 100,
    socketFactory: ({ port }) => openDuplex(port)
  })
  connection.on('idle', () => {
    t.assert.fail('idle must not be emitted after close')
  })

  await connection.connect('localhost', port)
  await connection.close()
  await scheduler.wait(400)

  deepStrictEqual(connection.status, ConnectionStatuses.CLOSED)
})

test('Connection should report an error of a socketFactory stream that is not a net.Socket', async t => {
  const { port } = await createServer(t)
  let duplex: Duplex | undefined
  const connection = new Connection('test-client', {
    socketFactory: async ({ port }) => {
      duplex = await openDuplex(port)
      return duplex
    }
  })
  t.after(() => connection.close())

  await connection.connect('localhost', port)

  const cause = new Error('Tunnel failure')
  const failed = once(connection, 'error')
  duplex!.destroy(cause)
  const [error] = await failed

  ok(error instanceof NetworkError)
  strictEqual(error.message, 'Connection error')
  strictEqual(error.cause, cause)
})

test('Connection.connect should refuse a destroyed stream returned by socketFactory', async t => {
  const duplex = new Duplex({ read () {}, write (_chunk, _encoding, callback) { callback() } })
  duplex.destroy()
  const connection = new Connection('test-client', { socketFactory: () => duplex })
  t.after(() => connection.close())

  await rejects(() => connection.connect('localhost', 9092) as Promise<unknown>, (error: NetworkError) => {
    ok(error.cause instanceof UserError)
    strictEqual(error.cause.message, 'socketFactory must return a socket that is connected or connecting.')
    return true
  })

  ok(duplex.destroyed)
})

for (const { host, expected } of [
  { host: 'localhost', expected: 'localhost' },
  { host: '127.0.0.1', expected: false }
]) {
  test(`Connection.connect should negotiate TLS on a socketFactory stream that is not a net.Socket for ${host}`, async t => {
    const { server, port } = await createTLSServer(t)
    const servername = Promise.withResolvers()
    server.on('secureConnection', socket => {
      servername.resolve(socket.servername)
    })

    let duplex: Duplex | undefined
    const connection = new Connection('test-client', {
      tls: { rejectUnauthorized: false },
      async socketFactory ({ port }) {
        duplex = await openDuplex(port)
        return duplex
      }
    })
    t.after(() => connection.close())

    await connection.connect(host, port)

    ok(!(duplex instanceof Socket))
    deepStrictEqual(connection.status, ConnectionStatuses.CONNECTED)
    ok(connection.socket instanceof TLSSocket)
    deepStrictEqual(await servername.promise, expected)
  })
}

test('Connection.connect should time out a pending socketFactory and destroy its late socket', async t => {
  const { port } = await createServer(t)
  const late = Promise.withResolvers<Socket>()
  let signal: AbortSignal | undefined

  const connection = new Connection('test-client', {
    connectTimeout: 100,
    socketFactory: options => {
      signal = options.signal
      return late.promise
    }
  })
  t.after(() => connection.close())

  await rejects(() => connection.connect('localhost', port) as Promise<unknown>, {
    code: 'PLT_KFK_NETWORK',
    message: `Connection to localhost:${port} timed out.`,
    broker: { host: 'localhost', port }
  })

  ok(signal?.aborted)
  deepStrictEqual(connection.status, ConnectionStatuses.ERROR)

  const socket = await openSocket(port)
  late.resolve(socket)
  await once(socket, 'close')
  ok(socket.destroyed)
})

test('Connection.close should end a pending socketFactory and destroy its late socket', async t => {
  const { port } = await createServer(t)
  const late = Promise.withResolvers<Socket>()
  let signal: AbortSignal | undefined

  const connection = new Connection('test-client', {
    socketFactory: options => {
      signal = options.signal
      return late.promise
    }
  })

  const connecting = connection.connect('localhost', port) as Promise<void>
  await scheduler.wait(10)
  strictEqual(connection.status, ConnectionStatuses.CONNECTING)

  const closed = once(connection, 'close')
  await connection.close()
  await closed

  await rejects(connecting, NetworkError)
  ok(signal?.aborted)
  deepStrictEqual(connection.status, ConnectionStatuses.CLOSED)

  const socket = await openSocket(port)
  late.resolve(socket)
  await once(socket, 'close')
  ok(socket.destroyed)
})

test('Connection.connect should call socketFactory again after a failure', async t => {
  const { port } = await createServer(t)
  let calls = 0

  const connection = new Connection('test-client', {
    socketFactory: ({ port }) => {
      calls++
      return calls === 1 ? Promise.reject(new Error('First attempt fails.')) : openSocket(port)
    }
  })
  t.after(() => connection.close())

  await rejects(() => connection.connect('localhost', port) as Promise<unknown>, NetworkError)
  await connection.connect('localhost', port)

  strictEqual(calls, 2)
  deepStrictEqual(connection.status, ConnectionStatuses.CONNECTED)
})

test('Connection.connect should support diagnostic channels when socketFactory fails', async t => {
  const connection = new Connection('test-client', {
    socketFactory: () => Promise.reject(new Error('Broker refused.'))
  })
  t.after(() => connection.close())

  const verifyTracingChannel = createTracingChannelVerifier(
    connectionsConnectsChannel.name,
    ['connection'],
    {
      error (context: ConnectionDiagnosticEvent) {
        deepStrictEqual((context.error as Error).message, 'Connection to localhost:9092 failed.')
      }
    },
    (_label, data) => data.operation === 'connect'
  )

  await rejects(() => connection.connect('localhost', 9092) as Promise<unknown>, NetworkError)

  verifyTracingChannel()
})

// A socket that never gets past the DNS lookup
function openHangingSocket (port: number, options: { signal?: AbortSignal; timeout?: number }): Socket {
  return createConnection({ host: 'broker.invalid', port, lookup: () => {}, ...options })
}

// Counts how many times a connection reports a failed attempt. The errors are left to a listener of their own, so
// that one emitted after the waiters are gone is counted rather than thrown.
function trackFailures (t: TestContext, connection: Connection) {
  const failures = { timeouts: 0, errors: [] as Error[], diagnostics: 0 }

  const onDiagnosticError = (context: unknown) => {
    if ((context as ConnectionDiagnosticEvent).connection === connection) {
      failures.diagnostics++
    }
  }

  connection.on('timeout', () => {
    failures.timeouts++
  })
  connection.on('error', error => {
    failures.errors.push(error)
  })
  connectionsConnectsChannel.error.subscribe(onDiagnosticError)
  t.after(() => connectionsConnectsChannel.error.unsubscribe(onDiagnosticError))

  return failures
}

function assertSingleTimeout (failures: ReturnType<typeof trackFailures>): void {
  deepStrictEqual(
    { ...failures, errors: failures.errors.map(error => error.message.replace(/:\d+ /, ' ')) },
    { timeouts: 1, errors: ['Connection to localhost timed out.'], diagnostics: 1 }
  )
}

test('Connection.connect should fail once when the timeout of a socketFactory socket fires first', async t => {
  let signal: AbortSignal | undefined
  const connection = new Connection('test-client', {
    connectTimeout: 200,
    socketFactory: options => {
      signal = options.signal
      return openHangingSocket(options.port, { signal, timeout: 50 })
    }
  })
  t.after(() => connection.close())
  const failures = trackFailures(t, connection)

  await rejects(() => connection.connect('localhost', 9092) as Promise<unknown>, TimeoutError)
  ok(signal?.aborted)

  // Wait past connectTimeout
  await scheduler.wait(300)
  assertSingleTimeout(failures)
})

test('Connection.connect should not end a new socketFactory attempt with the timer of a timed out one', async t => {
  const { port } = await createServer(t)
  const second = Promise.withResolvers<Socket>()
  let calls = 0

  const connection = new Connection('test-client', {
    connectTimeout: 300,
    socketFactory: ({ port }) => (++calls === 1 ? openHangingSocket(port, { timeout: 150 }) : second.promise)
  })
  t.after(() => connection.close())
  const failures = trackFailures(t, connection)

  await rejects(() => connection.connect('localhost', port) as Promise<unknown>, TimeoutError)

  const reconnecting = connection.connect('localhost', port) as Promise<void>
  // The timer of the first attempt would fire in the meantime
  setTimeout(() => openSocket(port).then(second.resolve, second.reject), 220)
  await reconnecting

  deepStrictEqual(connection.status, ConnectionStatuses.CONNECTED)
  assertSingleTimeout(failures)
})

for (const { label, tls, open } of [
  { label: 'a connecting socket', tls: undefined, open: openHangingSocket },
  { label: 'a connecting socket with TLS', tls: { rejectUnauthorized: false }, open: openHangingSocket },
  {
    label: 'a stalled TLS handshake',
    tls: { rejectUnauthorized: false },
    open: (port: number, options: { signal: AbortSignal }) => createConnection({ host: 'localhost', port, ...options })
  }
]) {
  test(`Connection.connect should fail once when the timeout aborts the signal of ${label}`, async t => {
    const { port } = await createServer(t)
    let socket: Socket | undefined

    const connection = new Connection('test-client', {
      connectTimeout: 100,
      tls,
      socketFactory: ({ port, signal }) => {
        socket = open(port, { signal })
        return socket
      }
    })
    t.after(() => connection.close())
    const failures = trackFailures(t, connection)

    await rejects(() => connection.connect('localhost', port) as Promise<unknown>, TimeoutError)
    await scheduler.wait(100)

    ok(socket?.destroyed)
    assertSingleTimeout(failures)
  })
}

// The test runner fails a test on an uncaught exception, which is what an unhandled 'error' on these sockets is
for (const { label, close } of [
  { label: 'a timeout', close: false },
  { label: 'a close', close: true }
]) {
  test(`Connection.connect should ignore the error of a late socketFactory socket after ${label}`, async t => {
    const { port } = await createServer(t)
    const released = Promise.withResolvers<void>()
    const opened = Promise.withResolvers<Socket>()

    const connection = new Connection('test-client', {
      connectTimeout: 100,
      async socketFactory ({ port, signal }) {
        await released.promise
        const socket = createConnection({ host: 'localhost', port, signal })
        opened.resolve(socket)
        return socket
      }
    })
    t.after(() => connection.close())

    const connecting = connection.connect('localhost', port) as Promise<void>

    if (close) {
      await connection.close()
    }

    await rejects(connecting, close ? NetworkError : TimeoutError)

    released.resolve()
    const socket = await opened.promise
    await scheduler.wait(50)
    ok(socket.destroyed)
  })
}

test('Connection.connect should ignore the error of a socketFactory socket it refuses', async t => {
  const { port } = await createServer(t)
  const connection = new Connection('test-client', {
    socketFactory: ({ port }) => {
      const socket = createConnection({ host: 'localhost', port })
      socket.destroy(new Error('Destroyed by the factory.'))
      return socket
    }
  })
  t.after(() => connection.close())

  await rejects(() => connection.connect('localhost', port) as Promise<unknown>, (error: NetworkError) => {
    ok(error.cause instanceof UserError)
    return true
  })
  await scheduler.wait(50)
})

test('Connection should close after connectionsMaxIdle without requests', { timeout: 3000 }, async t => {
  const { port } = await createServer(t)
  const connection = new Connection('test-client', { connectionsMaxIdle: 100 })
  t.after(() => connection.close())

  let statusOnIdle
  connection.once('idle', () => {
    statusOnIdle = connection.status
  })

  await connection.connect('localhost', port)
  await once(connection, 'close')

  strictEqual(statusOnIdle, ConnectionStatuses.CLOSING)
  strictEqual(connection.status, ConnectionStatuses.CLOSED)
})

test('Connection should not close for connectionsMaxIdle while a request is in flight', { timeout: 3000 }, async t => {
  const { server, port } = await createServer(t)
  const connection = new Connection('test-client', { connectionsMaxIdle: 100 })
  t.after(() => connection.close())

  // Respond well after connectionsMaxIdle has elapsed
  server.on('connection', socket => {
    socket.on('data', () => {
      setTimeout(() => socket.write(Buffer.from([0, 0, 0, 4, 0, 0, 0, 1])), 300)
    })
  })

  await connection.connect('localhost', port)

  let closed = false
  connection.once('close', () => {
    closed = true
  })

  function payloadFn () {
    const writer = Writer.create()
    writer.appendInt32(42)
    return writer
  }

  await new Promise<string>((resolve, reject) => {
    connection.send(
      0, // apiKey
      0, // apiVersion
      payloadFn,
      function () {
        return 'Success'
      }, // Dummy parser
      false, // hasRequestHeaderTaggedFields
      false, // hasResponseHeaderTaggedFields
      (err, returnValue) => {
        if (err) {
          reject(err)
        } else {
          resolve(returnValue!)
        }
      }
    )
  })

  strictEqual(closed, false)
  strictEqual(connection.status, ConnectionStatuses.CONNECTED)

  // Once the response is received the connection becomes idle again
  await once(connection, 'close')
})

test('Connection.send should enqueue request and process response', async t => {
  const { server, port } = await createServer(t)
  const connection = new Connection('test-client')
  t.after(() => connection.close())

  const verifyTracingChannel = createTracingChannelVerifier(
    connectionsApiChannel.name,
    ['connection'],
    {
      start (context: ConnectionDiagnosticEvent) {
        deepStrictEqual(context, {
          operationId: mockedOperationId,
          connection,
          operation: 'send',
          apiKey: 1,
          apiVersion: 1,
          correlationId: 1
        })
      },
      asyncStart (context: ConnectionDiagnosticEvent) {
        deepStrictEqual(context, {
          operationId: mockedOperationId,
          connection,
          operation: 'send',
          apiKey: 1,
          apiVersion: 1,
          correlationId: 1,
          result: {
            result: 123
          }
        })
      },
      error (context: ConnectionDiagnosticEvent) {
        ok(typeof context === 'undefined')
      }
    },
    (_label: string, context: ConnectionDiagnosticEvent) => {
      return context.operation === 'send'
    }
  )

  // Create a mock server that responds to requests
  server.on('connection', socket => {
    // Handle data coming from client
    socket.on('data', data => {
      // Read the correlation ID from the request
      const correlationId = data.readInt32BE(4 + 2 + 2) // Skip size, apiKey, apiVersion
      deepStrictEqual(data.readUInt8(data.length - 3), 0) // Check tagged fields
      deepStrictEqual(data.readInt32BE(data.length - 4), 42) // Check payload

      // Write first part of the response
      // Create a mock response
      const response = Buffer.alloc(4 + 4 + 1) // size + correlationId + taggedFields
      response.writeInt32BE(9, 0) // size (9 bytes payload)
      response.writeInt32BE(correlationId, 4) // same correlationId
      response.writeUInt8(0, 8) // tagged fields

      socket.write(response)

      // Wait few milliseconds to simulate async processing, then write the rest of the response
      setTimeout(() => {
        // Create a mock result
        const result = Buffer.alloc(4) // 4 bytes for the result
        result.writeInt32BE(123) // mock result

        // Send back the response
        socket.end(result)
      }, 500)
    })
  })

  await connection.connect('localhost', port)

  // Create mock payload function
  function payloadFn () {
    const writer = Writer.create()
    writer.appendInt32(42) // Some mock data
    return writer
  }

  // Create mock parser function
  function parser (_apiKey: number, _apiVersion: number, _correlationId: number, reader: Reader) {
    return { result: reader.readInt32() }
  }

  // Send a request
  await new Promise<void>((resolve, reject) => {
    connection.send(
      1, // apiKey
      1, // apiVersion
      payloadFn,
      parser,
      true, // hasRequestHeaderTaggedFields
      true, // hasResponseHeaderTaggedFields
      (err, data) => {
        if (err) {
          reject(err)
          return
        }

        // Verify response
        try {
          deepStrictEqual(data, { result: 123 })
          resolve()
        } catch (e) {
          reject(e)
        }
      }
    )
  })

  verifyTracingChannel()
})

const maxResponseBytesLimit = 100

function maxResponseBytesPayload (): Writer {
  return Writer.create().appendInt32(42)
}

function maxResponseBytesParser (_apiKey: number, _apiVersion: number, _correlationId: number, reader: Reader) {
  return { first: reader.readInt32(), remaining: reader.remaining }
}

function sendForMaxResponseBytes (connection: Connection): Promise<unknown> {
  return new Promise((resolve, reject) => {
    connection.send(1, 1, maxResponseBytesPayload, maxResponseBytesParser, true, true, (err, data) =>
      err ? reject(err) : resolve(data)
    )
  })
}

// Writes a complete response of the given declared size: correlation id, tagged fields and a body
function completeResponse (correlationId: number, size: number): Buffer {
  const response = Buffer.alloc(4 + size)
  response.writeInt32BE(size, 0)
  response.writeInt32BE(correlationId, 4)
  response.writeUInt8(0, 8) // tagged fields
  response.writeInt32BE(7, 9)
  return response
}

test('Connection should refuse a response larger than maxResponseBytes', { timeout: 5000 }, async t => {
  const { server, port } = await createServer(t)
  const connection = new Connection('test-client', { maxResponseBytes: maxResponseBytesLimit })
  t.after(() => connection.close())

  const serverSocket = once(server, 'connection')
  await connection.connect('localhost', port)
  const [socket] = (await serverSocket) as [Socket]
  const serverClosed = once(socket, 'close')

  // Only the size prefix and the correlation id: the body is never sent
  socket.on('data', data => {
    const response = Buffer.alloc(8)
    response.writeInt32BE(maxResponseBytesLimit + 1, 0)
    response.writeInt32BE(data.readInt32BE(4 + 2 + 2), 4)
    socket.write(response)
  })

  const closed = once(connection, 'close')

  await rejects(sendForMaxResponseBytes(connection), (error: NetworkError) => {
    strictEqual(error.code, 'PLT_KFK_NETWORK')
    strictEqual(error.canRetry, false)
    strictEqual(error.responseTooLarge, true)
    deepStrictEqual(error.broker, { host: 'localhost', port })
    strictEqual(NetworkError.isRetryable(error), false)
    strictEqual(
      error.message,
      `Response of ${maxResponseBytesLimit + 1} bytes is larger than maxResponseBytes (${maxResponseBytesLimit}).`
    )
    return true
  })

  await serverClosed
  await closed
  strictEqual(connection.status, 'closed')
})

test('Connection should fail every pending request when a response is larger than maxResponseBytes', { timeout: 5000 }, async t => {
  const { server, port } = await createServer(t)
  const connection = new Connection('test-client', { maxResponseBytes: maxResponseBytesLimit, maxInflights: 2 })
  t.after(() => connection.close())

  const serverSocket = once(server, 'connection')
  await connection.connect('localhost', port)
  const [socket] = (await serverSocket) as [Socket]

  let received = Buffer.alloc(0)
  let answered = false
  socket.on('data', data => {
    received = Buffer.concat([received, data])

    // Count the complete request frames by walking their size prefixes
    let frames = 0
    let offset = 0
    while (received.length - offset >= 4 && received.length - offset >= 4 + received.readInt32BE(offset)) {
      offset += 4 + received.readInt32BE(offset)
      frames++
    }

    // Answer the first request only once both have arrived
    if (answered || frames < 2) {
      return
    }

    answered = true
    const response = Buffer.alloc(8)
    response.writeInt32BE(maxResponseBytesLimit + 1, 0)
    response.writeInt32BE(received.readInt32BE(4 + 2 + 2), 4)
    socket.write(response)
  })

  const results = await Promise.allSettled([sendForMaxResponseBytes(connection), sendForMaxResponseBytes(connection)])

  const [first, second] = results as PromiseRejectedResult[]
  strictEqual(first.status, 'rejected')
  strictEqual(second.status, 'rejected')
  strictEqual(first.reason.responseTooLarge, true)
  strictEqual(first.reason, second.reason)
})

test('Connection should parse a response exactly at maxResponseBytes', { timeout: 5000 }, async t => {
  const { server, port } = await createServer(t)
  const connection = new Connection('test-client', { maxResponseBytes: maxResponseBytesLimit })
  t.after(() => connection.close())

  server.on('connection', socket => {
    socket.on('data', data => {
      socket.write(completeResponse(data.readInt32BE(4 + 2 + 2), maxResponseBytesLimit))
    })
  })

  await connection.connect('localhost', port)

  // The body is 4 + 91 bytes after the correlation id and the tagged fields
  deepStrictEqual(await sendForMaxResponseBytes(connection), { first: 7, remaining: maxResponseBytesLimit - 9 })
})

test('Connection should not limit the size of a response when maxResponseBytes is unset', { timeout: 5000 }, async t => {
  const { server, port } = await createServer(t)
  const connection = new Connection('test-client')
  t.after(() => connection.close())

  const size = 64 * 1024

  server.on('connection', socket => {
    socket.on('data', data => {
      socket.write(completeResponse(data.readInt32BE(4 + 2 + 2), size))
    })
  })

  await connection.connect('localhost', port)

  deepStrictEqual(await sendForMaxResponseBytes(connection), { first: 7, remaining: size - 9 })
})

test('Connection.send should await payloads without reordering requests', async t => {
  const { port } = await createServer(t)
  const connection = new Connection('test-client')
  t.after(() => connection.close())
  await connection.connect('localhost', port)

  const callbacks: number[] = []

  function send (id: number, createPayload: () => Writer | Promise<Writer>): Promise<void> {
    return new Promise((resolve, reject) => {
      connection.send(
        0,
        0,
        createPayload,
        () => undefined,
        false,
        false,
        error => {
          if (error) {
            reject(error)
          } else {
            callbacks.push(id)
            resolve()
          }
        }
      )
    })
  }

  const first = send(1, async () => {
    await new Promise(resolve => setTimeout(resolve, 50))
    const writer = Writer.create().appendInt8(1)
    writer.context.noResponse = true
    return writer
  })
  const second = send(2, () => {
    const writer = Writer.create().appendInt8(2)
    writer.context.noResponse = true
    return writer
  })

  await Promise.all([first, second])
  deepStrictEqual(callbacks, [1, 2])
})

test('Connection.send should release the payload queue after an async payload error', async t => {
  const { port } = await createServer(t)
  const connection = new Connection('test-client')
  t.after(() => connection.close())
  await connection.connect('localhost', port)

  const expectedError = new Error('payload failed')
  const failed = new Promise<void>((resolve, reject) => {
    connection.send(
      0,
      0,
      async () => {
        throw expectedError
      },
      () => undefined,
      false,
      false,
      error => {
        if (error === expectedError) {
          resolve()
        } else {
          reject(error)
        }
      }
    )
  })
  const succeeded = new Promise<void>((resolve, reject) => {
    connection.send(
      0,
      0,
      () => {
        const writer = Writer.create().appendInt8(1)
        writer.context.noResponse = true
        return writer
      },
      () => undefined,
      false,
      false,
      error => (error ? reject(error) : resolve())
    )
  })

  await Promise.all([failed, succeeded])
})

test('Connection.send should handle requests with response', async t => {
  const { server, port } = await createServer(t)
  const connection = new Connection('test-client')
  t.after(() => connection.close())

  // Setup a simple echo server
  server.on('connection', socket => {
    socket.on('data', () => {
      setTimeout(() => socket.write(Buffer.from([0, 0, 0, 0, 0, 0, 0, 1])), 1000)
    })
  })

  await connection.connect('localhost', port)

  function payloadFn () {
    const writer = Writer.create()
    writer.appendInt32(42)
    return writer
  }

  await new Promise<string>((resolve, reject) => {
    connection.send(
      0, // apiKey
      0, // apiVersion
      payloadFn,
      function () {
        return 'Success'
      }, // Dummy parser
      false, // hasRequestHeaderTaggedFields
      false, // hasResponseHeaderTaggedFields
      (err, returnValue) => {
        if (err) {
          reject(err)
        } else {
          resolve(returnValue!)
        }
      }
    )
  })
})

test('Connection.send should write large chunks without copying them and release the pooled ones', async t => {
  clearBufferPool()

  const { server, port } = await createServer(t)
  const connection = new Connection()
  t.after(() => connection.close())

  const received: Buffer[] = []
  let receivedLength = 0
  const { promise: allReceived, resolve: onAllReceived } = Promise.withResolvers<void>()

  const pooled = acquireBuffer(40000).fill(1)
  const pooledMemory = pooled.buffer
  const unpooled = Buffer.alloc(20000, 2)

  // Size, apiKey, apiVersion, correlationId and a null clientId, then the payload
  const expectedLength = 4 + 2 + 2 + 4 + 2 + 4 + pooled.length + 4 + 4 + unpooled.length + 4

  server.on('connection', socket => {
    socket.on('data', data => {
      received.push(data)
      receivedLength += data.length

      if (receivedLength === expectedLength) {
        onAllReceived()
      }
    })
  })

  await connection.connect('localhost', port)

  function payloadFn () {
    const writer = Writer.create()
    writer.appendInt32(42).append(pooled).appendInt32(43).appendInt32(44).append(unpooled).appendInt32(45)
    writer.context.noResponse = true
    return writer
  }

  await new Promise<void>((resolve, reject) => {
    connection.send(
      0,
      0,
      payloadFn,
      () => undefined,
      false,
      false,
      err => (err ? reject(err) : resolve())
    )
  })

  await allReceived

  const data = Buffer.concat(received)
  const payload = data.subarray(4 + 2 + 2 + 4 + 2)

  strictEqual(data.readInt32BE(0), expectedLength - 4)
  strictEqual(payload.readInt32BE(0), 42)
  ok(payload.subarray(4, 40004).equals(Buffer.alloc(40000, 1)))
  strictEqual(payload.readInt32BE(40004), 43)
  strictEqual(payload.readInt32BE(40008), 44)
  ok(payload.subarray(40012, 60012).equals(Buffer.alloc(20000, 2)))
  strictEqual(payload.readInt32BE(60012), 45)

  // The pooled buffer can be used again once it has been written
  for (let i = 0; i < 100 && idlePooledBytes() === 0; i++) {
    await scheduler.wait(10)
  }

  strictEqual(idlePooledBytes(), 65536)
  strictEqual(acquireBuffer(40000).buffer, pooledMemory)
})

test('Connection.send should time out eventually (custom timeout)', async t => {
  const { server, port } = await createServer(t)
  const customTimeout = 2000
  const connection = new Connection('test-client', { requestTimeout: customTimeout })
  t.after(() => connection.close())

  // Setup a simple echo server
  server.on('connection', socket => {
    socket.on('data', () => {
      setTimeout(() => socket.write(Buffer.from([0, 0, 0, 0, 0, 0, 0, 1])), 10000)
    })
  })

  await connection.connect('localhost', port)

  // Create payload function that indicates no response is expected
  function payloadFn () {
    const writer = Writer.create()
    writer.appendInt32(42)
    return writer
  }

  const startTime = performance.now()
  try {
    await new Promise<string>((resolve, reject) => {
      connection.send(
        0, // apiKey
        0, // apiVersion
        payloadFn,
        function () {
          return 'Success'
        }, // Dummy parser
        false, // hasRequestHeaderTaggedFields
        false, // hasResponseHeaderTaggedFields
        (err, returnValue) => {
          if (err) {
            reject(err)
          } else {
            resolve(returnValue!)
          }
        }
      )
    })
    throw new Error('Expected request to time out')
  } catch (error) {
    deepStrictEqual((error as Error).message, 'Request timed out')
    const elapsed = performance.now() - startTime
    // Allow 50ms for differences between libuv's cached loop time and performance.now().
    strictEqual(elapsed >= customTimeout - 50, true, 'Should not time out significantly before the custom timeout')
    // Allow 10% tolerance
    strictEqual(elapsed < customTimeout * 1.1, true, 'Should time out with custom timeout')
  }
})

test('Connection.send should add the time the broker may hold a request to its timeout', async t => {
  const { server, port } = await createServer(t)
  const connection = new Connection('test-client', { requestTimeout: 500 })
  t.after(() => connection.close())

  // The response arrives after requestTimeout, but before requestTimeout plus the time the broker may hold the request
  server.on('connection', socket => {
    socket.on('data', () => {
      setTimeout(() => socket.write(Buffer.from([0, 0, 0, 0, 0, 0, 0, 1])), 1000)
    })
  })

  await connection.connect('localhost', port)

  function payloadFn () {
    const writer = Writer.create()
    writer.appendInt32(42)
    writer.context.brokerWait = 1000
    return writer
  }

  const result = await new Promise<string>((resolve, reject) => {
    connection.send(
      0, // apiKey
      0, // apiVersion
      payloadFn,
      function () {
        return 'Success'
      }, // Dummy parser
      false, // hasRequestHeaderTaggedFields
      false, // hasResponseHeaderTaggedFields
      (err, returnValue) => {
        if (err) {
          reject(err)
        } else {
          resolve(returnValue!)
        }
      }
    )
  })

  strictEqual(result, 'Success')
})

test('Connection.send should time out a held request after requestTimeout plus the time the broker may hold it', async t => {
  const { server, port } = await createServer(t)
  const requestTimeout = 500
  const brokerWait = 1000
  const connection = new Connection('test-client', { requestTimeout })
  t.after(() => connection.close())

  server.on('connection', socket => {
    socket.on('data', () => {
      setTimeout(() => socket.write(Buffer.from([0, 0, 0, 0, 0, 0, 0, 1])), 5000)
    })
  })

  await connection.connect('localhost', port)

  function payloadFn () {
    const writer = Writer.create()
    writer.appendInt32(42)
    writer.context.brokerWait = brokerWait
    return writer
  }

  const expected = requestTimeout + brokerWait
  const startTime = performance.now()
  try {
    await new Promise<string>((resolve, reject) => {
      connection.send(
        0, // apiKey
        0, // apiVersion
        payloadFn,
        function () {
          return 'Success'
        }, // Dummy parser
        false, // hasRequestHeaderTaggedFields
        false, // hasResponseHeaderTaggedFields
        (err, returnValue) => {
          if (err) {
            reject(err)
          } else {
            resolve(returnValue!)
          }
        }
      )
    })
    throw new Error('Expected request to time out')
  } catch (error) {
    deepStrictEqual((error as Error).message, 'Request timed out')
    const elapsed = performance.now() - startTime
    // Allow 50ms for differences between libuv's cached loop time and performance.now().
    strictEqual(elapsed >= expected - 50, true, 'Should not time out before requestTimeout plus the broker wait')
    // Allow 10% tolerance
    strictEqual(elapsed < expected * 1.1, true, 'Should time out at requestTimeout plus the broker wait')
  }
})

test('Connection.send should cap the request timeout to the largest delay a timer accepts', async t => {
  const { server, port } = await createServer(t)
  // Above 2^31 - 1 ms, Node fires a timer after 1 ms instead
  const connection = new Connection('test-client', { requestTimeout: 2 ** 31 - 1 })
  t.after(() => connection.close())

  server.on('connection', socket => {
    socket.on('data', () => {
      setTimeout(() => socket.write(Buffer.from([0, 0, 0, 0, 0, 0, 0, 1])), 100)
    })
  })

  await connection.connect('localhost', port)

  function payloadFn () {
    const writer = Writer.create()
    writer.appendInt32(42)
    writer.context.brokerWait = 1000
    return writer
  }

  const result = await new Promise<string>((resolve, reject) => {
    connection.send(
      0, // apiKey
      0, // apiVersion
      payloadFn,
      function () {
        return 'Success'
      }, // Dummy parser
      false, // hasRequestHeaderTaggedFields
      false, // hasResponseHeaderTaggedFields
      (err, returnValue) => {
        if (err) {
          reject(err)
        } else {
          resolve(returnValue!)
        }
      }
    )
  })

  strictEqual(result, 'Success')
})

test('Connection.send should destroy the socket and close the connection when a request times out', { timeout: 3000 }, async t => {
  const { server, port } = await createServer(t)
  const customTimeout = 500
  const connection = new Connection('test-client', { requestTimeout: customTimeout })
  t.after(() => connection.close())

  const events: string[] = []
  let statusOnClosing: string | undefined
  connection.on('closing', () => {
    events.push('closing')
    statusOnClosing = connection.status
  })
  connection.on('close', () => events.push('close'))

  let serverSocket: Socket | undefined
  server.on('connection', socket => {
    serverSocket = socket
    socket.on('error', () => {})
  })

  await connection.connect('localhost', port)

  function payloadFn () {
    const writer = Writer.create()
    writer.appendInt32(42)
    return writer
  }

  try {
    let callCount = 0

    await rejects(
      () =>
        new Promise<string>((resolve, reject) => {
          connection.send(
            0, // apiKey
            0, // apiVersion
            payloadFn,
            function () {
              return 'Success'
            }, // Dummy parser
            false, // hasRequestHeaderTaggedFields
            false, // hasResponseHeaderTaggedFields
            (err, returnValue) => {
              callCount++
              events.push('callback')
              if (err) {
                reject(err)
              } else {
                resolve(returnValue!)
              }
            }
          )
        }),
      { code: 'PLT_KFK_NETWORK', message: 'Request timed out', broker: { host: 'localhost', port }, correlationId: 1 }
    )

    // The status flip happens synchronously inside #onRequestTimeout, before the async socket
    // 'close' event ever fires — checking it here (rather than only after awaiting 'close' below)
    // guards against a concurrent ConnectionPool#get() being handed this connection while it still
    // reports CONNECTED despite already being torn down.
    strictEqual(connection.status === ConnectionStatuses.CONNECTED, false, 'status must not still report CONNECTED once the timeout has fired')

    // #onClose runs synchronously as part of the socket 'close' sequence, before the 'close'
    // event that once() below is waiting for is emitted — so by the time this resolves, #onClose
    // has already had its chance to (incorrectly) re-invoke this request's callback a second time
    // if the #inflightRequests removal / !request.timedOut guard in #onRequestTimeout/#onClose regressed.
    await once(connection, 'close')
    strictEqual(connection.status, ConnectionStatuses.CLOSED)
    strictEqual(callCount, 1, 'the timed-out request callback must not be invoked a second time by the close cascade')
    strictEqual(statusOnClosing, ConnectionStatuses.CLOSING)
    deepStrictEqual(events, ['closing', 'callback', 'close'])
  } finally {
    serverSocket?.destroy()
  }
})

test('Connection.send should fail other in-flight requests immediately when a sibling request times out', { timeout: 5000 }, async t => {
  const { server, port } = await createServer(t)
  const customTimeout = 2000
  const connection = new Connection('test-client', { requestTimeout: customTimeout, maxInflights: 2 })
  t.after(() => connection.close())

  let serverSocket: Socket | undefined
  server.on('connection', socket => {
    serverSocket = socket
    socket.on('error', () => {})
  })

  await connection.connect('localhost', port)

  function payloadFn () {
    const writer = Writer.create()
    writer.appendInt32(42)
    return writer
  }

  function sendOne (): Promise<string> {
    return new Promise<string>((resolve, reject) => {
      connection.send(
        0, // apiKey
        0, // apiVersion
        payloadFn,
        function () {
          return 'Success'
        }, // Dummy parser
        false, // hasRequestHeaderTaggedFields
        false, // hasResponseHeaderTaggedFields
        (err, returnValue) => {
          if (err) {
            reject(err)
          } else {
            resolve(returnValue!)
          }
        }
      )
    })
  }

  try {
    const startTime = performance.now()
    const firstPromise = sendOne()

    await scheduler.wait(customTimeout / 2)
    const secondPromise = sendOne()

    await rejects(() => firstPromise, { message: 'Request timed out' })
    await rejects(() => secondPromise, { code: 'PLT_KFK_NETWORK', message: 'Connection closed' })

    const secondElapsed = performance.now() - startTime
    // Without the fix, the second request only fails once its OWN timer elapses at roughly
    // (customTimeout / 2) + customTimeout = 3000ms. With the fix it fails via the close cascade
    // shortly after the first request's timeout, i.e. around customTimeout = 2000ms.
    strictEqual(secondElapsed < customTimeout * 1.3, true, `second request should fail via cascade (took ${secondElapsed}ms)`)
  } finally {
    serverSocket?.destroy()
  }
})

test('Connection.send should deliver a retriable timeout error so the client can self-heal', { timeout: 3000 }, async t => {
  const { server, port } = await createServer(t)
  const customTimeout = 500
  const connection = new Connection('test-client', { requestTimeout: customTimeout })
  t.after(() => connection.close())

  // Accept the connection but never respond. Destroyed explicitly below for the same reason as the
  // preceding timeout tests — the accepted socket cannot detect the client's abrupt destroy().
  let serverSocket: Socket | undefined
  server.on('connection', socket => {
    serverSocket = socket
    socket.on('error', () => {})
  })

  await connection.connect('localhost', port)

  function payloadFn () {
    const writer = Writer.create()
    writer.appendInt32(42)
    return writer
  }

  try {
    let capturedError: Error | null = null
    await rejects(
      () =>
        new Promise<string>((resolve, reject) => {
          connection.send(
            0, // apiKey
            0, // apiVersion
            payloadFn,
            function () {
              return 'Success'
            }, // Dummy parser
            false, // hasRequestHeaderTaggedFields
            false, // hasResponseHeaderTaggedFields
            (err, returnValue) => {
              if (err) {
                capturedError = err
                reject(err)
              } else {
                resolve(returnValue!)
              }
            }
          )
        }),
      { message: 'Request timed out' }
    )

    // The timeout error must be retriable so kPerformWithRetry (and the ListOffsets metadata-refresh
    // gate) re-issues the request on a fresh connection, rather than surfacing a dead-end failure.
    strictEqual((capturedError as unknown as { canRetry?: boolean } | null)?.canRetry, true, 'timeout error must carry canRetry === true')
    strictEqual(NetworkError.isRetryable(capturedError), true, 'timeout error must be retriable per NetworkError.isRetryable')
  } finally {
    serverSocket?.destroy()
  }
})

test('Connection.send should handle requests with no response', async t => {
  const { server, port } = await createServer(t)
  const connection = new Connection('test-client')
  t.after(() => connection.close())

  // Setup a simple echo server
  server.on('connection', socket => {
    socket.on('data', () => {
      // Server does nothing with the data
    })
  })

  await connection.connect('localhost', port)

  // Create payload function that indicates no response is expected
  function payloadFn () {
    const writer = Writer.create()
    writer.appendInt32(42)
    writer.context.noResponse = true
    return writer
  }

  // Using noResponseCallback
  await new Promise<void>((resolve, reject) => {
    connection.send(
      0, // apiKey
      0, // apiVersion
      payloadFn,
      function () {
        return {}
      }, // Dummy parser
      false, // hasRequestHeaderTaggedFields
      false, // hasResponseHeaderTaggedFields
      (err, canWrite) => {
        if (err) {
          reject(err)
          return
        }

        try {
          strictEqual(canWrite, true)
          resolve()
        } catch (e) {
          reject(e)
        }
      }
    )
  })
})

test('Connection should handle socket drain events', async t => {
  const { server, port } = await createServer(t)
  const connection = new Connection('test-client', { handleBackPressure: true })
  t.after(() => connection.close())

  const writesPerRequest = 1

  server.on('connection', socket => {
    socket.resume()
  })

  await connection.connect('localhost', port)

  // Override socket's write method to track writes
  const originalWrite = connection.socket.write
  let writeCallCount = 0

  connection.socket.write = function write (...args: any[]) {
    writeCallCount++

    // Simulate backpressure
    if (writeCallCount <= writesPerRequest * 2) {
      originalWrite.call(connection.socket, ...(args as unknown as Parameters<typeof originalWrite>))
      return false
    }

    return originalWrite.call(connection.socket, ...(args as unknown as Parameters<typeof originalWrite>))
  }
  // Create payload
  function payloadFn () {
    const writer = Writer.create()
    writer.appendInt32(42)
    writer.context.noResponse = true
    return writer
  }

  connection.send(
    0, // apiKey
    0, // apiVersion
    payloadFn,
    function () {
      return {}
    },
    false,
    false,
    () => {}
  )

  connection.send(
    0, // apiKey
    0, // apiVersion
    payloadFn,
    function () {
      return {}
    },
    false,
    false,
    () => {}
  )

  connection.send(
    0, // apiKey
    0, // apiVersion
    payloadFn,
    function () {
      return {}
    },
    false,
    false,
    () => {}
  )

  connection.send(
    0, // apiKey
    0, // apiVersion
    payloadFn,
    function () {
      return {}
    },
    false,
    false,
    () => {}
  )

  // Each request has 7 buffers (4 for size, 2 for apiKey, 1 for apiVersion)

  deepStrictEqual(writeCallCount, writesPerRequest, 'Only one request should be sent immediately')

  connection.socket.emit('drain')
  deepStrictEqual(writeCallCount, 2 * writesPerRequest, 'The second request should be sent after drain')

  connection.socket.emit('drain')
  deepStrictEqual(writeCallCount, 4 * writesPerRequest, 'All other request should be sent after the second drain')
})

test('Connection should handle unexpected correlation IDs', async t => {
  const { server, port } = await createServer(t)
  const connection = new Connection('test-client')
  t.after(() => connection.close())

  // Mock server that sends response with unexpected correlation ID
  server.on('connection', socket => {
    socket.on('error', err => {
      // The client may close/reset while we are writing the second response.
      // Ignore this expected race to keep the test deterministic.
      if ((err as NodeJS.ErrnoException).code !== 'ECONNRESET') {
        throw err
      }
    })

    socket.on('data', () => {
      // Create response with unexpected correlation ID
      const response = Buffer.alloc(4 + 4 + 4) // size + correlationId + result
      response.writeInt32BE(8, 0) // size (8 bytes payload)
      response.writeInt32BE(99999, 4) // Unexpected correlationId
      response.writeInt32BE(123, 8) // mock result
      socket.write(response)

      // Put next write on event loop to ensure onData is first processing only the first response
      setTimeout(() => {
        if (socket.writable) {
          // Send another response with another unexpected correlation ID
          // If this is received and processed by the connection, it will lead to an unhandled exception, because the
          // connection only attaches an error handler via 'once'.
          const response2 = Buffer.alloc(4 + 4 + 4) // size + correlationId + result
          response2.writeInt32BE(8, 0) // size (8 bytes payload)
          response2.writeInt32BE(100000, 4) // Unexpected correlationId
          response2.writeInt32BE(124, 8) // mock result
          socket.write(response2)
        }
      }, 0)
    })
  })

  await connection.connect('localhost', port)

  // Listen for error
  const errorPromise = new Promise<Error>(resolve => {
    connection.once('error', err => {
      resolve(err)
    })
  })

  // Create payload
  function payloadFn () {
    const writer = Writer.create()
    writer.appendInt32(42)
    return writer
  }

  // Send a request
  connection.send(
    0, // apiKey
    0, // apiVersion
    payloadFn,
    function () {
      return {}
    },
    false,
    false,
    () => {} // Dummy callback
  )

  // Wait for error
  const error = await errorPromise
  ok(error instanceof NetworkError)
  ok(error.cause instanceof UnexpectedCorrelationIdError)
  strictEqual(error.cause.message, 'Received unexpected response with correlation_id=99999')

  // Put test finish on event loop to allow server to send the second unexpected correlation ID
  await scheduler.wait(0)
})

test('Connection should handle socket errors', async t => {
  const { port } = await createServer(t)
  const connection = new Connection('test-client')
  t.after(() => connection.close())

  await connection.connect('localhost', port)

  // Listen for error
  const errorPromise = new Promise<Error>(resolve => {
    connection.once('error', err => {
      resolve(err)
    })
  })

  // Simulate a socket error
  connection.socket.emit('error', new Error('Socket error'))

  // Verify error
  const error = await errorPromise
  ok(error instanceof NetworkError)
  strictEqual(error.message, 'Connection error')
  deepStrictEqual(error.broker, { host: 'localhost', port })
  ok(error.cause instanceof Error)
  strictEqual(error.cause.message, 'Socket error')
})

test('Connection should handle close with in-flight and after-drain requests', async t => {
  const { server, port } = await createServer(t)
  const connection = new Connection('test-client', { handleBackPressure: true })
  t.after(() => connection.close())

  // Create a mock server that never responds
  const { promise: receivePromise, resolve } = Promise.withResolvers()
  server.on('connection', socket => {
    socket.once('data', resolve)
  })

  await connection.connect('localhost', port)

  // Create payload
  function payloadFn () {
    const writer = Writer.create()
    writer.appendInt32(42)
    return writer
  }

  let writeCallCount = 0
  const originalWrite = connection.socket.write
  connection.socket.write = function write (...args: any[]) {
    writeCallCount++

    // Simulate backpressure
    if (writeCallCount > 0) {
      originalWrite.call(connection.socket, ...(args as unknown as Parameters<typeof originalWrite>))
      return false
    }

    return originalWrite.call(connection.socket, ...(args as unknown as Parameters<typeof originalWrite>))
  }

  // Verify request gets error
  const requestPromise1 = new Promise((resolve, reject) => {
    connection.send(
      0, // apiKey
      0, // apiVersion
      payloadFn,
      function () {
        return {}
      },
      false,
      false,
      err => {
        if (err) {
          reject(err)
        }

        resolve(null)
      }
    )
  })

  const requestPromise2 = new Promise((resolve, reject) => {
    connection.send(
      0, // apiKey
      0, // apiVersion
      payloadFn,
      function () {
        return {}
      },
      false,
      false,
      err => {
        if (err) {
          reject(err)
        }

        resolve(null)
      }
    )
  })

  await receivePromise
  await connection.close()

  await rejects(() => requestPromise1, {
    code: 'PLT_KFK_NETWORK',
    message: 'Connection closed',
    broker: { host: 'localhost', port }
  })

  await rejects(() => requestPromise2, {
    code: 'PLT_KFK_NETWORK',
    message: 'Connection closed',
    broker: { host: 'localhost', port }
  })
})

// Sends a request with a dummy payload. It resolves with the result of the parser or, for requests without response,
// with whether the socket can be written
function sendDummyRequest (connection: Connection, noResponse: boolean): Promise<unknown> {
  return new Promise((resolve, reject) => {
    connection.send(
      0, // apiKey
      0, // apiVersion
      () => {
        const writer = Writer.create()
        writer.appendInt32(42)
        writer.context.noResponse = noResponse
        return writer
      },
      function () {
        return 'response'
      }, // Dummy parser
      false, // hasRequestHeaderTaggedFields
      false, // hasResponseHeaderTaggedFields
      (err, result) => {
        if (err) {
          reject(err)
        } else {
          resolve(result)
        }
      }
    )
  })
}

// Every write is accepted but reports a full buffer
function simulateBackPressure (connection: Connection): void {
  const socket = connection.socket
  const originalWrite = socket.write
  socket.write = function write (...args: any[]) {
    originalWrite.call(socket, ...(args as unknown as Parameters<typeof originalWrite>))
    return false
  }
}

test('Connection should fail requests without response waiting for the drain when closing', async t => {
  const { server, port } = await createServer(t)
  const connection = new Connection('test-client', { handleBackPressure: true })
  t.after(() => connection.close())

  server.on('connection', socket => {
    socket.on('error', () => {})
  })

  await connection.connect('localhost', port)
  simulateBackPressure(connection)

  // The first request is written and fills the buffer, the second one waits for the drain
  const written = sendDummyRequest(connection, true)
  const waiting = sendDummyRequest(connection, true)

  strictEqual(await written, false)

  await connection.close()

  // Without the fix the second callback is never invoked and this promise never settles
  await rejects(() => waiting, { code: 'PLT_KFK_NETWORK', message: 'Connection closed' })
})

test('Connection should fail requests without response waiting for the drain when detecting a TLS broker', async t => {
  const { server, port } = await createServer(t)
  const connection = new Connection('test-client', { handleBackPressure: true })
  t.after(() => connection.close())

  server.on('connection', socket => {
    socket.on('error', () => {})
    socket.once('data', () => {
      socket.write(Buffer.from([0x15, 0x03, 0x03, 0x00, 0x02, 0x02, 0x50]))
    })
  })

  await connection.connect('localhost', port)
  simulateBackPressure(connection)

  const written = sendDummyRequest(connection, true)
  const waiting = sendDummyRequest(connection, true)

  strictEqual(await written, false)

  // Without the fix the second callback is never invoked and this promise never settles
  await rejects(() => waiting, { code: UserError.code, message: 'Broker requires TLS.' })
})

test('Connection should fail requests without response started while closing a connection waiting for the drain', async t => {
  const { server, port } = await createServer(t)
  const connection = new Connection('test-client', { handleBackPressure: true, maxInflights: 1 })
  t.after(() => connection.close())

  server.on('connection', socket => {
    socket.on('error', () => {})
  })

  await connection.connect('localhost', port)
  simulateBackPressure(connection)

  // The first request is written and fills the buffer, the second one waits for a free slot in the queue
  const inflight = sendDummyRequest(connection, false)
  const queued = sendDummyRequest(connection, true)
  const results = Promise.allSettled([inflight, queued])

  await connection.close()

  // Failing the first request starts the second one: without the fix it waits for a drain which never happens
  const [inflightResult, queuedResult] = await results
  strictEqual((inflightResult as PromiseRejectedResult).reason.message, 'Connection closed')
  strictEqual((queuedResult as PromiseRejectedResult).reason.message, 'Connection closed')
})

test('Connection should fail requests with response started while closing a connection waiting for the drain', async t => {
  const { server, port } = await createServer(t)
  const connection = new Connection('test-client', { handleBackPressure: true, maxInflights: 1, requestTimeout: 500 })
  t.after(() => connection.close())

  server.on('connection', socket => {
    socket.on('error', () => {})
  })

  await connection.connect('localhost', port)
  simulateBackPressure(connection)

  const inflight = sendDummyRequest(connection, false)
  const queued = sendDummyRequest(connection, false)
  const results = Promise.allSettled([inflight, queued])

  await connection.close()

  // Without the fix the second request times out on the closed connection and moves it back to closing,
  // so any later close() would wait forever
  const [inflightResult, queuedResult] = await results
  strictEqual((inflightResult as PromiseRejectedResult).reason.message, 'Connection closed')
  strictEqual((queuedResult as PromiseRejectedResult).reason.message, 'Connection closed')
  strictEqual(connection.status, ConnectionStatuses.CLOSED)
})

// Answers every request frame with an empty response carrying the same correlation id
function respondToRequests (socket: Socket, data: Buffer): void {
  let offset = 0

  while (offset + 12 <= data.length) {
    const size = data.readInt32BE(offset)
    const response = Buffer.alloc(8)
    response.writeInt32BE(4, 0)
    response.writeInt32BE(data.readInt32BE(offset + 8), 4)
    socket.write(response)
    offset += 4 + size
  }
}

test('Connection should not wait for the drain of a previous socket when reconnecting', async t => {
  const { server, port } = await createServer(t)
  const connection = new Connection('test-client', { handleBackPressure: true })
  t.after(() => connection.close())

  server.on('connection', socket => {
    socket.on('error', () => {})
  })

  await connection.connect('localhost', port)
  simulateBackPressure(connection)

  strictEqual(await sendDummyRequest(connection, true), false)
  await connection.close()

  // The new socket has never been written, so requests must be sent right away
  await connection.connect('localhost', port)
  strictEqual(await sendDummyRequest(connection, true), true)
})

test('Connection should discard partial responses of a previous socket when reconnecting', async t => {
  const { server, port } = await createServer(t)
  const connection = new Connection('test-client')
  t.after(() => connection.close())

  let connections = 0
  server.on('connection', socket => {
    socket.on('error', () => {})

    if (connections++ === 0) {
      // Send only the beginning of a response
      socket.once('data', () => {
        socket.write(Buffer.from([0x00, 0x00, 0x00, 0x08, 0x00, 0x00]))
      })
    } else {
      socket.on('data', data => respondToRequests(socket, data))
    }
  })

  await connection.connect('localhost', port)
  const request = sendDummyRequest(connection, false)
  await once(connection.socket, 'data')
  connection.socket.destroy()
  await rejects(() => request, { code: 'PLT_KFK_NETWORK', message: 'Connection closed' })

  // Without the fix the new response is appended to the partial one and its correlation id is not recognized
  await connection.connect('localhost', port)
  strictEqual(await sendDummyRequest(connection, false), 'response')
})

test('Connection should not complete requests of a previous socket again when reconnecting', async t => {
  const { server, port } = await createServer(t)
  const connection = new Connection('test-client', { maxInflights: 2 })
  t.after(() => connection.close())

  let respond = false
  server.on('connection', socket => {
    socket.on('error', () => {})
    socket.on('data', data => {
      if (respond) {
        respondToRequests(socket, data)
      }
    })
  })

  // Every socket closes with a request still inflight
  for (let i = 0; i < 3; i++) {
    await connection.connect('localhost', port)
    const request = sendDummyRequest(connection, false)
    connection.socket.destroy()
    await rejects(() => request, { code: 'PLT_KFK_NETWORK', message: 'Connection closed' })
  }

  respond = true
  await connection.connect('localhost', port)

  // Without the fix, requests of previous sockets are completed again on every close, which releases their slot in
  // the requests queue more than once and eventually loses the callbacks of new requests: this never settles
  const results = await Promise.all(Array.from({ length: 4 }, () => sendDummyRequest(connection, false)))
  deepStrictEqual(results, ['response', 'response', 'response', 'response'])
})

test('Connection should handle request serialization errors', async t => {
  const { port } = await createServer(t)
  const connection = new Connection('test-client')
  t.after(() => connection.close())

  const verifyTracingChannel = createTracingChannelVerifier(
    connectionsApiChannel.name,
    ['connection'],
    {
      error (context: ConnectionDiagnosticEvent) {
        deepStrictEqual((context.error as Error).message, 'Serialization error')
      }
    },
    (_label: string, context: ConnectionDiagnosticEvent) => {
      return context.operation === 'send'
    }
  )

  await connection.connect('localhost', port)

  // Create payload
  function payloadFn () {
    throw new Error('Serialization error')
  }

  // Create parser that throws an error
  function parser () {
    throw new Error('Parser error')
  }

  const requestPromise = new Promise((resolve, reject) => {
    connection.send(
      0, // apiKey
      0, // apiVersion
      payloadFn as () => Writer,
      parser,
      false,
      false,
      (err: any) => {
        if (err) {
          reject(err)
        }

        resolve(null)
      }
    )
  })

  await rejects(() => requestPromise, {
    message: 'Serialization error'
  })

  verifyTracingChannel()
})

test('Connection should handle response parsing errors', async t => {
  const { server, port } = await createServer(t)
  const connection = new Connection('test-client')
  t.after(() => connection.close())

  const verifyTracingChannel = createTracingChannelVerifier(
    connectionsApiChannel.name,
    ['connection'],
    {
      error (context: ConnectionDiagnosticEvent) {
        deepStrictEqual((context.error as Error).message, 'Parser error')
      }
    },
    (_label: string, context: ConnectionDiagnosticEvent) => {
      return context.operation === 'send'
    }
  )

  // Mock server that sends valid response
  server.on('connection', socket => {
    socket.on('data', data => {
      // Read the correlation ID from the request
      const correlationId = data.readInt32BE(4 + 2 + 2) // Skip size, apiKey, apiVersion

      // Create a response
      const response = Buffer.alloc(4 + 4 + 4) // size + correlationId + result
      response.writeInt32BE(8, 0) // size (8 bytes payload)
      response.writeInt32BE(correlationId, 4) // same correlationId
      response.writeInt32BE(123, 8) // mock result
      socket.end(response)
    })
  })

  await connection.connect('localhost', port)

  // Create payload
  function payloadFn () {
    const writer = Writer.create()
    writer.appendInt32(42)
    return writer
  }

  // Create parser that throws an error
  function parser () {
    throw new Error('Parser error')
  }

  // Send a request
  await new Promise<void>((resolve, reject) => {
    connection.send(
      0, // apiKey
      0, // apiVersion
      payloadFn,
      parser,
      false,
      false,
      err => {
        try {
          ok(err instanceof Error)
          strictEqual(err.message, 'Parser error')
          resolve()
        } catch (e) {
          reject(e)
        }
      }
    )
  })

  verifyTracingChannel()
})

test('Connection should handle response with tagged fields', async t => {
  const { server, port } = await createServer(t)
  const connection = new Connection('test-client')
  t.after(() => connection.close())

  // Mock server that sends response with tagged fields
  server.on('connection', socket => {
    socket.on('data', data => {
      // Read the correlation ID from the request
      const correlationId = data.readInt32BE(4 + 2 + 2) // Skip size, apiKey, apiVersion

      // Create a response with tagged fields
      const response = Buffer.alloc(4 + 4 + 1 + 4) // size + correlationId + tag + result
      response.writeInt32BE(9, 0) // size (9 bytes payload)
      response.writeInt32BE(correlationId, 4) // same correlationId
      response.writeUInt8(0, 8) // Tagged fields count (0)
      response.writeInt32BE(123, 9) // mock result
      socket.end(response)
    })
  })

  await connection.connect('localhost', port)

  // Create payload
  function payloadFn () {
    const writer = Writer.create()
    writer.appendInt32(42)
    return writer
  }

  // Create parser
  function parser (_apiKey: number, _apiVersion: number, _correlationId: number, reader: Reader) {
    return { result: reader.readInt32() }
  }

  // Send a request with tagged fields in response
  await new Promise<void>((resolve, reject) => {
    connection.send(
      0, // apiKey
      0, // apiVersion
      payloadFn,
      parser,
      false, // hasRequestHeaderTaggedFields
      true, // hasResponseHeaderTaggedFields - Important!
      (err, data) => {
        if (err) {
          reject(err)
          return
        }

        try {
          deepStrictEqual(data, { result: 123 })
          resolve()
        } catch (e) {
          reject(e)
        }
      }
    )
  })
})

test('Connection should handle send when not connected', async t => {
  const connection = new Connection('test-client')
  t.after(() => connection.close())

  // Create payload
  function payloadFn () {
    const writer = Writer.create()
    writer.appendInt32(42)
    return writer
  }

  // Send a request when not connected
  await new Promise<void>((resolve, reject) => {
    connection.send(
      0, // apiKey
      0, // apiVersion
      payloadFn,
      function () {
        return {}
      },
      false,
      false,
      err => {
        try {
          ok(err instanceof NetworkError)
          strictEqual(err.message, 'Connection closed')
          resolve()
        } catch (e) {
          reject(e)
        }
      }
    )
  })
})

test('Connection.connect should not connect to SASL protected broker by default', async t => {
  const connection = new Connection('clientId')
  t.after(() => connection.close())

  await connection.connect(saslBroker.host, saslBroker.port)
  await rejects(() => metadataV12.api.async(connection, []))
})

const kerberosPrincipal: KerberosCredentials = { username: 'admin-password@EXAMPLE.COM', password: 'admin' }
const kerberosAdmin: KerberosCredentials = { username: 'admin', password: 'admin' }

/*
  The GSSAPI handshake talks to the KDC before the connection is considered ready, so it is bounded
  by connectTimeout. The default 5s is not enough on a loaded CI machine.
*/
function connectionOptionsFor (mechanism: SASLMechanismValue): { connectTimeout?: number } {
  return mechanism === SASLMechanisms.GSSAPI ? { connectTimeout: 30000 } : {}
}

for (const mechanism of allowedSASLMechanisms) {
  let sasl: SASLOptions
  let saslBroker = parseBroker(kafkaSaslBootstrapServers[0])

  switch (mechanism) {
    case SASLMechanisms.OAUTHBEARER:
      sasl = { mechanism, token: 'token' }
      break
    case SASLMechanisms.GSSAPI:
      saslBroker = parseBroker(kafkaSaslKerberosBootstrapServers[0])
      sasl = {
        mechanism,
        username: kerberosPrincipal.username,
        password: kerberosPrincipal.password,
        authenticate: await createAuthenticator(
          'broker@broker-sasl-kerberos',
          'EXAMPLE.COM',
          'localhost:8000',
          kerberosPrincipal
        )
      }
      break
    default:
      sasl = { mechanism, username: 'admin', password: 'admin' }
  }

  test(`Connection.connect should connect to SASL protected broker using SASL/${mechanism}`, async t => {
    const connection = new Connection('clientId', { sasl, ...connectionOptionsFor(mechanism) })
    t.after(() => connection.close())

    await connection.connect(saslBroker.host, saslBroker.port)
    await metadataV12.api.async(connection, [])
  })
}

// Created once, and not per mechanism, as only the GSSAPI iteration ever invokes it
const gssapiAuthenticate = await createAuthenticator(
  'broker@broker-sasl-kerberos',
  'EXAMPLE.COM',
  'localhost:8000',
  kerberosAdmin
)

for (const mechanism of allowedSASLMechanisms) {
  const sasl: SASLOptions =
    mechanism === 'OAUTHBEARER' ? { mechanism, token: 'token' } : { mechanism, username: 'admin', password: 'admin' }

  const broker =
    mechanism === SASLMechanisms.GSSAPI
      ? parseBroker(kafkaSaslKerberosBootstrapServers[0])
      : parseBroker(kafkaSaslBootstrapServers[0])

  sasl.authenticate = async function customSaslAuthenticate (
    mechanism: SASLMechanismValue,
    connection: Connection,
    authenticate: SASLAuthenticationAPI,
    usernameProvider: string | CredentialProvider | undefined,
    passwordProvider: string | CredentialProvider | undefined,
    tokenProvider: string | CredentialProvider | undefined,
    callback: CallbackWithPromise<SaslAuthenticateResponse>
  ) {
    switch (mechanism) {
      case SASLMechanisms.PLAIN:
        saslPlain.authenticate(authenticate, connection, usernameProvider!, passwordProvider!, callback)

        break
      case SASLMechanisms.OAUTHBEARER:
        saslOAuthBearer.authenticate(authenticate, connection, tokenProvider!, {}, callback)
        break
      case SASLMechanisms.SCRAM_SHA_256:
      case SASLMechanisms.SCRAM_SHA_512:
        saslScramSha.authenticate(
          authenticate,
          connection,
          mechanism.substring(6) as ScramAlgorithm,
          usernameProvider!,
          passwordProvider!,
          defaultCrypto,
          callback
        )
        break
      case SASLMechanisms.GSSAPI:
        gssapiAuthenticate(
          mechanism,
          connection,
          authenticate,
          usernameProvider,
          passwordProvider,
          tokenProvider,
          callback
        )
    }
  }

  test(`Connection.connect should connect to SASL protected broker using SASL/${mechanism} using a custom implementation`, async t => {
    const connection = new Connection('clientId', { sasl, ...connectionOptionsFor(mechanism) })
    t.after(() => connection.close())

    await connection.connect(broker.host, broker.port)
    await metadataV12.api.async(connection, [])
  })
}

test('Connection.connect should reject unsupported mechanisms', async () => {
  const connection = new Connection('clientId', {
    // @ts-expect-error - Purposefully using an invalid mechanism
    sasl: { mechanism: 'WHATEVER', username: 'admin', password: 'admin' }
  })

  try {
    await connection.connect(saslBroker.host, saslBroker.port)
    throw new Error('Expected error not thrown')
  } catch (error) {
    deepStrictEqual(error.cause!.message, 'SASL mechanism WHATEVER not supported.')
  }
})

test('Connection.connect should handle handshake errors', async t => {
  const connection = new Connection('clientId', {
    sasl: { mechanism: SASLMechanisms.PLAIN, username: 'admin', password: 'admin' }
  })
  t.after(() => connection.close())

  mockConnectionAPI(connection, saslHandshakeV1.api.key)

  try {
    await connection.connect(saslBroker.host, saslBroker.port)
    throw new Error('Expected error not thrown')
  } catch (error) {
    ok(error instanceof NetworkError)
    ok(error.cause instanceof AuthenticationError)
    deepStrictEqual(error.cause.message, 'Cannot find a suitable SASL mechanism.')
    deepStrictEqual((error.cause.cause! as Error).message, mockedErrorMessage)
  }
})

test('Connection.connect should handle authentication errors', async t => {
  const connection = new Connection('clientId', {
    sasl: { mechanism: SASLMechanisms.PLAIN, username: 'admin', password: 'invalid' }
  })
  t.after(() => connection.close())

  try {
    await connection.connect(saslBroker.host, saslBroker.port)
    throw new Error('Expected error not thrown')
  } catch (error) {
    ok(error instanceof NetworkError)
    ok(error.cause instanceof AuthenticationError)
    deepStrictEqual(error.cause.message, 'SASL authentication failed.')
  }
})

test('Connection.connect should use the TLS hostname as the servername by default', async t => {
  const { server, port } = await createTLSServer(t)

  const hostPromise = Promise.withResolvers()
  server.on('secureConnection', socket => {
    hostPromise.resolve(socket.servername)
  })

  const connection = new Connection('test-client', {
    tls: {
      rejectUnauthorized: false
    }
  })
  t.after(() => connection.close())

  await connection.connect('localhost', port)

  deepStrictEqual(connection.status, ConnectionStatuses.CONNECTED)
  deepStrictEqual(connection.host, 'localhost')
  deepStrictEqual(connection.port, port)
  ok(connection.socket instanceof TLSSocket)
  deepStrictEqual(await hostPromise.promise, 'localhost')
})

for (const { host, tlsServerName, servername, expected } of [
  { host: 'localhost', tlsServerName: false, servername: undefined, expected: false },
  { host: '127.0.0.1', tlsServerName: undefined, servername: undefined, expected: false },
  { host: '::1', tlsServerName: undefined, servername: undefined, expected: false },
  { host: '127.0.0.1', tlsServerName: true, servername: undefined, expected: false },
  { host: '::1', tlsServerName: true, servername: undefined, expected: false },
  { host: 'localhost', tlsServerName: undefined, servername: 'anotherhost', expected: 'anotherhost' },
  { host: 'localhost', tlsServerName: true, servername: 'anotherhost', expected: 'anotherhost' },
  { host: 'localhost', tlsServerName: false, servername: 'anotherhost', expected: 'anotherhost' },
  { host: '127.0.0.1', tlsServerName: undefined, servername: 'anotherhost', expected: 'anotherhost' },
  { host: '127.0.0.1', tlsServerName: 'customhost', servername: 'anotherhost', expected: 'customhost' }
]) {
  test(`Connection.connect should use SNI ${expected} for ${host} with tlsServerName=${tlsServerName} and tls.servername=${servername}`, async t => {
    const { server, port } = await createTLSServer(t)
    const hostPromise = Promise.withResolvers()
    server.on('secureConnection', socket => {
      hostPromise.resolve(socket.servername)
    })

    const connection = new Connection('test-client', {
      tls: { rejectUnauthorized: false, servername },
      tlsServerName
    })
    t.after(() => connection.close())

    await connection.connect(host, port)

    deepStrictEqual(connection.status, ConnectionStatuses.CONNECTED)
    deepStrictEqual(await hostPromise.promise, expected)
  })
}

test('Connection.connect should forward the TLS hostname as the servername when enabled', async t => {
  const { server, port } = await createTLSServer(t)

  const hostPromise = Promise.withResolvers()
  server.on('secureConnection', socket => {
    hostPromise.resolve(socket.servername)
  })

  const connection = new Connection('test-client', {
    tls: {
      rejectUnauthorized: false
    },
    tlsServerName: true
  })
  t.after(() => connection.close())

  await connection.connect('localhost', port)

  deepStrictEqual(connection.status, ConnectionStatuses.CONNECTED)
  deepStrictEqual(connection.host, 'localhost')
  deepStrictEqual(connection.port, port)
  ok(connection.socket instanceof TLSSocket)
  deepStrictEqual(await hostPromise.promise, 'localhost')
})

test('Connection.connect should use a custom TLS servername', async t => {
  const { server, port } = await createTLSServer(t)

  const hostPromise = Promise.withResolvers()
  server.on('secureConnection', socket => {
    hostPromise.resolve(socket.servername)
  })

  const connection = new Connection('test-client', {
    tls: {
      rejectUnauthorized: false
    },
    tlsServerName: 'anotherhost'
  })
  t.after(() => connection.close())

  await connection.connect('localhost', port)

  deepStrictEqual(connection.status, ConnectionStatuses.CONNECTED)
  deepStrictEqual(connection.host, 'localhost')
  deepStrictEqual(connection.port, port)
  ok(connection.socket instanceof TLSSocket)
  deepStrictEqual(await hostPromise.promise, 'anotherhost')
})

test('Connection.connect should support ssl as an alias for tls', async t => {
  const { server, port } = await createTLSServer(t)

  const hostPromise = Promise.withResolvers()
  server.on('secureConnection', socket => {
    hostPromise.resolve(socket.servername)
  })

  const connection = new Connection('test-client', {
    ssl: {
      rejectUnauthorized: false
    },
    tlsServerName: true
  })
  t.after(() => connection.close())

  await connection.connect('localhost', port)

  deepStrictEqual(connection.status, ConnectionStatuses.CONNECTED)
  deepStrictEqual(connection.host, 'localhost')
  deepStrictEqual(connection.port, port)
  ok(connection.socket instanceof TLSSocket)
  deepStrictEqual(await hostPromise.promise, 'localhost')
})

test('Connection.connect should prefer tls over ssl when both are provided', async t => {
  const { server, port } = await createTLSServer(t)

  const hostPromise = Promise.withResolvers()
  server.on('secureConnection', socket => {
    hostPromise.resolve(socket.servername)
  })

  const connection = new Connection('test-client', {
    tls: {
      rejectUnauthorized: false
    },
    ssl: {
      rejectUnauthorized: true // This should be ignored since tls takes precedence
    },
    tlsServerName: true
  })
  t.after(() => connection.close())

  await connection.connect('localhost', port)

  deepStrictEqual(connection.status, ConnectionStatuses.CONNECTED)
  deepStrictEqual(connection.host, 'localhost')
  deepStrictEqual(connection.port, port)
  ok(connection.socket instanceof TLSSocket)
  deepStrictEqual(await hostPromise.promise, 'localhost')
})

test('Connection.send should detect TLS broker when tls is not configured', async t => {
  const { server, port } = await createServer(t)
  const connection = new Connection('test-client', { requestTimeout: 1000 })
  t.after(() => connection.close())

  server.on('connection', socket => {
    socket.on('data', () => {
      socket.write(Buffer.from([0x15, 0x03, 0x03, 0x00, 0x02, 0x02, 0x50]))
    })
  })

  await connection.connect('localhost', port)

  function payloadFn () {
    const writer = Writer.create()
    writer.appendInt32(42)
    return writer
  }

  await rejects(
    () =>
      new Promise<string>((resolve, reject) => {
        connection.send(
          0,
          0,
          payloadFn,
          function () {
            return 'Success'
          },
          false,
          false,
          (err, returnValue) => {
            if (err) {
              reject(err)
            } else {
              resolve(returnValue!)
            }
          }
        )
      }),
    {
      code: UserError.code,
      message: 'Broker requires TLS.'
    }
  )
})

test('Connection.isConnected should return false when connection is not connected', () => {
  const connection = new Connection('test-client')

  // Connection should not be live when not connected
  strictEqual(connection.isConnected(), false)
})

test('Connection.isConnected should return true when connection is connected', async t => {
  const { port } = await createServer(t)
  const connection = new Connection('test-client')
  t.after(() => connection.close())

  // Before connection
  strictEqual(connection.isConnected(), false)

  // Connect to server
  await connection.connect('localhost', port)

  // After connection
  strictEqual(connection.isConnected(), true)
})

test('Connection.isConnected should return false when connection is closed', async t => {
  const { port } = await createServer(t)
  const connection = new Connection('test-client')
  t.after(() => connection.close())

  // Connect to server
  await connection.connect('localhost', port)
  strictEqual(connection.isConnected(), true)

  // Close the connection
  await connection.close()

  // After closing
  strictEqual(connection.isConnected(), false)
})

test('Connection.isConnected should return false when connection is in error state', async t => {
  const connection = new Connection('test-client')
  t.after(() => connection.close())

  // Try to connect to non-existent port
  await rejects(() => connection.connect('localhost', 100) as Promise<unknown>)

  // Connection should not be live after error
  strictEqual(connection.isConnected(), false)
  strictEqual(connection.status, ConnectionStatuses.ERROR)
})

test('Connection.isConnected should return false when connection is connecting', async t => {
  const { port } = await createServer(t)
  const connection = new Connection('test-client')
  t.after(() => connection.close())

  // Start connection but don't wait for it
  const connectPromise = connection.connect('localhost', port)

  // During connection attempt
  if (connection.status === ConnectionStatuses.CONNECTING) {
    strictEqual(connection.isConnected(), false)
  }

  // Complete the connection
  await connectPromise
  strictEqual(connection.isConnected(), true)
})

test('Connection.reauthenticate should trigger reauthentication', async t => {
  const connection = new Connection('test-client', {
    sasl: { mechanism: SASLMechanisms.PLAIN, username: 'admin', password: 'admin' }
  })
  t.after(() => connection.close())

  const saslBroker = parseBroker(kafkaSaslBootstrapServers[0])
  await connection.connect(saslBroker.host, saslBroker.port)

  const initialStatus = connection.status
  strictEqual(initialStatus, ConnectionStatuses.CONNECTED)

  // Call reauthenticate without SASL configuration
  connection.reauthenticate()

  // Status should remain unchanged
  strictEqual(connection.status, ConnectionStatuses.REAUTHENTICATING)

  await once(connection, 'sasl:authentication:extended')
})

test('Connection.ready should resolve during SASL reauthentication', async t => {
  const connection = new Connection('test-client', {
    sasl: { mechanism: SASLMechanisms.PLAIN, username: 'admin', password: 'admin' }
  })
  t.after(() => connection.close())

  const saslBroker = parseBroker(kafkaSaslBootstrapServers[0])
  await connection.connect(saslBroker.host, saslBroker.port)

  const readyPromise = connection.ready()
  connection.reauthenticate()
  strictEqual(connection.status, ConnectionStatuses.REAUTHENTICATING)

  await readyPromise
})

test('Connection should not close for connectionsMaxIdle during SASL authentication', async t => {
  const connection = new Connection('test-client', {
    connectionsMaxIdle: 100,
    sasl: {
      mechanism: SASLMechanisms.PLAIN,
      username: 'admin',
      password: 'admin',
      authenticate (_mechanism, connection, authenticate, usernameProvider, passwordProvider, _tokenProvider, callback) {
        setTimeout(() => {
          saslPlain.authenticate(authenticate, connection, usernameProvider!, passwordProvider!, callback)
        }, 300)
      }
    }
  })
  t.after(() => connection.close())

  const saslBroker = parseBroker(kafkaSaslBootstrapServers[0])
  await connection.connect(saslBroker.host, saslBroker.port)
  strictEqual(connection.status, ConnectionStatuses.CONNECTED)

  await once(connection, 'idle')
})

test('Connection should not close for connectionsMaxIdle during SASL reauthentication', async t => {
  let authentications = 0
  const connection = new Connection('test-client', {
    connectionsMaxIdle: 100,
    sasl: {
      mechanism: SASLMechanisms.PLAIN,
      username: 'admin',
      password: 'admin',
      authenticate (_mechanism, connection, authenticate, usernameProvider, passwordProvider, _tokenProvider, callback) {
        // Delay only the reauthentication, past connectionsMaxIdle
        setTimeout(
          () => {
            saslPlain.authenticate(authenticate, connection, usernameProvider!, passwordProvider!, callback)
          },
          authentications++ === 0 ? 0 : 300
        )
      }
    }
  })
  t.after(() => connection.close())

  const saslBroker = parseBroker(kafkaSaslBootstrapServers[0])
  await connection.connect(saslBroker.host, saslBroker.port)

  const events: string[] = []
  connection.on('sasl:authentication:extended', () => events.push('reauthenticated'))
  connection.on('idle', () => events.push('idle'))

  connection.reauthenticate()
  strictEqual(connection.status, ConnectionStatuses.REAUTHENTICATING)

  await once(connection, 'close')
  deepStrictEqual(events, ['reauthenticated', 'idle'])
})

test('Connection should clear the reauthentication timer when the socket is closed remotely', async t => {
  // The SASL test broker returns a 5000 ms session, so the reauthentication timer is due after 4000 ms
  t.mock.timers.enable({ apis: ['setTimeout'] })
  const connection = new Connection('test-client', {
    sasl: { mechanism: SASLMechanisms.PLAIN, username: 'admin', password: 'admin' }
  })
  t.after(() => connection.close())

  await connection.connect(saslBroker.host, saslBroker.port)

  // Destroying the socket without an error is what a broker-side close looks like: only 'close' is emitted
  const closed = once(connection, 'close')
  connection.socket.destroy()
  await closed

  t.mock.timers.tick(4000)
  strictEqual(connection.status, ConnectionStatuses.CLOSED)
})

test('Connection.reauthenticate should do nothing when SASL is not configured', async t => {
  const { port } = await createServer(t)
  const connection = new Connection('test-client')
  t.after(() => connection.close())

  await connection.connect('localhost', port)

  const initialStatus = connection.status
  strictEqual(initialStatus, ConnectionStatuses.CONNECTED)

  // Call reauthenticate without SASL configuration
  connection.reauthenticate()

  // Status should remain unchanged
  strictEqual(connection.status, ConnectionStatuses.CONNECTED)
})
