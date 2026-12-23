import { deepStrictEqual, ok, rejects, strictEqual, throws } from 'node:assert'
import { randomUUID } from 'node:crypto'
import { once } from 'node:events'
import { readFile } from 'node:fs/promises'
import { createConnection } from 'node:net'
import { test } from 'node:test'
import * as apis from '../../../src/apis/index.ts'
import { type MetadataResponse } from '../../../src/apis/metadata/metadata-v12.ts'
import { createPromisifiedCallback } from '../../../src/apis/callbacks.ts'
import {
  kBootstrapBrokers,
  kApis,
  kConnections,
  kGetApi,
  kGetBootstrapConnection,
  kMetadata,
  kOptions,
  kPerformWithRetry,
  kUpdateLeaders,
  type BaseEvents
} from '../../../src/clients/base/base.ts'
import { defaultBaseOptions } from '../../../src/clients/base/options.ts'
import {
  apiVersionsV1,
  apiVersionsV3,
  metadataV0,
  metadataV1,
  metadataV10,
  metadataV8
} from '../../../src/apis/index.ts'
import {
  AuthenticationError,
  Base,
  baseApisChannel,
  baseMetadataChannel,
  type Callback,
  Connection,
  FetchId,
  MultipleErrors,
  NetworkError,
  ProduceId,
  Reader,
  ResponseError,
  type ResponseParser,
  sleep,
  TimeoutError,
  UnsupportedApiError,
  UserError,
  type Broker,
  type CallbackWithPromise,
  type ClientDiagnosticEvent,
  type ClusterMetadata,
  type KeepAliveOptions,
  type SocketFactory,
  VoteId,
  Writer
} from '../../../src/index.ts'
import {
  createBase,
  createTopic,
  createTracingChannelVerifier,
  kafkaBootstrapServers,
  mockAPI,
  mockConnectionPoolGet,
  mockConnectionPoolGetFirstAvailable,
  mockedErrorMessage,
  mockedOperationId
} from '../../helpers.ts'

test('constructor should properly set getters', () => {
  const base = new Base({ clientId: 'clientId', bootstrapBrokers: ['localhost:9092'], retries: false, strict: true })

  ok(typeof base.instanceId, 'number')
  deepStrictEqual(base.clientId, 'clientId')
  deepStrictEqual(base.closed, false)
  deepStrictEqual(base.type, 'base')
})

test('constructor should parse IPv6 bootstrap broker strings', () => {
  const base = new Base({
    clientId: 'clientId',
    bootstrapBrokers: ['[::1]:9092', '[2001:db8::1]:19092', '::1'],
    retries: false,
    strict: true
  })

  deepStrictEqual(base[kBootstrapBrokers], [
    { host: '::1', port: 9092 },
    { host: '2001:db8::1', port: 19092 },
    { host: '::1', port: 9092 }
  ])
})

test('constructor should preserve defaults when options are explicitly set to undefined', t => {
  const base = createBase(t, {
    timeout: undefined,
    connectTimeout: undefined,
    retries: undefined,
    metadataMaxAge: undefined,
    retryDelay: undefined
  })

  strictEqual(base[kOptions].timeout, defaultBaseOptions.timeout)
  strictEqual(base[kOptions].connectTimeout, defaultBaseOptions.connectTimeout)
  strictEqual(base[kOptions].retries, defaultBaseOptions.retries)
  strictEqual(base[kOptions].metadataMaxAge, defaultBaseOptions.metadataMaxAge)
  strictEqual(base[kOptions].retryDelay, defaultBaseOptions.retryDelay)
})

test('constructor should expose context and forward it to the default pool', () => {
  const context = { scope: 'base' }
  const base = new Base({
    clientId: 'clientId',
    bootstrapBrokers: ['localhost:9092'],
    retries: false,
    strict: true,
    context
  })

  strictEqual(base.context, context)
  strictEqual(base[kConnections].context, context)
})

test('constructor should expose the connections getter', () => {
  const base = new Base({ clientId: 'clientId', bootstrapBrokers: ['localhost:9092'], retries: false, strict: true })

  strictEqual(base.connections, base[kConnections])
})

test('constructor should throw on invalid options when strict mode is enabled', () => {
  // Missing required clientId
  try {
    // @ts-expect-error - Intentionally passing invalid options
    // eslint-disable-next-line no-new
    new Base({
      bootstrapBrokers: ['localhost:9092'],
      strict: true
    })
    throw new Error('Should have thrown for missing clientId')
  } catch (error) {
    strictEqual(error.message.includes('clientId'), true)
  }

  // Missing required bootstrapBrokers
  try {
    // @ts-expect-error - Intentionally passing invalid options
    // eslint-disable-next-line no-new
    new Base({
      clientId: 'test-client',
      strict: true
    })
    throw new Error('Should have thrown for missing bootstrapBrokers')
  } catch (error) {
    strictEqual(error.message.includes('bootstrapBrokers'), true)
  }

  // Invalid timeout type
  try {
    // eslint-disable-next-line no-new
    new Base({
      clientId: 'test-client',
      bootstrapBrokers: ['localhost:9092'],
      // @ts-expect-error - Intentionally passing invalid option type
      timeout: 'not-a-number',
      strict: true
    })
    throw new Error('Should have thrown for invalid timeout type')
  } catch (error) {
    strictEqual(error.message.includes('timeout'), true)
  }

  // Invalid negative timeout value
  try {
    // eslint-disable-next-line no-new
    new Base({
      clientId: 'test-client',
      bootstrapBrokers: ['localhost:9092'],
      timeout: -1, // Negative value
      strict: true
    })
    throw new Error('Should have thrown for negative timeout')
  } catch (error) {
    strictEqual(error.message.includes('timeout'), true)
  }

  // Invalid broker format
  try {
    // eslint-disable-next-line no-new
    new Base({
      clientId: 'test-client',
      // @ts-expect-error - Intentionally passing invalid broker format
      bootstrapBrokers: [123], // Not a string or broker object
      strict: true
    })
    throw new Error('Should have thrown for invalid broker format')
  } catch (error) {
    strictEqual(error.message.includes('bootstrapBrokers'), true)
  }

  // Valid options should not throw
  const client = new Base({
    clientId: 'test-client',
    bootstrapBrokers: ['localhost:9092'],
    timeout: 1000,
    strict: true,
    retries: true
  })

  strictEqual(client instanceof Base, true)
  client.close()
})

test('constructor validates SASL reauthentication options', t => {
  const options = {
    clientId: 'test-client',
    bootstrapBrokers: ['localhost:9092'],
    strict: true,
    sasl: { mechanism: 'PLAIN' as const, username: 'admin', password: 'admin' }
  }

  for (const reauthFraction of [0, -0.1, 1.1]) {
    throws(() => new Base({ ...options, sasl: { ...options.sasl, reauthFraction } }), { code: 'PLT_KFK_USER' })
  }

  throws(() => new Base({ ...options, sasl: { ...options.sasl, reauthLeadTime: -1 } }), {
    code: 'PLT_KFK_USER'
  })
  throws(
    () => new Base({ ...options, sasl: { ...options.sasl, lazyReauthentication: 'yes' as unknown as boolean } }),
    { code: 'PLT_KFK_USER' }
  )

  const client = new Base({
    ...options,
    sasl: { ...options.sasl, reauthFraction: 1, reauthLeadTime: 0, lazyReauthentication: true }
  })
  t.after(() => client.close())
})

test('constructor validates keep-alive and idle connection options', t => {
  const options = {
    clientId: 'test-client',
    bootstrapBrokers: ['localhost:9092'],
    strict: true
  }

  throws(() => new Base({ ...options, keepAlive: true as unknown as KeepAliveOptions }), { code: 'PLT_KFK_USER' })
  throws(() => new Base({ ...options, keepAlive: { initialDelay: 500 } }), { code: 'PLT_KFK_USER' })
  throws(() => new Base({ ...options, keepAlive: { interval: 500 } }), { code: 'PLT_KFK_USER' })
  throws(() => new Base({ ...options, keepAlive: { count: 0 } }), { code: 'PLT_KFK_USER' })
  throws(() => new Base({ ...options, keepAlive: { delay: 1000 } as KeepAliveOptions }), { code: 'PLT_KFK_USER' })
  throws(() => new Base({ ...options, connectionsMaxIdle: -1 }), { code: 'PLT_KFK_USER' })

  new Base({ ...options, keepAlive: {} }).close()
  new Base({ ...options, keepAlive: { initialDelay: 0 } }).close()

  const client = new Base({ ...options, keepAlive: { initialDelay: 1000 }, connectionsMaxIdle: 60000 })
  t.after(() => client.close())
})

test('constructor validates socketFactory', t => {
  const options = {
    clientId: 'test-client',
    bootstrapBrokers: ['localhost:9092'],
    strict: true
  }

  throws(() => new Base({ ...options, socketFactory: 'socket' as unknown as SocketFactory }), { code: 'PLT_KFK_USER' })
  throws(() => new Base({ ...options, socketFactory: 1 as unknown as SocketFactory }), { code: 'PLT_KFK_USER' })

  const client = new Base({ ...options, socketFactory: ({ host, port }) => createConnection({ host, port }) })
  t.after(() => client.close())
})

test('close should properly terminate client', async t => {
  const client = createBase(t)

  // Close the client
  await client.close()

  // Verify the client is closed
  strictEqual(client.closed, true)
})

test('isActive should return true when client is not closed', t => {
  const client = createBase(t)

  // Client should be ready when not closed
  strictEqual(client.isActive(), true)
})

test('isActive should return false when client is closed', async t => {
  const client = createBase(t)

  // Close the client
  await client.close()

  // Client should not be ready when closed
  strictEqual(client.isActive(), false)
})

test('isConnected should return false when client is closed', async t => {
  const client = createBase(t)

  // Close the client
  await client.close()

  // Client should not be live when closed
  strictEqual(client.isConnected(), false)
})

test('isConnected should delegate to connection pool when client is not closed', t => {
  const client = createBase(t)

  let isConnectedCalled = false
  client[kConnections].isConnected = function () {
    isConnectedCalled = true
    return true
  }

  const result = client.isConnected()

  strictEqual(isConnectedCalled, true)
  strictEqual(result, true)
})

test('listApis should return a list of available APIs', async t => {
  const client = createBase(t)

  const apis = await client.listApis()

  const produceApi = apis.find(api => api.name === 'Produce')!
  deepStrictEqual(produceApi.name, 'Produce')
  deepStrictEqual(produceApi.minVersion, 0)
  ok(produceApi.maxVersion > 0)
})

test('listApis should bootstrap with the ApiVersions v3 payload', async t => {
  const client = createBase(t)
  const connection = {
    send <ReturnType>(
      apiKey: number,
      apiVersion: number,
      payload: () => Writer,
      _responseParser: ResponseParser<ReturnType>,
      requestTaggedFields: boolean,
      responseTaggedFields: boolean,
      callback: Callback<ReturnType>
    ): void {
      strictEqual(apiKey, apiVersionsV3.api.key)
      strictEqual(apiVersion, apiVersionsV3.api.version)
      strictEqual(payload().length > 0, true)
      strictEqual(requestTaggedFields, true)
      strictEqual(responseTaggedFields, false)
      callback(null, {
        errorCode: 0,
        apiKeys: [{ apiKey: 0, name: 'Produce', minVersion: 0, maxVersion: 9 }],
        throttleTimeMs: 0
      } as ReturnType)
    }
  } as unknown as Connection

  client[kGetBootstrapConnection] = callback => callback(null, connection)

  const apis = await client.listApis()
  deepStrictEqual(apis, [{ apiKey: 0, name: 'Produce', minVersion: 0, maxVersion: 9 }])
})

test('listApis should send the actual ApiVersions v3 bytes', async t => {
  const client = createBase(t)
  let calls = 0
  const connection = {
    send <ReturnType>(
      apiKey: number,
      apiVersion: number,
      payload: () => Writer,
      _parser: ResponseParser<ReturnType>,
      _requestTags: boolean,
      _responseTags: boolean,
      callback: Callback<ReturnType>
    ): void {
      calls++
      strictEqual(apiKey, apiVersionsV3.api.key)
      strictEqual(apiVersion, apiVersionsV3.api.version)
      strictEqual(payload().buffer.toString('hex').length > 0, true)
      strictEqual(_requestTags, true)
      callback(null, { errorCode: 0, apiKeys: [], throttleTimeMs: 0 } as ReturnType)
    }
  } as unknown as Connection

  client[kGetBootstrapConnection] = callback => callback(null, connection)
  deepStrictEqual(await client.listApis(), [])
  strictEqual(calls, 1)
})

test('listApis should downgrade to ApiVersions v1 when v3 is unsupported', async t => {
  const client = createBase(t)
  let calls = 0
  const connection = {
    send <ReturnType>(
      apiKey: number,
      apiVersion: number,
      payload: () => Writer,
      _parser: ResponseParser<ReturnType>,
      _requestTags: boolean,
      _responseTags: boolean,
      callback: Callback<ReturnType>
    ): void {
      calls++
      strictEqual(apiKey, apiVersionsV3.api.key)

      if (apiVersion === apiVersionsV3.api.version) {
        callback(new ResponseError(18, 3, { '/': [35, null] }, { errorCode: 35 }), undefined)
        return
      }

      strictEqual(apiVersion, apiVersionsV1.api.version)
      strictEqual(payload().length, 0)
      callback(null, { errorCode: 0, apiKeys: [], throttleTimeMs: 0 } as ReturnType)
    }
  } as unknown as Connection

  client[kGetBootstrapConnection] = callback => callback(null, connection)

  deepStrictEqual(await client.listApis(), [])
  deepStrictEqual(await client.listApis(), [])
  strictEqual(calls, 3)
})

test('listApis should support diagnostic channels', async t => {
  const client = createBase(t)

  const verifyTracingChannel = createTracingChannelVerifier(baseApisChannel, 'client', {
    start (context: ClientDiagnosticEvent) {
      deepStrictEqual(context, { client, operation: 'listApis', operationId: mockedOperationId })
    },
    error (context: ClientDiagnosticEvent) {
      ok(typeof context === 'undefined')
    }
  })

  // Fetch metadata for the cluster
  const metadataPromise = client.listApis()

  await metadataPromise
  verifyTracingChannel()
})

test('listApis should support both callback and promise API', (t, done) => {
  const client = createBase(t)

  // Use callback API
  client.listApis((err, apis) => {
    strictEqual(err, null)
    ok(Array.isArray(apis))

    client
      .close()
      .then(() => done())
      .catch(done)
  })
})

test('listApis should handle errors from Connection.getFirstAvailable', async t => {
  const client = createBase(t)

  mockConnectionPoolGetFirstAvailable(client[kConnections])

  // Attempt to find coordinator with the mocked connection
  try {
    await client.listApis()
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes(mockedErrorMessage), true)
  }
})

test('listApis should handle errors from the API (apiVersions)', async t => {
  const client = createBase(t)

  mockAPI(client[kConnections], apiVersionsV1.api.key)

  // Attempt to commit with mocked error
  try {
    await client.listApis()
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, mockedErrorMessage)
  }
})

test('metadata should fetch cluster metadata', async t => {
  const client = createBase(t)

  // Fetch metadata for the cluster
  const metadata = await client.metadata({ topics: [] })

  // Basic validation of metadata structure
  strictEqual(typeof metadata.id, 'string')
  strictEqual(metadata.brokers instanceof Map, true)
  strictEqual(metadata.topics instanceof Map, true)
  strictEqual(typeof metadata.lastUpdate, 'number')

  // Verify that brokers contains at least one broker
  strictEqual(metadata.brokers.size > 0, true)

  // Verify first broker structure
  const firstBrokerId = metadata.brokers.keys().next().value!
  const firstBroker = metadata.brokers.get(firstBrokerId)!
  strictEqual(typeof firstBroker.host, 'string')
  strictEqual(typeof firstBroker.port, 'number')
})

test('metadata should support disabling its retry loop', async t => {
  const client = createBase(t, { retries: 3, retryDelay: 0 })
  let attempts = 0

  mockConnectionPoolGetFirstAvailable(
    client[kConnections],
    () => true,
    undefined,
    undefined,
    (_original, _brokers, callback) => {
      attempts++
      callback(new NetworkError('Connection closed'))
      return true
    }
  )

  await rejects(
    new Promise<void>((resolve, reject) => {
      client[kMetadata]({ topics: [], retries: 0 }, error => {
        if (error) {
          reject(error)
          return
        }

        resolve()
      })
    })
  )
  strictEqual(attempts, 1)
})

test('metadata should fetch topic metadata', async t => {
  const client = createBase(t)

  // Create a unique test topic name
  const testTopic = `test-topic-${randomUUID()}`

  // Fetch metadata with autocreate
  const metadata = await client.metadata({
    topics: [testTopic],
    autocreateTopics: true
  })

  // Verify the topic was created and metadata contains information about it
  strictEqual(metadata.topics.has(testTopic), true)

  // Check topic metadata structure
  const topicMetadata = metadata.topics.get(testTopic)!
  strictEqual(typeof topicMetadata.id, 'string')
  strictEqual(Array.isArray(topicMetadata.partitions), true)
  strictEqual(typeof topicMetadata.partitionsCount, 'number')
  strictEqual(topicMetadata.partitionsCount > 0, true)

  // Verify partition structure
  const firstPartition = topicMetadata.partitions[0]
  strictEqual(typeof firstPartition.leader, 'number')
  strictEqual(typeof firstPartition.leaderEpoch, 'number')
  strictEqual(Array.isArray(firstPartition.replicas), true)
})

test('metadata should normalize IDs for negotiated legacy codecs only', async t => {
  const topicId = randomUUID()
  for (const { api, version, expectedId } of [
    { api: metadataV0.api, version: 0, expectedId: 'legacy-topic' },
    { api: metadataV8.api, version: 8, expectedId: 'legacy-topic' },
    { api: metadataV10.api, version: 10, expectedId: topicId }
  ]) {
    await t.test(`Metadata v${version}`, async t => {
      const client = createBase(t)
      const connection = {
        send (
          apiKey: number,
          apiVersion: number,
          _payload: () => Writer,
          _responseParser: ResponseParser<unknown>,
          _requestTags: boolean,
          _responseTags: boolean,
          callback: Callback<unknown>
        ): void {
          strictEqual(apiKey, api.key)
          strictEqual(apiVersion, version)
          callback(null, {
            clusterId: 'cluster',
            controllerId: 1,
            brokers: [{ nodeId: 1, host: 'localhost', port: 9092, rack: null }],
            topics: [{ name: 'legacy-topic', topicId, isInternal: false, partitions: [] }]
          })
        }
      } as unknown as Connection

      client[kApis] = [{ apiKey: api.key, name: 'Metadata', minVersion: version, maxVersion: version }]
      client[kGetBootstrapConnection] = callback => callback(null, connection)

      strictEqual((await client.metadata({ topics: ['legacy-topic'] })).topics.get('legacy-topic')!.id, expectedId)
    })
  }
})

test('metadata parses legacy response bytes into the base metadata shape', async t => {
  for (const { api, version } of [
    { api: metadataV0.api, version: 0 },
    { api: metadataV1.api, version: 1 }
  ]) {
    await t.test(`Metadata v${version}`, async t => {
      const client = createBase(t)
      const responseBytes = Writer.create().appendArray(
        [{ nodeId: 1, host: 'localhost', port: 9092 }],
        (writer, broker) => {
          writer.appendInt32(broker.nodeId).appendString(broker.host, false).appendInt32(broker.port)
          if (version === 1) {
            writer.appendString(null, false)
          }
        },
        false,
        false
      )

      if (version === 1) {
        responseBytes.appendInt32(1)
      }

      responseBytes.appendArray(
        [{ name: 'legacy-topic' }],
        (writer, topic) => {
          writer.appendInt16(0).appendString(topic.name, false)
          if (version === 1) {
            writer.appendBoolean(false)
          }
          writer.appendArray([], () => {}, false, false)
        },
        false,
        false
      )

      const connection = {
        send (
          apiKey: number,
          apiVersion: number,
          _payload: () => Writer,
          responseParser: ResponseParser<unknown>,
          _requestTags: boolean,
          _responseTags: boolean,
          callback: Callback<unknown>
        ): void {
          strictEqual(apiKey, api.key)
          strictEqual(apiVersion, version)
          callback(null, responseParser(1, apiKey, apiVersion, Reader.from(responseBytes.buffer)))
        }
      } as unknown as Connection

      client[kApis] = [{ apiKey: api.key, name: 'Metadata', minVersion: version, maxVersion: version }]
      client[kGetBootstrapConnection] = callback => callback(null, connection)

      const metadata = await client.metadata({ topics: ['legacy-topic'] })
      strictEqual(metadata.id, null)
      strictEqual(metadata.controllerId, version === 0 ? -1 : 1)
      deepStrictEqual(metadata.brokers, new Map([[1, { host: 'localhost', port: 9092, rack: null }]]))
      strictEqual(metadata.topics.get('legacy-topic')!.id, 'legacy-topic')
    })
  }
})

test('metadata should cache metadata according to metadataMaxAge', async t => {
  const client = createBase(t, {
    metadataMaxAge: 1000 // 1 second
  })

  // Create a unique test topic
  const testTopic = `test-topic-${randomUUID()}`

  // First metadata request should fetch from broker
  const metadata1 = await client.metadata({
    topics: [testTopic],
    autocreateTopics: true
  })

  // Record the last update timestamp
  const lastUpdate1 = metadata1.lastUpdate

  // Second immediate request should use cache
  const metadata2 = await client.metadata({
    topics: [testTopic]
  })

  // The timestamps should be the same if cache was used
  strictEqual(metadata2.lastUpdate, lastUpdate1)

  // Wait for cache to expire
  await sleep(1100)

  // Third request after delay should fetch from broker again
  const metadata3 = await client.metadata({
    topics: [testTopic]
  })

  // The timestamp should be updated
  strictEqual(metadata3.lastUpdate > lastUpdate1, true)
})

test('metadata should only fetch missing topics if requested to', async t => {
  const client = createBase(t, {
    metadataMaxAge: 2000 // 2 second
  })

  // Keep topic creation outside the cache lifetime being measured.
  const testTopic1 = await createTopic(t, true)
  const testTopic2 = await createTopic(t, true)

  // First metadata request should fetch from broker
  const metadata1 = await client.metadata({
    topics: [testTopic1],
    autocreateTopics: true
  })

  // Record the last update timestamp
  const lastUpdate1 = metadata1.lastUpdate

  // Second immediate request should use cache
  const metadata2 = await client.metadata({
    topics: [testTopic1]
  })

  // The timestamps should be the same if cache was used
  strictEqual(metadata2.lastUpdate, lastUpdate1)

  // Make the two updates distinguishable even on a fast broker.
  await sleep(1)

  // Third request for a different topic should fetch from broker
  const metadata3 = await client.metadata({
    topics: [testTopic2],
    autocreateTopics: true
  })

  const lastUpdate2 = metadata3.lastUpdate

  strictEqual(metadata3.lastUpdate, lastUpdate2)
  ok(metadata3.lastUpdate > lastUpdate1)

  // Fourth request for the first topic should still use cache
  const metadata4 = await client.metadata({
    topics: [testTopic1, testTopic2]
  })

  strictEqual(metadata4.lastUpdate, lastUpdate2)
  strictEqual(metadata4.topics.get(testTopic1)!.lastUpdate, lastUpdate1)
  strictEqual(metadata4.topics.get(testTopic2)!.lastUpdate, lastUpdate2)

  // Wait for cache to expire
  await sleep(2500)

  // Third request after delay should fetch from broker again
  const metadata5 = await client.metadata({
    topics: [testTopic1, testTopic2]
  })

  // The timestamp should be updated
  strictEqual(metadata5.lastUpdate > lastUpdate2, true)
})

test('metadata should support force update option', async t => {
  const client = createBase(t, {
    metadataMaxAge: 60000 // 1 minute
  })

  const testTopic = await createTopic(t, true)

  // First metadata request
  const metadata1 = await client.metadata({
    topics: [testTopic],
    autocreateTopics: true
  })

  // Record the last update timestamp
  const lastUpdate1 = metadata1.lastUpdate

  // Wait some time to avoid receiving the same timestamp
  await sleep(500)

  // Force update
  const metadata2 = await client.metadata({
    topics: [testTopic],
    forceUpdate: true
  })

  // The timestamp should be updated despite cache not being expired
  strictEqual(metadata2.lastUpdate > lastUpdate1, true)
})

test('metadata should support diagnostic channels', async t => {
  const client = createBase(t)

  const verifyTracingChannel = createTracingChannelVerifier(baseMetadataChannel, 'client', {
    start (context: ClientDiagnosticEvent) {
      deepStrictEqual(context, { client, operation: 'metadata', operationId: mockedOperationId })
    },
    error (context: ClientDiagnosticEvent) {
      ok(typeof context === 'undefined')
    }
  })

  // Fetch metadata for the cluster
  const metadataPromise = client.metadata({ topics: [] })

  await metadataPromise
  verifyTracingChannel()
})

test('metadata should support both callback and promise API', (t, done) => {
  const client = createBase(t)

  // Create a unique test topic
  const testTopic = `test-topic-${randomUUID()}`

  // Use callback API
  client.metadata({ topics: [testTopic], autocreateTopics: true }, (err, metadata) => {
    strictEqual(err, null)
    strictEqual(metadata!.topics.has(testTopic), true)

    client
      .close()
      .then(() => done())
      .catch(done)
  })
})

test('metadata should emit events', async t => {
  const client = createBase(t)

  // Create a promise that resolves when metadata event is emitted
  const metadataPromise = new Promise<ClusterMetadata>(resolve => {
    client.on('client:metadata', resolve)
  })

  // Trigger metadata fetch
  client.metadata({ topics: [] })

  // Wait for the event
  const metadata = await metadataPromise

  // Verify metadata structure
  strictEqual(typeof metadata.id, 'string')
  strictEqual(metadata.brokers instanceof Map, true)
  strictEqual(metadata.topics instanceof Map, true)
})

test('metadata should return validation error in strict mode', async t => {
  const client = createBase(t, {
    strict: true
  })

  // Test with invalid topics type
  try {
    // @ts-expect-error - Intentionally passing invalid topics type
    await client.metadata({ topics: 'not-an-array' })

    // Should not reach here
    throw new Error('Expected metadata to fail with validation error')
  } catch (error) {
    strictEqual(error instanceof Error, true)
    strictEqual(error.message, '/options/topics must be array.')
  }

  // Test with invalid additional property
  try {
    // @ts-expect-error - Intentionally passing invalid property
    await client.metadata({ topics: [], invalidProperty: true })

    // Should not reach here
    throw new Error('Expected metadata to fail with validation error')
  } catch (error) {
    strictEqual(error instanceof Error, true)
    strictEqual(error.message, '/options must NOT have additional properties.')
  }

  // Valid options should still work
  const metadata = await client.metadata({ topics: [] })
  strictEqual(typeof metadata.id, 'string')
})

test('metadata should handle connection failures to non-existent broker', async t => {
  // Create a client with a non-existent broker
  const client = createBase(t, {
    bootstrapBrokers: [{ host: '192.0.2.1', port: 9092 }], // RFC 5737 reserved IP for documentation - guaranteed to not exist
    connectTimeout: 1000, // 1 second timeout
    retries: 2 // Minimal retries to make test faster
  })

  // Expect the metadata call to fail with a network error
  try {
    await client.metadata({ topics: [] })

    // If we get here, the call unexpectedly succeeded
    throw new Error('Expected metadata call to fail with connection error')
  } catch (error) {
    // Should be a MultipleErrors or AggregateError instance since we use performWithRetry
    strictEqual(['MultipleErrors', 'AggregateError'].includes(error.name), true)

    // Timeout errors are retryable, so all 3 attempts are exhausted before giving up
    strictEqual(error.message, 'metadata failed 3 times.')

    // Should contain one nested error per attempt
    strictEqual(Array.isArray(error.errors), true)
    strictEqual(error.errors.length, 3)

    // Each attempt's error wraps the underlying TimeoutError from getFirstAvailable
    for (const attempt of error.errors) {
      strictEqual(attempt instanceof MultipleErrors, true)
      strictEqual(attempt.message, 'Cannot connect to any broker.')
      strictEqual(attempt.errors[0] instanceof TimeoutError, true)
      strictEqual(attempt.errors[0].message, 'Connection to 192.0.2.1:9092 timed out.')
    }
  }
})

test('connectToBrokers should connect to all brokers by default', async t => {
  const otherClient = createBase(t)
  const metadata = await otherClient.metadata({ topics: [] })

  const client = createBase(t)
  const connections = await client.connectToBrokers()

  for (const [nodeId, nodeInfo] of metadata.brokers) {
    const connection = connections.get(nodeId)

    ok(connection instanceof Connection)
    strictEqual(connection.host, nodeInfo.host)
    strictEqual(connection.port, nodeInfo.port)
  }
})

test('connectToBrokers should connect to only select brokers and ignore invalid brokers', async t => {
  const otherClient = createBase(t)
  const metadata = await otherClient.metadata({ topics: [] })
  const firstBroker = metadata.brokers.keys().next().value!

  const client = createBase(t)
  const connections = await client.connectToBrokers([firstBroker, Math.random()])

  deepStrictEqual(Array.from(connections.keys()), [firstBroker])
})

test('connectToBrokers should handle errors from Connection.getFirstAvailable', async t => {
  const client = createBase(t)

  mockConnectionPoolGetFirstAvailable(client[kConnections])

  // Attempt to find coordinator with the mocked connection
  try {
    await client.connectToBrokers()
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes(mockedErrorMessage), true)
  }
})

test('connectToBrokers should handle errors from Connection.get', async t => {
  const client = createBase(t)

  mockConnectionPoolGet(client[kConnections], 3)

  // Attempt to find coordinator with the mocked connection
  try {
    await client.connectToBrokers()
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.errors[0].message.includes(mockedErrorMessage), true)
  }
})

test('listApis should handle errors from Connection.getFirstAvailable', async t => {
  const client = createBase(t)

  mockConnectionPoolGetFirstAvailable(client[kConnections], 2)

  // Attempt to find coordinator with the mocked connection
  try {
    await client.metadata({ topics: [] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message.includes(mockedErrorMessage), true)
  }
})

test('emitWithDebug should emit events directly when section is null', t => {
  const client = createBase(t)

  // Create a flag to check if event was emitted
  let eventEmitted = false
  const testPayload = { test: 'data' }

  // Listen for the raw event (without section prefix)
  client.on('test-event', payload => {
    eventEmitted = true
    deepStrictEqual(payload, testPayload)
  })

  // Emit event with null section
  const result = client.emitWithDebug(null, 'test-event', testPayload)

  // Verify the event was emitted correctly
  strictEqual(eventEmitted, true)
  strictEqual(result, true)
})

test('emitWithDebug should emit events with section prefix when section is provided', t => {
  const client = createBase(t)

  // Create a flag to check if event was emitted
  let eventEmitted = false
  const testPayload = { test: 'data' }

  // Listen for the prefixed event
  client.on('test-section:test-event', payload => {
    eventEmitted = true
    deepStrictEqual(payload, testPayload)
  })

  // Event without prefix should not be triggered
  client.on('test-event', () => {
    throw new Error('Wrong event emitted')
  })

  // Emit event with a section
  const result = client.emitWithDebug('test-section', 'test-event', testPayload)

  // Verify the event was emitted correctly
  strictEqual(eventEmitted, true)
  strictEqual(result, true)
})

test('operations can be aborted without a retry', async t => {
  // Create a client with a non-existent broker
  const client = createBase(t, {
    bootstrapBrokers: ['192.0.2.1'], // RFC 5737 reserved IP for documentation - guaranteed to not exist
    connectTimeout: 1000, // 1 second timeout
    retries: 0
  })

  // Expect the metadata call to fail with a network error
  try {
    await client.metadata({ topics: [] })

    // If we get here, the call unexpectedly succeeded
    throw new Error('Expected metadata call to fail with connection error')
  } catch (error) {
    strictEqual(error.message, mockedErrorMessage)
  }
})

test('kGetApi should fail when the client does not support an API', (t, done) => {
  const client = createBase(t)

  client[kGetApi]('foo', (error, api) => {
    ok(typeof api === 'undefined')
    strictEqual(error instanceof UnsupportedApiError, true)
    strictEqual(error!.message, 'API foo is not supported.')

    done()
  })
})

test('kGetApi should fail on unsupported API version', (t, done) => {
  const client = createBase(t)
  client[kApis] = [{ apiKey: ProduceId, name: 'Produce', minVersion: 30, maxVersion: 40 }]

  client[kGetApi]('Produce', (error, api) => {
    ok(typeof api === 'undefined')
    strictEqual(error instanceof UnsupportedApiError, true)
    strictEqual((error as UnsupportedApiError).message, 'No usable implementation found for API Produce.')
    deepStrictEqual((error as UnsupportedApiError).broker, { minVersion: 30, maxVersion: 40 })

    done()
  })
})

test('kGetApi should cap the broker maximum to the local maximum', (t, done) => {
  const client = createBase(t)
  client[kApis] = [{ apiKey: FetchId, name: 'Fetch', minVersion: 0, maxVersion: 32767 }]

  client[kGetApi]('Fetch', (error, api) => {
    strictEqual(error, null)
    strictEqual(api!.version, 17)
    done()
  })
})

test('kGetApi should reject broker versions below the local minimum and APIs without codecs', t => {
  const client = createBase(t)
  client[kApis] = [
    { apiKey: FetchId, name: 'Fetch', minVersion: 0, maxVersion: 3 },
    { apiKey: VoteId, name: 'Vote', minVersion: 0, maxVersion: 2 }
  ]

  for (const { name, minVersion, maxVersion } of client[kApis]) {
    client[kGetApi](name, (error, api) => {
      strictEqual(api, undefined)
      strictEqual((error as UnsupportedApiError).code, 'PLT_KFK_UNSUPPORTED_API')
      if (name === 'Fetch') {
        deepStrictEqual((error as UnsupportedApiError).broker, { minVersion, maxVersion })
      } else {
        strictEqual(error!.message, `API ${name} is not supported.`)
      }
    })
  }
})

test('every API version advertised in apis-status is exported and selectable', async t => {
  const status = await readFile(new URL('../../../docs/internals/apis-status.md', import.meta.url), 'utf8')
  const advertised = Array.from(
    status.matchAll(/^\|\s*(?:[A-Za-z]+\s*\|\s*)?([A-Za-z]+)\s*\|\s*\d+\s*\|\s*(\d+)(?:-(\d+))?\s*\|$/gm)
  )

  for (const [, name, minVersion, maxVersion] of advertised) {
    const client = createBase(t)
    const min = Number(minVersion)
    const max = Number(maxVersion ?? minVersion)

    for (let version = min; version <= max; version++) {
      const exportName = `${name.slice(0, 1).toLowerCase()}${name.slice(1)}V${version}` as keyof typeof apis
      const candidate = apis[exportName] as unknown as { api?: { version: number } }
      ok(candidate?.api, `Missing ${exportName} from the API barrel.`)
      strictEqual(candidate.api.version, version)

      client[kApis] = [{ apiKey: 0, name, minVersion: version, maxVersion: version }]
      await new Promise<void>((resolve, reject) => {
        client[kGetApi](name, (error, api) => {
          if (error) {
            reject(error)
            return
          }

          strictEqual(api!.version, version)
          resolve()
        })
      })
    }
  }
})

test('kPerformWithRetry should not leak timers', async t => {
  const client = createBase(t, { retries: 1, retryDelay: 10000 })
  const promise = client.metadata({ topics: [`test-topic-${randomUUID()}`] }).catch(e => e)

  // Wait for the first request to fail
  await once(client, 'client:performWithRetry:retry')
  // Forcefully close the client to ensure all operations are aborted
  await client.close()

  // If the timeout was already resolved, the test runner would complain
  const error = await promise

  // UserError is thrown for unknown topics
  ok(error instanceof UserError)
})

test('kPerformWithRetry should accept a custom function', async t => {
  const client = createBase(t, {
    retries: 2,
    retryDelay: (_c, _o, attempt, _r, _e) => {
      return attempt * 1000
    }
  })

  const promise = client.metadata({ topics: [`test-topic-${randomUUID()}`] }).catch(e => e)

  // Wait for the first two attempts to fail
  const failedPromise = once(client, 'client:performWithRetry:failed')
  const [, , , first] = await once(client, 'client:performWithRetry:retry')
  const [, , , second] = await once(client, 'client:performWithRetry:retry')

  // If the timeout was already resolved, the test runner would complain
  await promise
  await failedPromise

  // Forcefully close the client to ensure all operations are aborted
  await client.close()

  deepStrictEqual(first, 1000)
  deepStrictEqual(second, 2000)
})

test('kPerformWithRetry should report the broker only from the direct error', async t => {
  const client = createBase(t, { retries: 3, retryDelay: 0 })
  const first = { host: 'broker-a', port: 9092 }
  const second = { host: 'broker-b', port: 9093 }
  const networkError = new NetworkError('Connection closed.', { broker: { ...first, rack: 'rack-a' } })
  const responseError = new ResponseError(18, 1, { '/': [7, null] }, {}, { broker: second })
  const aggregateError = new MultipleErrors('Cannot connect to any broker.', [networkError, responseError])
  const errors = [networkError, responseError, aggregateError, new Error('Operation failed.')]
  const callback = createPromisifiedCallback<void>()
  const retries: Parameters<BaseEvents['client:performWithRetry:retry']>[] = []

  client.on('client:performWithRetry:retry', (...args) => retries.push(args))
  const failed = once(client, 'client:performWithRetry:failed')
  const result = client[kPerformWithRetry]('testOperation', (done, attempt) => done(errors[attempt]), callback)

  await rejects(result!, MultipleErrors)
  deepStrictEqual(retries, [
    ['testOperation', 0, 3, 0, first],
    ['testOperation', 1, 3, 0, second],
    ['testOperation', 2, 3, 0]
  ])
  deepStrictEqual(await failed, ['testOperation', 3, errors])
})

test('kPerformWithRetry should route synchronous exceptions thrown on retry to callback', async t => {
  const client = createBase(t, { retries: 1, retryDelay: 0 })
  const callback = createPromisifiedCallback<string>()
  let attempts = 0

  const result = client[kPerformWithRetry]<string>(
    'testOperation',
    retryCallback => {
      attempts++
      if (attempts === 1) {
        retryCallback(new Error('first attempt failed'))
        return
      }
      throw new Error('synchronous throw on retry')
    },
    callback,
    0,
    []
  )

  const error = await (result as Promise<string>).catch(e => e)
  strictEqual(attempts, 2)
  strictEqual(error instanceof MultipleErrors, true)
  strictEqual(error.errors.at(-1).message, 'synchronous throw on retry')
})

test('kPerformWithRetry stops on non-retriable connection causes', async t => {
  const client = createBase(t, { retries: 2, retryDelay: 0 })
  const saslResponse = new ResponseError(36, 2, { error: [58, 'Access denied'] }, {})
  const causes = [
    new AuthenticationError('SASL authentication failed.', { cause: saslResponse }),
    saslResponse,
    new AuthenticationError('Unsupported SASL mechanism.'),
    new UserError('TLS handshake failed.'),
    new UserError('Invalid configuration.'),
    Object.assign(new Error('Invalid user credentials.'), { canRetry: false })
  ]

  for (const cause of causes) {
    const error = new NetworkError('Connection failed.', { cause })
    const callback = createPromisifiedCallback<string>()
    let attempts = 0
    const result = client[kPerformWithRetry]<string>(
      'metadata',
      retryCallback => {
        attempts++
        retryCallback(error)
      },
      callback
    )

    strictEqual(await (result as Promise<string>).catch(e => e), error)
    strictEqual(attempts, 1)
  }
})

test('kPerformWithRetry retries transient connection causes', async t => {
  const client = createBase(t, { retries: 2, retryDelay: 0 })
  const callback = createPromisifiedCallback<string>()
  let attempts = 0
  const result = client[kPerformWithRetry]<string>(
    'metadata',
    retryCallback => {
      attempts++
      retryCallback(new NetworkError('Connection failed.', { cause: new Error('ECONNRESET') }))
    },
    callback
  )

  const error = await (result as Promise<string>).catch(e => e)
  strictEqual(attempts, 3)
  strictEqual(error instanceof MultipleErrors, true)
  strictEqual(error.errors.length, 3)
})

test('kPerformWithRetry should clear retry errors after eventual success', async t => {
  const client = createBase(t, { retries: 3, retryDelay: 0 })
  const errors: Error[] = []
  const callback = createPromisifiedCallback<string>()
  let attempts = 0

  const result = await client[kPerformWithRetry]<string>(
    'testOperation',
    retryCallback => {
      attempts++

      if (attempts < 3) {
        retryCallback(new Error(`failed ${attempts}`))
        return
      }

      retryCallback(null, 'ok')
    },
    callback,
    0,
    errors
  )

  strictEqual(result, 'ok')
  strictEqual(attempts, 3)
  deepStrictEqual(errors, [])

  await client.close()
})

test('kPerformWithRetry should keep the first and the most recent errors on long retry runs', async t => {
  const client = createBase(t, { retries: 20, retryDelay: 0 })
  const callback = createPromisifiedCallback<string>()
  let attempts = 0

  const result = client[kPerformWithRetry]<string>(
    'testOperation',
    retryCallback => {
      attempts++
      retryCallback(new Error(`failed ${attempts}`))
    },
    callback,
    0,
    []
  )

  const error = await (result as Promise<string>).catch(e => e)
  strictEqual(attempts, 21)
  strictEqual(error instanceof MultipleErrors, true)
  strictEqual(error.message, 'testOperation failed 21 times.')
  deepStrictEqual(
    error.errors.map((e: Error) => e.message),
    [
      'failed 1',
      'failed 13',
      'failed 14',
      'failed 15',
      'failed 16',
      'failed 17',
      'failed 18',
      'failed 19',
      'failed 20',
      'failed 21'
    ]
  )
})

test('kPerformWithRetry should respect the maxRetryErrors option', async t => {
  const client = createBase(t, { retries: 5, retryDelay: 0, maxRetryErrors: 3 })
  const callback = createPromisifiedCallback<string>()
  let attempts = 0

  const result = client[kPerformWithRetry]<string>(
    'testOperation',
    retryCallback => {
      attempts++
      retryCallback(new Error(`failed ${attempts}`))
    },
    callback,
    0,
    []
  )

  const error = await (result as Promise<string>).catch(e => e)
  strictEqual(attempts, 6)
  deepStrictEqual(
    error.errors.map((e: Error) => e.message),
    ['failed 1', 'failed 5', 'failed 6']
  )
})

test('kPerformWithRetry should keep only the most recent error when maxRetryErrors is 1', async t => {
  const client = createBase(t, { retries: 3, retryDelay: 0, maxRetryErrors: 1 })
  const callback = createPromisifiedCallback<string>()
  let attempts = 0

  const result = client[kPerformWithRetry]<string>(
    'testOperation',
    retryCallback => {
      attempts++
      retryCallback(new Error(`failed ${attempts}`))
    },
    callback,
    0,
    []
  )

  const error = await (result as Promise<string>).catch(e => e)
  strictEqual(attempts, 4)
  deepStrictEqual(
    error.errors.map((e: Error) => e.message),
    ['failed 4']
  )
})

test('metadata should support overriding maxRetryErrors', async t => {
  const client = createBase(t, { retries: 3, retryDelay: 0 })
  let attempts = 0

  mockConnectionPoolGetFirstAvailable(
    client[kConnections],
    () => true,
    undefined,
    undefined,
    (_original, _brokers, callback) => {
      attempts++
      callback(new NetworkError(`Connection closed ${attempts}`))
      return true
    }
  )

  const error = await new Promise<MultipleErrors>((resolve, reject) => {
    client[kMetadata]({ topics: [], maxRetryErrors: 2 }, error => {
      if (error) {
        resolve(error as MultipleErrors)
        return
      }

      reject(new Error('Expected metadata to fail'))
    })
  })

  strictEqual(attempts, 4)
  deepStrictEqual(
    error.errors.map((e: Error) => e.message),
    ['Connection closed 1', 'Connection closed 4']
  )
})

test('maxRetryErrors should be validated in strict mode', async t => {
  throws(
    () =>
      new Base({ clientId: 'test-client', bootstrapBrokers: ['localhost:9092'], maxRetryErrors: 0, strict: true }),
    { message: '/options/maxRetryErrors must be >= 1.' }
  )

  const client = createBase(t, { strict: true })
  await rejects(client.metadata({ topics: [], maxRetryErrors: 0 }), {
    message: '/options/maxRetryErrors must be >= 1.'
  })
})

test('initialization should not fail when maxInflights is specifically set to undefined', async t => {
  const client = createBase(t, { maxInflights: undefined })

  // Create a promise that resolves when metadata event is emitted
  const metadataPromise = new Promise<ClusterMetadata>(resolve => {
    client.on('client:metadata', resolve)
  })

  // Trigger metadata fetch
  client.metadata({ topics: [] })

  // Wait for the event
  const metadata = await metadataPromise

  // Verify metadata structure
  strictEqual(typeof metadata.id, 'string')
  strictEqual(metadata.brokers instanceof Map, true)
  strictEqual(metadata.topics instanceof Map, true)
})

test('metadata should fall back to discovered brokers when bootstrap broker is unreachable', async t => {
  // Tests assume a single bootstrap broker; if kafkaBootstrapServers is extended the test is invalidated
  strictEqual(kafkaBootstrapServers.length, 1, 'test assumes a single bootstrap broker')
  const [bootstrapHost, bootstrapPortStr] = kafkaBootstrapServers[0].split(':')
  const bootstrapPort = Number(bootstrapPortStr)

  const client = createBase(t, { retries: 0 })

  // Fetch initial metadata to populate the discovered brokers cache
  const initialMetadata = await client.metadata({ topics: [] })
  ok(initialMetadata.brokers.size > 1, 'test requires a multi-broker cluster')

  // Simulate the bootstrap broker becoming unreachable
  let bootstrapAttempted = false
  const pool = client[kConnections]
  const originalGet = pool.get.bind(pool)
  pool.get = function (broker: Broker, callback: CallbackWithPromise<Connection>) {
    if (broker.host === bootstrapHost && broker.port === bootstrapPort) {
      bootstrapAttempted = true
      callback(new Error('Simulated bootstrap broker unreachable'))
      return
    }
    originalGet(broker, callback)
  } as typeof originalGet

  // Verify that a subsequent metadata request succeeds using a discovered broker
  const metadata = await client.metadata({ topics: [], forceUpdate: true })
  ok(bootstrapAttempted, 'bootstrap broker should have been attempted before falling back')
  strictEqual(typeof metadata.id, 'string')
  ok(metadata.brokers.size > 0)
})

test('metadata should fall back to known brokers after clearMetadata', async t => {
  // Tests assume a single bootstrap broker; if kafkaBootstrapServers is extended the test is invalidated
  strictEqual(kafkaBootstrapServers.length, 1, 'test assumes a single bootstrap broker')
  const [bootstrapHost, bootstrapPortStr] = kafkaBootstrapServers[0].split(':')
  const bootstrapPort = Number(bootstrapPortStr)

  const client = createBase(t, { retries: 0 })

  // Fetch initial metadata to populate the known brokers
  const initialMetadata = await client.metadata({ topics: [] })
  ok(initialMetadata.brokers.size > 1, 'test requires a multi-broker cluster')

  // clearMetadata drops the cached topology but not the brokers seen so far
  client.clearMetadata()

  // Simulate the bootstrap broker becoming unreachable
  let bootstrapAttempted = false
  const pool = client[kConnections]
  const originalGet = pool.get.bind(pool)
  pool.get = function (broker: Broker, callback: CallbackWithPromise<Connection>) {
    if (broker.host === bootstrapHost && broker.port === bootstrapPort) {
      bootstrapAttempted = true
      callback(new Error('Simulated bootstrap broker unreachable'))
      return
    }
    originalGet(broker, callback)
  } as typeof originalGet

  const metadata = await client.metadata({ topics: [] })
  ok(bootstrapAttempted, 'bootstrap broker should have been attempted before falling back')
  ok(metadata.brokers.size > 0)
})

test('kGetBootstrapConnection rotates broker list based on retry attempt', t => {
  const client = createBase(t, {
    bootstrapBrokers: ['broker-a:9092', 'broker-b:9093', 'broker-c:9094'],
    retries: 0
  })

  const pool = client[kConnections]
  const capturedLists: Broker[][] = []
  pool.getFirstAvailable = function (brokers: Broker[], callback: CallbackWithPromise<Connection>) {
    capturedLists.push([...brokers])
    callback(new Error('test'))
  } as typeof pool.getFirstAvailable

  client[kGetBootstrapConnection](() => {}, 0)
  client[kGetBootstrapConnection](() => {}, 1)
  client[kGetBootstrapConnection](() => {}, 2)
  client[kGetBootstrapConnection](() => {}, 3) // wraps around

  strictEqual(capturedLists[0][0].host, 'broker-a') // attempt 0: no rotation
  strictEqual(capturedLists[1][0].host, 'broker-b') // attempt 1: offset by 1
  strictEqual(capturedLists[2][0].host, 'broker-c') // attempt 2: offset by 2
  strictEqual(capturedLists[3][0].host, 'broker-a') // attempt 3: wraps around (3 % 3 = 0)
})

// Serves each metadata request from `responses` in order (a broker list or an error), and
// records the candidate list of every bootstrap connection attempt.
function mockMetadataResponses (client: Base, responses: ([number, string, number][] | Error)[]): Broker[][] {
  const connection = {
    send (
      _apiKey: number,
      _apiVersion: number,
      _payload: () => Writer,
      _parser: ResponseParser<unknown>,
      _requestTags: boolean,
      _responseTags: boolean,
      callback: Callback<unknown>
    ): void {
      const response = responses.shift()!

      if (response instanceof Error) {
        callback(response, undefined)
        return
      }

      callback(null, {
        clusterId: 'cluster',
        controllerId: 1,
        brokers: response.map(([nodeId, host, port]) => ({ nodeId, host, port, rack: null })),
        topics: []
      })
    }
  } as unknown as Connection

  const candidates: Broker[][] = []
  client[kApis] = [{ apiKey: metadataV10.api.key, name: 'Metadata', minVersion: 10, maxVersion: 10 }]
  mockConnectionPoolGetFirstAvailable(
    client[kConnections],
    () => true,
    undefined,
    undefined,
    (_original, brokers: Broker[], callback: CallbackWithPromise<Connection>) => {
      candidates.push(brokers.map(({ host, port }) => ({ host, port })))
      callback(null, connection)
      return true
    }
  )

  return candidates
}

test('kGetBootstrapConnection keeps brokers missing from the latest metadata response', async t => {
  const client = createBase(t, { bootstrapBrokers: ['b1:9092'], retries: 0 })
  const candidates = mockMetadataResponses(client, [
    [
      [1, 'b1', 9092],
      [2, 'b2', 9092],
      [3, 'b3', 9092]
    ],
    [[1, 'b1', 9092]],
    [[1, 'b1', 9092]]
  ])

  await client.metadata({ topics: [] })
  await client.metadata({ topics: [], forceUpdate: true })
  await client.metadata({ topics: [], forceUpdate: true })

  deepStrictEqual(candidates[2], [
    { host: 'b1', port: 9092 },
    { host: 'b2', port: 9092 },
    { host: 'b3', port: 9092 }
  ])
})

test('kGetBootstrapConnection lists each broker address once', async t => {
  const client = createBase(t, { bootstrapBrokers: ['b1:9092'], retries: 0 })
  const candidates = mockMetadataResponses(client, [
    [
      [1, 'b1', 9092],
      [2, 'b2', 9092]
    ],
    [
      [1, 'b1', 9092],
      [2, 'b2', 9092]
    ]
  ])

  await client.metadata({ topics: [] })
  await client.metadata({ topics: [], forceUpdate: true })

  deepStrictEqual(candidates[1], [
    { host: 'b1', port: 9092 },
    { host: 'b2', port: 9092 }
  ])
})

test('kGetBootstrapConnection uses the latest address of a known broker', async t => {
  const client = createBase(t, { bootstrapBrokers: ['b1:9092'], retries: 0 })
  const candidates = mockMetadataResponses(client, [
    [
      [1, 'b1', 9092],
      [2, 'b2', 9092]
    ],
    [[2, 'b2-moved', 9093]],
    [[1, 'b1', 9092]],
    [[1, 'b1', 9092]]
  ])

  await client.metadata({ topics: [] })
  await client.metadata({ topics: [], forceUpdate: true })
  await client.metadata({ topics: [], forceUpdate: true })
  await client.metadata({ topics: [], forceUpdate: true })

  deepStrictEqual(candidates[3], [
    { host: 'b1', port: 9092 },
    { host: 'b2-moved', port: 9093 }
  ])
})

test('kGetBootstrapConnection does not rotate known brokers ahead of the latest metadata response', async t => {
  const client = createBase(t, { bootstrapBrokers: ['b1:9092'], retries: 0 })
  const candidates = mockMetadataResponses(client, [
    [
      [1, 'b1', 9092],
      [2, 'b2', 9092],
      [3, 'b3', 9092]
    ],
    [
      [1, 'b1', 9092],
      [4, 'b4', 9092]
    ]
  ])

  await client.metadata({ topics: [] })
  await client.metadata({ topics: [], forceUpdate: true })

  client[kGetBootstrapConnection](() => {}, 1)
  client[kGetBootstrapConnection](() => {}, 2)

  deepStrictEqual(candidates[2], [
    { host: 'b4', port: 9092 },
    { host: 'b1', port: 9092 },
    { host: 'b2', port: 9092 },
    { host: 'b3', port: 9092 }
  ])
  deepStrictEqual(candidates[3], [
    { host: 'b1', port: 9092 },
    { host: 'b4', port: 9092 },
    { host: 'b2', port: 9092 },
    { host: 'b3', port: 9092 }
  ])
})

test('kGetBootstrapConnection keeps known brokers after stale metadata clears the cache', async t => {
  const client = createBase(t, { bootstrapBrokers: ['b1:9092'], retries: 0 })
  const leaderNotAvailable = new ResponseError(metadataV10.api.key, 10, { '/topics/0': [5, null] }, {})
  const candidates = mockMetadataResponses(client, [
    [
      [1, 'b1', 9092],
      [2, 'b2', 9092]
    ],
    leaderNotAvailable,
    [[1, 'b1', 9092]]
  ])

  await client.metadata({ topics: [] })
  await rejects(() => client.metadata({ topics: [], forceUpdate: true }))
  await client.metadata({ topics: [] })

  deepStrictEqual(candidates[2], [
    { host: 'b1', port: 9092 },
    { host: 'b2', port: 9092 }
  ])
})

test('kGetBootstrapConnection drops known brokers absent for longer than knownBrokersMaxAge', async t => {
  t.mock.timers.enable({ apis: ['Date'], now: 0 })
  const client = createBase(t, { bootstrapBrokers: ['b1:9092'], retries: 0, knownBrokersMaxAge: 1000 })
  const candidates = mockMetadataResponses(client, [
    [
      [1, 'b1', 9092],
      [2, 'b2', 9092],
      [3, 'b3', 9092]
    ],
    [
      [1, 'b1', 9092],
      [3, 'b3', 9092]
    ],
    [[1, 'b1', 9092]],
    [[1, 'b1', 9092]]
  ])

  await client.metadata({ topics: [] })
  t.mock.timers.tick(600)
  await client.metadata({ topics: [], forceUpdate: true })
  t.mock.timers.tick(600)
  await client.metadata({ topics: [], forceUpdate: true })
  await client.metadata({ topics: [], forceUpdate: true })

  // b2 was last seen 1200ms ago, b3 600ms ago
  deepStrictEqual(candidates[3], [
    { host: 'b1', port: 9092 },
    { host: 'b3', port: 9092 }
  ])
})

test('kGetBootstrapConnection keeps known brokers while metadata requests fail', async t => {
  t.mock.timers.enable({ apis: ['Date'], now: 0 })
  const client = createBase(t, { bootstrapBrokers: ['b1:9092'], retries: 0, knownBrokersMaxAge: 1000 })
  const leaderNotAvailable = new ResponseError(metadataV10.api.key, 10, { '/topics/0': [5, null] }, {})
  const candidates = mockMetadataResponses(client, [
    [
      [1, 'b1', 9092],
      [2, 'b2', 9092]
    ],
    leaderNotAvailable,
    [[1, 'b1', 9092]]
  ])

  await client.metadata({ topics: [] })
  t.mock.timers.tick(5000)
  await rejects(() => client.metadata({ topics: [], forceUpdate: true }))
  await client.metadata({ topics: [] })

  deepStrictEqual(candidates[2], [
    { host: 'b1', port: 9092 },
    { host: 'b2', port: 9092 }
  ])
})

test('kGetBootstrapConnection keeps the most recently seen absent brokers up to maxAbsentKnownBrokers', async t => {
  t.mock.timers.enable({ apis: ['Date'], now: 0 })
  const client = createBase(t, { bootstrapBrokers: ['b1:9092'], retries: 0, maxAbsentKnownBrokers: 2 })
  const candidates = mockMetadataResponses(client, [
    [
      [1, 'b1', 9092],
      [2, 'b2', 9092]
    ],
    [
      [1, 'b1', 9092],
      [3, 'b3', 9092]
    ],
    [
      [1, 'b1', 9092],
      [4, 'b4', 9092]
    ],
    [[1, 'b1', 9092]],
    [[1, 'b1', 9092]]
  ])

  await client.metadata({ topics: [] })
  for (let i = 0; i < 4; i++) {
    t.mock.timers.tick(10)
    await client.metadata({ topics: [], forceUpdate: true })
  }

  deepStrictEqual(candidates[4], [
    { host: 'b1', port: 9092 },
    { host: 'b4', port: 9092 },
    { host: 'b3', port: 9092 }
  ])
})

test('kGetBootstrapConnection evicts absent brokers by when they were last seen', async t => {
  t.mock.timers.enable({ apis: ['Date'], now: 0 })
  const client = createBase(t, { bootstrapBrokers: ['b1:9092'], retries: 0, maxAbsentKnownBrokers: 1 })
  const candidates = mockMetadataResponses(client, [
    [
      [1, 'b1', 9092],
      [2, 'b2', 9092]
    ],
    [
      [1, 'b1', 9092],
      [3, 'b3', 9092]
    ],
    [
      [1, 'b1', 9092],
      [2, 'b2', 9092]
    ],
    [[1, 'b1', 9092]],
    [[1, 'b1', 9092]]
  ])

  await client.metadata({ topics: [] })
  for (let i = 0; i < 4; i++) {
    t.mock.timers.tick(10)
    await client.metadata({ topics: [], forceUpdate: true })
  }

  // b2 reappeared after b3 was last seen
  deepStrictEqual(candidates[4], [
    { host: 'b1', port: 9092 },
    { host: 'b2', port: 9092 }
  ])
})

test('kGetBootstrapConnection does not count reported addresses toward maxAbsentKnownBrokers', async t => {
  t.mock.timers.enable({ apis: ['Date'], now: 0 })
  const client = createBase(t, { bootstrapBrokers: ['b1:9092'], retries: 0, maxAbsentKnownBrokers: 1 })
  const candidates = mockMetadataResponses(client, [
    [
      [1, 'b1', 9092],
      [4, 'b4', 9092]
    ],
    [
      [1, 'b1', 9092],
      [2, 'b2', 9092]
    ],
    [
      [1, 'b1', 9092],
      [3, 'b2', 9092]
    ],
    [
      [1, 'b1', 9092],
      [3, 'b2', 9092]
    ]
  ])

  await client.metadata({ topics: [] })
  for (let i = 0; i < 3; i++) {
    t.mock.timers.tick(10)
    await client.metadata({ topics: [], forceUpdate: true })
  }

  // Node 2's address is reported as node 3, so the single slot goes to b4
  deepStrictEqual(candidates[3], [
    { host: 'b1', port: 9092 },
    { host: 'b2', port: 9092 },
    { host: 'b4', port: 9092 }
  ])
})

test('kGetBootstrapConnection does not count brokers in the latest metadata response toward maxAbsentKnownBrokers', async t => {
  const client = createBase(t, { bootstrapBrokers: ['b1:9092'], retries: 0, maxAbsentKnownBrokers: 0 })
  const candidates = mockMetadataResponses(client, [
    [
      [1, 'b1', 9092],
      [2, 'b2', 9092],
      [3, 'b3', 9092]
    ],
    [[1, 'b1', 9092]],
    [[1, 'b1', 9092]]
  ])

  await client.metadata({ topics: [] })
  client.clearMetadata()
  await client.metadata({ topics: [] })
  await client.metadata({ topics: [], forceUpdate: true })

  // After clearMetadata, b2 and b3 come only from the known brokers
  deepStrictEqual(candidates[1], [
    { host: 'b1', port: 9092 },
    { host: 'b2', port: 9092 },
    { host: 'b3', port: 9092 }
  ])
  deepStrictEqual(candidates[2], [{ host: 'b1', port: 9092 }])
})

test('metadata should not crash when the error is not a library error', async t => {
  const client = createBase(t, { retries: 0 })

  // A plain Error has no findBy, so classifying it must degrade instead of throwing a TypeError.
  const plainError = new Error('Connection pool is closed.')
  const pool = client[kConnections]
  pool.getFirstAvailable = function (_brokers: Broker[], callback: CallbackWithPromise<Connection>) {
    callback(plainError)
  } as typeof pool.getFirstAvailable

  await rejects(
    () => client.metadata({ topics: [] }),
    error => {
      strictEqual(error, plainError)
      return true
    }
  )
})

test('metadata retries on TimeoutError', async t => {
  const client = createBase(t, { retries: 2, retryDelay: 0 })

  let callCount = 0
  const pool = client[kConnections]
  pool.getFirstAvailable = function (_brokers: Broker[], callback: CallbackWithPromise<Connection>) {
    callCount++
    callback(new TimeoutError('Connection timed out', { canRetry: true }))
  } as typeof pool.getFirstAvailable

  try {
    await client.metadata({ topics: [] })
    throw new Error('Expected error not thrown')
  } catch (error) {
    strictEqual(error instanceof MultipleErrors, true)
    strictEqual(error.message, 'metadata failed 3 times.')
    strictEqual(callCount, 3)
  }
})

test('updateLeaders should take the newer leaders named by a response', async t => {
  const client = createBase(t)
  const topic = await createTopic(t, true)
  const before = await client.metadata({ topics: [topic] })
  const { leader, leaderEpoch } = before.topics.get(topic)!.partitions[0]

  strictEqual(client[kUpdateLeaders]([{ topic, partition: 0, leaderId: leader, leaderEpoch: leaderEpoch + 1 }], []), true)

  const after = await client.metadata({ topics: [topic] })
  strictEqual(after.lastUpdate, before.lastUpdate)
  strictEqual(after.topics.get(topic)!.partitions[0].leader, leader)
  strictEqual(after.topics.get(topic)!.partitions[0].leaderEpoch, leaderEpoch + 1)

  // The metadata returned before is left as it was
  strictEqual(before.topics.get(topic)!.partitions[0].leaderEpoch, leaderEpoch)
})

test('updateLeaders should keep the cached leaders which are as new or newer', async t => {
  const client = createBase(t)
  const topic = await createTopic(t, true)
  const metadata = await client.metadata({ topics: [topic] })
  const { leader, leaderEpoch } = metadata.topics.get(topic)!.partitions[0]

  // The same leader at the same epoch agrees with the cache
  strictEqual(client[kUpdateLeaders]([{ topic, partition: 0, leaderId: leader, leaderEpoch }], []), true)

  // An older or as old leader on another broker does not replace the cached one
  for (const epoch of [leaderEpoch, leaderEpoch - 1]) {
    strictEqual(client[kUpdateLeaders]([{ topic, partition: 0, leaderId: leader + 1, leaderEpoch: epoch }], []), false)
  }

  const partition = client.currentMetadata!.topics.get(topic)!.partitions[0]
  deepStrictEqual([partition.leader, partition.leaderEpoch], [leader, leaderEpoch])
})

test('updateLeaders should add the broker of a new leader from the endpoints of the response', async t => {
  const client = createBase(t)
  const topic = await createTopic(t, true)
  const metadata = await client.metadata({ topics: [topic] })
  const { leaderEpoch } = metadata.topics.get(topic)!.partitions[0]
  const leaders = [{ topic, partition: 0, leaderId: 1000, leaderEpoch: leaderEpoch + 1 }]

  // A broker which is neither cached nor in the endpoints cannot be used
  strictEqual(client[kUpdateLeaders](leaders, []), false)
  strictEqual(client.currentMetadata!.brokers.has(1000), false)

  const endpoints = [{ nodeId: 1000, host: 'localhost', port: 9999, rack: 'rack-1' }]
  strictEqual(client[kUpdateLeaders](leaders, endpoints), true)

  deepStrictEqual(client.currentMetadata!.brokers.get(1000), { host: 'localhost', port: 9999, rack: 'rack-1' })
  strictEqual(client.currentMetadata!.topics.get(topic)!.partitions[0].leader, 1000)

  // The metadata returned before is left as it was
  strictEqual(metadata.brokers.has(1000), false)
})

test('updateLeaders should refuse the leaders it cannot apply', async t => {
  const client = createBase(t)
  const topic = await createTopic(t, true)

  // Nothing is cached yet
  strictEqual(client[kUpdateLeaders]([{ topic, partition: 0, leaderId: 1, leaderEpoch: 1 }], []), false)

  const metadata = await client.metadata({ topics: [topic] })
  const { leader, leaderEpoch } = metadata.topics.get(topic)!.partitions[0]

  strictEqual(client[kUpdateLeaders]([], []), false)
  strictEqual(client[kUpdateLeaders]([{ topic, partition: 0, leaderId: -1, leaderEpoch: -1 }], []), false)
  strictEqual(client[kUpdateLeaders]([{ topic: 'unknown', partition: 0, leaderId: leader, leaderEpoch: 1 }], []), false)
  strictEqual(client[kUpdateLeaders]([{ topic, partition: 100, leaderId: leader, leaderEpoch: 1 }], []), false)

  // A leader which is taken does not make up for one which is not
  strictEqual(
    client[kUpdateLeaders](
      [
        { topic, partition: 0, leaderId: leader, leaderEpoch: leaderEpoch + 1 },
        { topic, partition: 100, leaderId: leader, leaderEpoch: 1 }
      ],
      []
    ),
    false
  )
  strictEqual(client.currentMetadata!.topics.get(topic)!.partitions[0].leaderEpoch, leaderEpoch + 1)
})

function mockListTopicsMetadata (client: Base, names: string[]) {
  const response: MetadataResponse = {
    throttleTimeMs: 0,
    brokers: [],
    clusterId: 'cluster',
    controllerId: 0,
    topics: names.map(name => ({
      errorCode: 0,
      name,
      topicId: randomUUID(),
      isInternal: name.startsWith('__'),
      partitions: [],
      topicAuthorizedOperations: 0
    }))
  }

  const requests = { count: 0 }
  const connection = {
    send<ReturnType> (
      _apiKey: number,
      _apiVersion: number,
      _payload: () => Writer,
      _responseParser: ResponseParser<ReturnType>,
      _hasRequestHeaderTaggedFields: boolean,
      _hasResponseHeaderTaggedFields: boolean,
      callback: Callback<ReturnType>
    ) {
      requests.count++
      // Answer later, so that concurrent calls overlap
      setImmediate(() => callback(null, response as ReturnType))
    }
  } as unknown as Connection

  client[kApis] = [{ apiKey: 3, name: 'Metadata', minVersion: 12, maxVersion: 12 }]
  client[kGetBootstrapConnection] = callback => callback(null, connection)

  return requests
}

test('listTopics should filter the topics by patterns', async t => {
  const client = createBase(t)
  mockListTopicsMetadata(client, ['orders-2', 'payments', '__internal', 'orders-1', 'audit'])

  deepStrictEqual(await client.listTopics(), ['audit', 'orders-1', 'orders-2', 'payments'])
  deepStrictEqual(await client.listTopics({ patterns: [/^orders-/, 'payments'] }), [
    'orders-1',
    'orders-2',
    'payments'
  ])

  // A string only matches the exact name
  deepStrictEqual(await client.listTopics({ patterns: ['orders'] }), [])
  deepStrictEqual(await client.listTopics({ patterns: [] }), [])

  // A global expression matches the same topics every time
  const global = /orders/g
  deepStrictEqual(await client.listTopics({ patterns: [global] }), ['orders-1', 'orders-2'])
  deepStrictEqual(await client.listTopics({ patterns: [global] }), ['orders-1', 'orders-2'])

  // Internal topics are only matched when they are included
  deepStrictEqual(await client.listTopics({ patterns: [/^__/] }), [])
  deepStrictEqual(await client.listTopics({ patterns: [/^__/], includeInternals: true }), ['__internal'])
})

test('listTopics should not share the response of calls with a different includeInternals', async t => {
  const client = createBase(t)
  const requests = mockListTopicsMetadata(client, ['__internal', 'topic'])

  const [withoutInternals, withInternals, again] = await Promise.all([
    client.listTopics(),
    client.listTopics({ includeInternals: true }),
    client.listTopics({ patterns: [/./] })
  ])

  deepStrictEqual(withoutInternals, ['topic'])
  deepStrictEqual(withInternals, ['__internal', 'topic'])
  deepStrictEqual(again, ['topic'])
  // Calls with the same includeInternals still share one request
  strictEqual(requests.count, 2)
})

test('listTopics should list topics of the cluster', async t => {
  const client = createBase(t)
  const topic = await createTopic(t, true)

  deepStrictEqual(await client.listTopics({ patterns: [topic] }), [topic])
  deepStrictEqual(await client.listTopics({ patterns: [new RegExp(`^${topic}$`)] }), [topic])
})

test('listTopics should support diagnostic channels', async t => {
  const client = createBase(t)
  mockListTopicsMetadata(client, ['topic'])
  const options = { patterns: ['topic'] }

  const verifyTracingChannel = createTracingChannelVerifier(baseMetadataChannel, 'client', {
    start (context: ClientDiagnosticEvent) {
      deepStrictEqual(context, { client, operation: 'listTopics', options, operationId: mockedOperationId })
    },
    asyncStart (context: ClientDiagnosticEvent) {
      deepStrictEqual(context.result, ['topic'])
    },
    error (context: ClientDiagnosticEvent) {
      ok(typeof context === 'undefined')
    }
  })

  await client.listTopics(options)
  verifyTracingChannel()
})

test('listTopics should support the callback API', (t, done) => {
  const client = createBase(t)
  mockListTopicsMetadata(client, ['topic'])

  client.listTopics({ patterns: [/^t/] }, (error, topics) => {
    strictEqual(error, null)
    deepStrictEqual(topics, ['topic'])
    done()
  })
})

test('listTopics should return validation error in strict mode', async t => {
  const client = createBase(t, { strict: true })

  // @ts-expect-error - Intentionally passing invalid patterns
  await rejects(client.listTopics({ patterns: 'topic' }), { message: '/options/patterns must be array.' })
  // @ts-expect-error - Intentionally passing invalid patterns
  await rejects(client.listTopics({ patterns: [1] }), (error: Error) => {
    ok(error instanceof UserError)
    ok(error.message.includes('/options/patterns/0'))
    return true
  })
})

test('listTopics should fail when the client is closed', async t => {
  const client = createBase(t)
  await client.close()

  await rejects(client.listTopics(), { message: 'Client is closed.' })
})
