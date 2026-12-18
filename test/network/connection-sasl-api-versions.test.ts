import { deepStrictEqual } from 'node:assert'
import { type AddressInfo, createServer, type Socket } from 'node:net'
import test, { type TestContext } from 'node:test'
import { apiVersionsV1, apiVersionsV3, saslAuthenticateV2, saslHandshakeV1 } from '../../src/apis/index.ts'
import { clientSoftwareName, clientSoftwareVersion } from '../../src/clients/base/options.ts'
import { Connection, Reader, SASLMechanisms, Writer } from '../../src/index.ts'

interface ReceivedRequest {
  apiKey: number
  apiVersion: number
  software?: [string, string]
}

const unsupportedVersion = 35

function createResponse (apiKey: number, apiVersion: number, supportsV3: boolean): Writer {
  const writer = Writer.create()

  if (apiKey === apiVersionsV3.api.key) {
    if (apiVersion === 3 && supportsV3) {
      return writer
        .appendInt16(0)
        .appendArray([[saslAuthenticateV2.api.key, 0, 2]], (w, [key, min, max]) => {
          w.appendInt16(key).appendInt16(min).appendInt16(max)
        })
        .appendInt32(0)
        .appendTaggedFields()
    }

    // Brokers answer an unsupported version with the v0 format, which has no throttle time
    writer.appendInt16(apiVersion === 3 ? unsupportedVersion : 0).appendArray(
      [[saslAuthenticateV2.api.key, 0, 0]],
      (w, [key, min, max]) => {
        w.appendInt16(key).appendInt16(min).appendInt16(max)
      },
      false,
      false
    )

    return apiVersion === 3 ? writer : writer.appendInt32(0)
  }

  if (apiKey === saslHandshakeV1.api.key) {
    return writer.appendInt16(0).appendArray(['PLAIN'], (w, mechanism) => w.appendString(mechanism, false), false, false)
  }

  // SaslAuthenticate: v2 is flexible, so it has tagged fields in the response header and in the body
  if (apiVersion === 2) {
    return writer.appendInt8(0).appendInt16(0).appendString(null).appendBytes(Buffer.alloc(0)).appendInt64(0n).appendTaggedFields()
  }

  return writer.appendInt16(0).appendString(null, false).appendBytes(Buffer.alloc(0), false)
}

async function connectToBroker (t: TestContext, supportsV3: boolean): Promise<ReceivedRequest[]> {
  const requests: ReceivedRequest[] = []
  const sockets: Socket[] = []

  const server = createServer(socket => {
    let pending = Buffer.alloc(0)
    sockets.push(socket)

    socket.on('data', chunk => {
      const data = typeof chunk === 'string' ? Buffer.from(chunk) : chunk
      pending = Buffer.concat([pending, data])

      while (pending.length >= 4 && pending.length >= 4 + pending.readInt32BE(0)) {
        const size = pending.readInt32BE(0)
        const reader = Reader.from(pending.subarray(4, 4 + size))
        pending = pending.subarray(4 + size)

        const apiKey = reader.readInt16()
        const apiVersion = reader.readInt16()
        const correlationId = reader.readInt32()
        reader.readNullableString(false)

        const request: ReceivedRequest = { apiKey, apiVersion }
        if (apiKey === apiVersionsV3.api.key && apiVersion === 3) {
          reader.readTaggedFields()
          request.software = [reader.readString(), reader.readString()]
        }
        requests.push(request)

        const payload = createResponse(apiKey, apiVersion, supportsV3)
        socket.write(Writer.create().appendInt32(correlationId).appendFrom(payload).prependLength().buffer)
      }
    })
  })

  t.after(async () => {
    for (const socket of sockets) {
      socket.destroy()
    }
    await new Promise<void>(resolve => server.close(() => resolve()))
  })

  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve))

  const connection = new Connection('test-client', {
    sasl: { mechanism: SASLMechanisms.PLAIN, username: 'admin', password: 'admin' }
  })
  t.after(() => connection.close())

  await connection.connect('127.0.0.1', (server.address() as AddressInfo).port)
  deepStrictEqual(sockets.length, 1)

  return requests
}

test('Connection should identify the client with ApiVersions v3 before authenticating', async t => {
  deepStrictEqual(await connectToBroker(t, true), [
    { apiKey: apiVersionsV3.api.key, apiVersion: 3, software: [clientSoftwareName, clientSoftwareVersion] },
    { apiKey: saslHandshakeV1.api.key, apiVersion: 1 },
    { apiKey: saslAuthenticateV2.api.key, apiVersion: 2 }
  ])
})

test('Connection should downgrade to ApiVersions v1 on the same socket when the broker refuses v3', async t => {
  deepStrictEqual(await connectToBroker(t, false), [
    { apiKey: apiVersionsV3.api.key, apiVersion: 3, software: [clientSoftwareName, clientSoftwareVersion] },
    { apiKey: apiVersionsV1.api.key, apiVersion: 1 },
    { apiKey: saslHandshakeV1.api.key, apiVersion: 1 },
    { apiKey: saslAuthenticateV2.api.key, apiVersion: 0 }
  ])
})
