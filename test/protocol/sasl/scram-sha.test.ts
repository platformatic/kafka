import { deepStrictEqual, match, ok, rejects, strictEqual } from 'node:assert'
import { randomBytes } from 'node:crypto'
import test from 'node:test'
import { type SaslAuthenticateResponse } from '../../../src/apis/security/sasl-authenticate-v2.ts'
import { type saslAuthenticateV2 } from '../../../src/apis/index.ts'
import { AuthenticationError, type CallbackWithPromise, type Connection, saslScramSha } from '../../../src/index.ts'
import * as scramShaModule from '../../../src/protocol/sasl/scram-sha.ts'
import { defaultCrypto, type ScramAlgorithmDefinition } from '../../../src/protocol/sasl/scram-sha.ts'

const { authenticate, createNonce, h, hi, hmac, parseParameters, sanitizeString, ScramAlgorithms, xor } = saslScramSha

// Test the ScramAlgorithms constants are properly defined
test('ScramAlgorithms should have correct definitions', () => {
  // SHA-256
  strictEqual(ScramAlgorithms['SHA-256'].keyLength, 32)
  strictEqual(ScramAlgorithms['SHA-256'].algorithm, 'sha256')
  strictEqual(ScramAlgorithms['SHA-256'].minIterations, 4096)
  strictEqual(ScramAlgorithms['SHA-256'].maxIterations, 16384)

  // SHA-512
  strictEqual(ScramAlgorithms['SHA-512'].keyLength, 64)
  strictEqual(ScramAlgorithms['SHA-512'].algorithm, 'sha512')
  strictEqual(ScramAlgorithms['SHA-512'].minIterations, 4096)
  strictEqual(ScramAlgorithms['SHA-512'].maxIterations, 16384)
})

// Test createNonce function
test('createNonce should generate a random string encoded in base64url', () => {
  const nonce1 = createNonce()
  const nonce2 = createNonce()

  // Verify nonces are different
  ok(nonce1 !== nonce2, 'Nonces should be unique')

  // Verify format (base64url encoding with length of 22-24 chars for 16 bytes)
  match(nonce1, /^[A-Za-z0-9_-]{22,24}$/, 'Nonce should be base64url encoded')
  match(nonce2, /^[A-Za-z0-9_-]{22,24}$/, 'Nonce should be base64url encoded')
})

// Test sanitizeString function
test('sanitizeString should escape special characters', () => {
  strictEqual(sanitizeString('normal'), 'normal', 'Normal string should not be modified')
  strictEqual(sanitizeString('a=b'), 'a=3Db', 'Equal sign should be replaced with =3D')
  strictEqual(sanitizeString('a,b'), 'a=2Cb', 'Comma should be replaced with =2C')
  strictEqual(sanitizeString('a=b,c'), 'a=3Db=2Cc', 'Multiple special chars should be replaced')
  strictEqual(sanitizeString('a=b=c,d'), 'a=3Db=3Dc=2Cd', 'Multiple occurrences should be replaced')
})

// Test parseParameters function
test('parseParameters should parse comma-separated key=value pairs', () => {
  // Use only valid parameters with the expected format key=value
  const input = Buffer.from('a=1,b=2,c=value')
  const result = parseParameters(input)

  // Check parsed values
  strictEqual(result.a, '1')
  strictEqual(result.b, '2')
  strictEqual(result.c, 'value')
  strictEqual(result.__original, 'a=1,b=2,c=value')
})

test('parseParameters should parse empty SCRAM values', () => {
  const input = Buffer.from('r=clientNonce123serverNonce456,s=,i=4096')
  const result = parseParameters(input)

  strictEqual(result.r, 'clientNonce123serverNonce456')
  strictEqual(result.s, '')
  strictEqual(result.i, '4096')
  strictEqual(result.__original, 'r=clientNonce123serverNonce456,s=,i=4096')
})

test('parseParameters should throw for malformed parameter entries', async () => {
  const input = Buffer.from('r=nonce,s=,i=4096,bad-param')

  await rejects(
    async () => {
      parseParameters(input)
    },
    (err: Error) => {
      strictEqual(err instanceof AuthenticationError, true)
      return true
    }
  )
})

// Test h (hash) function
test('h should hash data using the algorithm from the definition', () => {
  const sha256Def = ScramAlgorithms['SHA-256']
  const sha512Def = ScramAlgorithms['SHA-512']
  const testData = 'test'

  // SHA-256 should produce a 32-byte hash
  const hash256 = h(sha256Def, testData)
  strictEqual(hash256.length, 32, 'SHA-256 should produce a 32-byte hash')

  // SHA-512 should produce a 64-byte hash
  const hash512 = h(sha512Def, testData)
  strictEqual(hash512.length, 64, 'SHA-512 should produce a 64-byte hash')

  // Should produce consistent results for same input
  deepStrictEqual(h(sha256Def, testData), h(sha256Def, testData), 'Hash should be consistent')

  // Should work with Buffer input
  const bufferHash = h(sha256Def, Buffer.from(testData))
  deepStrictEqual(bufferHash, hash256, 'Should produce same result for string or Buffer input')
})

// Test hi (PBKDF2) function
test('hi should derive key using PBKDF2', async () => {
  const sha256Def = ScramAlgorithms['SHA-256']
  const password = 'password'
  const salt = Buffer.from('salt')
  const iterations = 1

  // Should return a buffer of the expected length
  const key = await hi(sha256Def, password, salt, iterations)
  strictEqual(key.length, sha256Def.keyLength, 'Key length should match algorithm definition')

  // Different iterations should produce different results
  const key2 = await hi(sha256Def, password, salt, 2)
  ok(!key.equals(key2), 'Different iterations should produce different keys')

  // Different definitions should produce different results
  const key512 = await hi(ScramAlgorithms['SHA-512'], password, salt, iterations)
  strictEqual(key512.length, ScramAlgorithms['SHA-512'].keyLength, 'Key length should match SHA-512 definition')
  ok(!key.equals(key512), 'Different algorithms should produce different keys')
})

// Test hmac function
test('hmac should create HMAC using the algorithm from the definition', () => {
  const sha256Def = ScramAlgorithms['SHA-256']
  const key = Buffer.from('key')
  const data = 'data'

  // Should return buffer of the expected length
  const result = hmac(sha256Def, key, data)
  strictEqual(result.length, 32, 'SHA-256 HMAC should be 32 bytes')

  // Should be consistent for same inputs
  deepStrictEqual(hmac(sha256Def, key, data), hmac(sha256Def, key, data), 'HMAC should be consistent')

  // Should work with Buffer data
  deepStrictEqual(
    hmac(sha256Def, key, data),
    hmac(sha256Def, key, Buffer.from(data)),
    'Should handle both string and Buffer data'
  )

  // Different definitions should produce different results
  const hmac512 = hmac(ScramAlgorithms['SHA-512'], key, data)
  strictEqual(hmac512.length, 64, 'SHA-512 HMAC should be 64 bytes')
})

// Test xor function
test('xor should XOR two buffers', () => {
  // Simple test case: XOR of same bytes is 0
  const a = Buffer.from([1, 2, 3])
  const b = Buffer.from([1, 2, 3])
  const result = xor(a, b)

  deepStrictEqual(result, Buffer.from([0, 0, 0]), 'XOR of same values should be zeros')

  // More complex case
  const c = Buffer.from([0x0f, 0xf0, 0x55])
  const d = Buffer.from([0xf0, 0x0f, 0xaa])
  const expected = Buffer.from([0xff, 0xff, 0xff]) // 0x0F ^ 0xF0 = 0xFF, etc.

  deepStrictEqual(xor(c, d), expected, 'XOR result should be computed correctly')
})

// Test xor throws when buffer lengths don't match
test('xor should throw when buffer lengths are different', () => {
  const a = Buffer.from([1, 2, 3])
  const b = Buffer.from([1, 2])

  try {
    xor(a, b)
    // Should not reach here
    ok(false, 'xor should have thrown an error')
  } catch (err) {
    ok(err instanceof AuthenticationError, 'Should throw AuthenticationError')
    strictEqual((err as Error).message, 'Buffers must have the same length.')
  }
})

// Test authenticate should verify minimum iterations
test('authenticate should check for minimum required iterations', async () => {
  // Replace with implementation that returns matching nonce but too few iterations
  let callCount = 0
  function api (_: Connection, payload: Buffer | null, callback: CallbackWithPromise<SaslAuthenticateResponse>) {
    callCount++

    if (callCount === 1) {
      // Extract client nonce from first message
      const clientNonce = payload!.toString().split('r=')[1]

      // First call - return server response with matching nonce but too few iterations
      callback(null, {
        errorCode: 0,
        errorMessage: null,
        authBytes: Buffer.from(`r=${clientNonce}server,s=c2FsdA==,i=100`), // i=100 is below minimum
        sessionLifetimeMs: 3600000n
      })

      return
    }

    // Should not get here
    callback(null, {} as any)
  }

  const mockConnection = {}

  // Should throw appropriate error
  await rejects(
    async () => {
      await authenticate(
        api as unknown as saslAuthenticateV2.SASLAuthenticationAPI,
        mockConnection as any,
        'SHA-256',
        'testuser',
        'testpass'
      )
    },
    (err: Error) => {
      strictEqual(err instanceof AuthenticationError, true)
      strictEqual(err.message, 'Algorithm SHA-256 requires at least 4096 iterations, while 100 were requested.')
      return true
    }
  )
})

for (const algorithm of ['SHA-256', 'SHA-512'] as const) {
  for (const iterations of ['16385', 'abc', '', '4096.5', '4096abc']) {
    test(`authenticate should reject ${algorithm} iteration count ${JSON.stringify(iterations)} before hi`, async t => {
      const hi = t.mock.fn(async () => Buffer.alloc(ScramAlgorithms[algorithm].keyLength))
      const api = t.mock.fn((
        _: Connection,
        payload: Buffer | null,
        callback: CallbackWithPromise<SaslAuthenticateResponse>
      ) => {
        const clientNonce = payload!.toString().split('r=')[1]

        callback(null, {
          errorCode: 0,
          errorMessage: null,
          authBytes: Buffer.from(`r=${clientNonce}server,s=c2FsdA==,i=${iterations}`),
          sessionLifetimeMs: 3600000n
        })
      })

      await rejects(
        authenticate(
          api as unknown as saslAuthenticateV2.SASLAuthenticationAPI,
          {} as Connection,
          algorithm,
          'testuser',
          'testpass',
          { ...defaultCrypto, hi }
        ),
        (error: Error) => {
          ok(error instanceof AuthenticationError)
          strictEqual(error.code, 'PLT_KFK_AUTHENTICATION')
          strictEqual(
            error.message,
            iterations === '16385'
              ? `Algorithm ${algorithm} allows at most 16384 iterations, while 16385 were requested.`
              : `Invalid SCRAM iteration count: ${iterations}`
          )
          return true
        }
      )
      strictEqual(hi.mock.callCount(), 0)
      strictEqual(api.mock.callCount(), 1)
    })
  }

  for (const iterations of [4096, 16384]) {
    test(`authenticate should accept ${algorithm} with ${iterations} iterations`, async t => {
      const hi = t.mock.fn(defaultCrypto.hi)
      const serverSignature = Buffer.alloc(ScramAlgorithms[algorithm].keyLength)
      const api = t.mock.fn((
        _: Connection,
        payload: Buffer | null,
        callback: CallbackWithPromise<SaslAuthenticateResponse>
      ) => {
        const clientNonce = payload!.toString().split('r=')[1]

        callback(null, {
          errorCode: 0,
          errorMessage: null,
          authBytes: Buffer.from(
            api.mock.callCount() === 0
              ? `r=${clientNonce}server,s=c2FsdA==,i=${iterations}`
              : `v=${serverSignature.toString('base64')}`
          ),
          sessionLifetimeMs: 3600000n
        })
      })

      const response = await authenticate(
        api as unknown as saslAuthenticateV2.SASLAuthenticationAPI,
        {} as Connection,
        algorithm,
        'testuser',
        'testpass',
        {
          ...defaultCrypto,
          hi,
          hmac: () => serverSignature
        }
      )

      strictEqual(response.errorCode, 0)
      strictEqual(hi.mock.callCount(), 1)
      strictEqual(hi.mock.calls[0].arguments[3], iterations)
      strictEqual(api.mock.callCount(), 2)
    })
  }
}

// Test error handling for unsupported algorithms
test('authenticate should throw for unsupported algorithm', async () => {
  const mockConnection = {}

  // Try with an invalid algorithm
  await rejects(
    async () => {
      await authenticate(
        (() => {}) as unknown as saslAuthenticateV2.SASLAuthenticationAPI,
        mockConnection as any,
        'INVALID-ALGO' as any,
        'testuser',
        'testpass'
      )
    },
    (err: Error) => {
      strictEqual(err instanceof AuthenticationError, true)
      strictEqual(err.message, 'Unsupported SCRAM algorithm INVALID-ALGO')
      return true
    }
  )
})

// Test we can send a message and extract the format
test('authenticate should include username in initial message', async () => {
  let firstMessage: string = ''

  // Replace the saslAuthenticateV2 function to catch the first message
  function api (_: Connection, payload: Buffer | null, callback: CallbackWithPromise<SaslAuthenticateResponse>) {
    firstMessage = payload!.toString()

    // Throw error to stop the authentication process
    callback(new Error('Stop the test early'))
  }

  const mockConnection = {}

  // Call authenticate, expecting it to fail
  try {
    await authenticate(
      api as unknown as saslAuthenticateV2.SASLAuthenticationAPI,
      mockConnection as any,
      'SHA-256',
      'testuser',
      'testpass'
    )
  } catch (err) {
    // Expected error, ignore it
  }

  // Just check it has the username
  ok(firstMessage.includes('n=testuser'), 'Initial message should include username')
})

// Test special character escaping in username
test('authenticate should escape special characters in username', async () => {
  let firstMessage: string = ''

  // Replace the saslAuthenticateV2 function to catch the first message
  function api (_: Connection, payload: Buffer | null, callback: CallbackWithPromise<SaslAuthenticateResponse>) {
    firstMessage = payload!.toString()

    // Throw error to stop the authentication process
    callback(new Error('Stop the test early'))
  }

  const mockConnection = {}

  // Call authenticate with special characters in username, expecting it to fail
  try {
    await authenticate(
      api as unknown as saslAuthenticateV2.SASLAuthenticationAPI,
      mockConnection as any,
      'SHA-256',
      'user=with,chars',
      'testpass'
    )
  } catch (err) {
    // Expected error, ignore it
  }

  // Verify special characters are escaped
  const escapedEqual = '=3D' // = becomes =3D
  const escapedComma = '=2C' // , becomes =2C
  ok(firstMessage.includes(escapedEqual), 'Equal sign should be escaped')
  ok(firstMessage.includes(escapedComma), 'Comma should be escaped')
})

// Test error handling for server nonce mismatch
test('authenticate should check server nonce starts with client nonce', async () => {
  // Replace with implementation that returns invalid nonce
  function api (_: Connection, _payload: Buffer | null, callback: CallbackWithPromise<SaslAuthenticateResponse>) {
    // First call - return server response with different nonce
    callback(null, {
      errorCode: 0,
      errorMessage: null,
      authBytes: Buffer.from('r=different-nonce,s=c2FsdA==,i=4096'),
      sessionLifetimeMs: 3600000n
    })
  }

  const mockConnection = {}

  // Should throw appropriate error
  await rejects(
    async () => {
      await authenticate(
        api as unknown as saslAuthenticateV2.SASLAuthenticationAPI,
        mockConnection as any,
        'SHA-256',
        'testuser',
        'testpass'
      )
    },
    (err: Error) => {
      strictEqual(err instanceof AuthenticationError, true)
      strictEqual(err.message, 'Server nonce does not start with client nonce.')
      return true
    }
  )
})

// Test handling of error messages from the server
test('authenticate should handle server error messages', async () => {
  // Mock function with two different responses
  let callCount = 0

  // Replace with implementation that returns error in second response
  function api (_: Connection, payload: Buffer | null, callback: CallbackWithPromise<SaslAuthenticateResponse>) {
    callCount++

    if (callCount === 1) {
      // First call - normal response with a nonce that matches client-nonce
      // Extract client nonce from payload (format: "n,,n=user,r=client-nonce")
      const clientNonce = payload!.toString().split('r=')[1]

      callback(null, {
        errorCode: 0,
        errorMessage: null,
        authBytes: Buffer.from(`r=${clientNonce}1234,s=c2FsdA==,i=4096`),
        sessionLifetimeMs: 3600000n
      })
    } else {
      // Second call - return error
      callback(null, {
        errorCode: 0,
        errorMessage: null,
        authBytes: Buffer.from('e=Authentication failed'),
        sessionLifetimeMs: 3600000n
      })
    }
  }

  const mockConnection = {}

  // Should throw with server's error message
  await rejects(
    async () => {
      await authenticate(
        api as unknown as saslAuthenticateV2.SASLAuthenticationAPI,
        mockConnection as any,
        'SHA-256',
        'testuser',
        'testpass'
      )
    },
    (err: Error) => {
      strictEqual(err instanceof AuthenticationError, true)
      strictEqual(err.message, 'Authentication failed')
      return true
    }
  )
})

test('authenticate should handle server failures', async () => {
  // Mock function with two different responses
  let callCount = 0

  // Replace with implementation that returns error in second response
  function api (_: Connection, payload: Buffer | null, callback: CallbackWithPromise<SaslAuthenticateResponse>) {
    callCount++

    if (callCount === 1) {
      // First call - normal response with a nonce that matches client-nonce
      // Extract client nonce from payload (format: "n,,n=user,r=client-nonce")
      const clientNonce = payload!.toString().split('r=')[1]

      callback(null, {
        errorCode: 0,
        errorMessage: null,
        authBytes: Buffer.from(`r=${clientNonce}1234,s=c2FsdA==,i=4096`),
        sessionLifetimeMs: 3600000n
      })
    } else {
      // Second call - return error
      callback(new Error('Authentication failed'))
    }
  }

  const mockConnection = {}

  // Should throw with server's error message
  await rejects(
    async () => {
      await authenticate(
        api as unknown as saslAuthenticateV2.SASLAuthenticationAPI,
        mockConnection as any,
        'SHA-256',
        'testuser',
        'testpass'
      )
    },
    (err: Error) => {
      strictEqual(err instanceof AuthenticationError, true)
      strictEqual(err.message, 'SASL authentication failed.')
      return true
    }
  )
})

// Test validate server signature
test('authenticate should check server signature validity', async () => {
  // Mock function with two different responses
  let callCount = 0

  // Replace with implementation that returns invalid server signature
  function api (_: Connection, payload: Buffer | null, callback: CallbackWithPromise<SaslAuthenticateResponse>) {
    callCount++

    if (callCount === 1) {
      // First call - normal response with a nonce that matches client-nonce
      // Extract client nonce from payload
      const clientNonce = payload!.toString().split('r=')[1]

      callback(null, {
        errorCode: 0,
        errorMessage: null,
        authBytes: Buffer.from(`r=${clientNonce}1234,s=c2FsdA==,i=4096`),
        sessionLifetimeMs: 3600000n
      })
    } else {
      // Second call - return invalid signature
      callback(null, {
        errorCode: 0,
        errorMessage: null,
        // v= is the server signature verification - incorrect value
        authBytes: Buffer.from('v=invalidSignature'),
        sessionLifetimeMs: 3600000n
      })
    }
  }

  const mockConnection = {}

  // Should throw about invalid server signature
  await rejects(
    async () => {
      await authenticate(
        api as unknown as saslAuthenticateV2.SASLAuthenticationAPI,
        mockConnection as any,
        'SHA-256',
        'testuser',
        'testpass'
      )
    },
    (err: Error) => {
      strictEqual(err instanceof AuthenticationError, true)
      strictEqual(err.message, 'Invalid server signature.')
      return true
    }
  )
})

test('authenticate should return the last response on successful authentication', async () => {
  let callsCount = 0
  let hmacCounts = 0

  let serverSignature: Buffer

  function api (_: Connection, payload: Buffer | null, callback: CallbackWithPromise<SaslAuthenticateResponse>) {
    callsCount++

    if (callsCount === 1) {
      callback(null, {
        errorCode: 0,
        errorMessage: null,
        authBytes: Buffer.from(
          `s=${randomBytes(10).toString('base64')},i=4096,r=${payload!.toString().split('r=')[1]}`
        ),
        sessionLifetimeMs: 3600000n
      })
    } else {
      callback(null, {
        errorCode: 0,
        errorMessage: null,
        authBytes: Buffer.from(`v=${serverSignature.toString('base64')}`),
        sessionLifetimeMs: 3600000n
      })
    }
  }

  const mockConnection = {} as Connection

  // Call authenticate with any parameters, our mock will bypass all checks
  const response = await scramShaModule.authenticate(
    api as unknown as saslAuthenticateV2.SASLAuthenticationAPI,
    mockConnection,
    'SHA-256',
    'testuser',
    'testpass',
    {
      ...defaultCrypto,
      hmac (definition: ScramAlgorithmDefinition, key: Buffer, data: string | Buffer) {
        const computed = defaultCrypto.hmac(definition, key, data)

        hmacCounts++

        if (hmacCounts === 4) {
          serverSignature = computed
        }

        return computed
      }
    }
  )

  // This specifically tests lines 145-146 where no error is thrown and the lastResponse is returned
  strictEqual(response.errorCode, 0, 'Response should have errorCode 0')
  strictEqual(response.errorMessage, null, 'Response should have null errorMessage')
  ok(response.authBytes, 'Response should have authBytes')
  ok(response.sessionLifetimeMs, 'Response should have sessionLifetimeMs')
})
