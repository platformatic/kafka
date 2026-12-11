import { createHash, createHmac, pbkdf2, randomBytes } from 'node:crypto'
import { promisify } from 'node:util'
import { createPromisifiedCallback, kCallbackPromise, type CallbackWithPromise } from '../../apis/callbacks.ts'
import { type SASLAuthenticationAPI, type SaslAuthenticateResponse } from '../../apis/security/sasl-authenticate-v2.ts'
import { AuthenticationError } from '../../errors.ts'
import { type Connection, type CredentialProvider } from '../../network/connection.ts'
import { getCredential } from './utils.ts'

const GS2_HEADER = 'n,,'
const GS2_HEADER_BASE64 = Buffer.from(GS2_HEADER).toString('base64')
const HMAC_CLIENT_KEY = 'Client Key'
const HMAC_SERVER_KEY = 'Server Key'
const PARAMETERS_PARSER = /([^=]+)=([^,]*)/

export interface ScramAlgorithmDefinition {
  keyLength: number
  algorithm: string
  minIterations: number
  maxIterations: number
}

export interface ScramCryptoModule {
  h: (definition: ScramAlgorithmDefinition, data: string | Buffer) => Buffer
  hi: (definition: ScramAlgorithmDefinition, password: string, salt: Buffer, iterations: number) => Promise<Buffer>
  hmac: (definition: ScramAlgorithmDefinition, key: Buffer, data: string | Buffer) => Buffer
  xor: (a: Buffer, b: Buffer) => Buffer
}

export const ScramAlgorithms = {
  'SHA-256': {
    id: 'SHA-256',
    keyLength: 32,
    algorithm: 'sha256',
    minIterations: 4096,
    maxIterations: 16384
  },
  'SHA-512': {
    id: 'SHA-512',
    keyLength: 64,
    algorithm: 'sha512',
    minIterations: 4096,
    maxIterations: 16384
  }
} as const
export type ScramAlgorithm = keyof typeof ScramAlgorithms

export function createNonce (): string {
  return randomBytes(16).toString('base64url')
}

export function sanitizeString (str: string): string {
  return str.replaceAll('=', '=3D').replace(',', '=2C')
}

export function parseParameters (data: Buffer): Record<string, string> {
  const original = data.toString('utf-8')

  const parsed = original.split(',').map(parameter => {
    const match = parameter.match(PARAMETERS_PARSER)

    if (!match) {
      throw new AuthenticationError(`Malformed SCRAM parameter: ${parameter}`)
    }

    return match.slice(1, 3)
  })

  return {
    __original: original,
    ...Object.fromEntries(parsed)
  }
}

// h, hi, hmac and xor, are defined in https://datatracker.ietf.org/doc/html/rfc5802#section-2.2
export function h (definition: ScramAlgorithmDefinition, data: string | Buffer): Buffer {
  return createHash(definition.algorithm).update(data).digest()
}

const pbkdf2Async = promisify(pbkdf2)

export function hi (
  definition: ScramAlgorithmDefinition,
  password: string,
  salt: Buffer,
  iterations: number
): Promise<Buffer> {
  return pbkdf2Async(password, salt, iterations, definition.keyLength, definition.algorithm)
}

export function hmac (definition: ScramAlgorithmDefinition, key: Buffer, data: string | Buffer): Buffer {
  return createHmac(definition.algorithm, key).update(data).digest()
}

export function xor (a: Buffer, b: Buffer): Buffer {
  if (a.byteLength !== b.byteLength) {
    throw new AuthenticationError('Buffers must have the same length.')
  }

  const result = Buffer.allocUnsafe(a.length)

  for (let i = 0; i < a.length; i++) {
    result[i] = a[i] ^ b[i]
  }

  return result
}

export const defaultCrypto: ScramCryptoModule = {
  h,
  hi,
  hmac,
  xor
}

function performAuthentication (
  connection: Connection,
  algorithm: ScramAlgorithm,
  definition: ScramAlgorithmDefinition,
  authenticateAPI: SASLAuthenticationAPI,
  crypto: ScramCryptoModule,
  username: string,
  password: string,
  callback: CallbackWithPromise<SaslAuthenticateResponse>
) {
  const { h, hi, hmac, xor } = crypto

  const clientNonce = createNonce()
  const clientFirstMessageBare = `n=${sanitizeString(username)},r=${clientNonce}`

  // First of all, send the first message
  authenticateAPI(connection, Buffer.from(`${GS2_HEADER}${clientFirstMessageBare}`), (error, firstResponse) => {
    if (error) {
      callback(new AuthenticationError('SASL authentication failed.', { cause: error }))
      return
    }

    const firstData = parseParameters(firstResponse!.authBytes)

    // Extract some parameters
    const salt = Buffer.from(firstData.s, 'base64')
    const iterations = Number(firstData.i)
    const serverNonce = firstData.r
    const serverFirstMessage = firstData.__original

    // Validate response
    if (!serverNonce.startsWith(clientNonce)) {
      callback(new AuthenticationError('Server nonce does not start with client nonce.'))
      return
    } else if (!/^\d+$/.test(firstData.i) || !Number.isInteger(iterations)) {
      callback(new AuthenticationError(`Invalid SCRAM iteration count: ${firstData.i}`))
      return
    } else if (definition.minIterations > iterations) {
      callback(
        new AuthenticationError(
          `Algorithm ${algorithm} requires at least ${definition.minIterations} iterations, while ${iterations} were requested.`
        )
      )

      return
    } else if (iterations > definition.maxIterations) {
      callback(
        new AuthenticationError(
          `Algorithm ${algorithm} allows at most ${definition.maxIterations} iterations, while ${iterations} were requested.`
        )
      )

      return
    }

    // SaltedPassword  := Hi(Normalize(password), salt, i)
    // ClientKey       := HMAC(SaltedPassword, "Client Key")
    // StoredKey       := H(ClientKey)
    // AuthMessage     := ClientFirstMessageBare + "," ServerFirstMessage + "," + ClientFinalMessageWithoutProof
    // ClientSignature := HMAC(StoredKey, AuthMessage)
    // ClientProof     := ClientKey XOR ClientSignature
    // ServerKey       := HMAC(SaltedPassword, "Server Key")
    // ServerSignature := HMAC(ServerKey, AuthMessage)
    hi(definition, password, salt, iterations)
      .then(saltedPassword => {
        const clientKey = hmac(definition, saltedPassword, HMAC_CLIENT_KEY)
        const storedKey = h(definition, clientKey)
        const clientFinalMessageWithoutProof = `c=${GS2_HEADER_BASE64},r=${serverNonce}`
        const authMessage = `${clientFirstMessageBare},${serverFirstMessage},${clientFinalMessageWithoutProof}`
        const clientSignature = hmac(definition, storedKey, authMessage)
        const clientProof = xor(clientKey, clientSignature)
        const serverKey = hmac(definition, saltedPassword, HMAC_SERVER_KEY)
        const serverSignature = hmac(definition, serverKey, authMessage)

        authenticateAPI(
          connection,
          Buffer.from(`${clientFinalMessageWithoutProof},p=${clientProof.toString('base64')}`),
          (error, lastResponse) => {
            if (error) {
              callback(new AuthenticationError('SASL authentication failed.', { cause: error }))
              return
            }

            // Send the last message to the server
            const lastData = parseParameters(lastResponse!.authBytes)

            if (lastData.e) {
              callback(new AuthenticationError(lastData.e))
              return
            } else if (lastData.v !== serverSignature.toString('base64')) {
              callback(new AuthenticationError('Invalid server signature.'))
              return
            }

            callback(null, lastResponse)
          }
        )
      })
      /* c8 ignore next 3 - Hard to test */
      .catch(error => {
        callback(new AuthenticationError('SASL authentication failed.', { cause: error }))
      })
  })
}

// Implements https://datatracker.ietf.org/doc/html/rfc5802#section-9
export function authenticate (
  authenticateAPI: SASLAuthenticationAPI,
  connection: Connection,
  algorithm: ScramAlgorithm,
  usernameProvider: string | CredentialProvider,
  passwordProvider: string | CredentialProvider,
  crypto: ScramCryptoModule,
  callback: CallbackWithPromise<SaslAuthenticateResponse>
): void
export function authenticate (
  authenticateAPI: SASLAuthenticationAPI,
  connection: Connection,
  algorithm: ScramAlgorithm,
  usernameProvider: string | CredentialProvider,
  passwordProvider: string | CredentialProvider,
  crypto?: ScramCryptoModule
): Promise<SaslAuthenticateResponse>
export function authenticate (
  authenticateAPI: SASLAuthenticationAPI,
  connection: Connection,
  algorithm: ScramAlgorithm,
  usernameProvider: string | CredentialProvider,
  passwordProvider: string | CredentialProvider,
  crypto: ScramCryptoModule = defaultCrypto,
  callback?: CallbackWithPromise<SaslAuthenticateResponse>
): void | Promise<SaslAuthenticateResponse> {
  if (!callback) {
    callback = createPromisifiedCallback<SaslAuthenticateResponse>()
  }

  const definition = ScramAlgorithms[algorithm]

  if (!definition) {
    throw new AuthenticationError(`Unsupported SCRAM algorithm ${algorithm}`)
  }

  getCredential(`SASL/SCRAM-${algorithm} username`, usernameProvider, (error, username) => {
    if (error) {
      callback!(error)
      return
    }

    getCredential(`SASL/SCRAM-${algorithm} password`, passwordProvider, (error, password) => {
      if (error) {
        callback!(error)
        return
      }

      performAuthentication(connection, algorithm, definition, authenticateAPI, crypto, username!, password!, callback)
    })
  })

  return callback[kCallbackPromise]
}
