import { connect, type Socket } from 'node:net'
import type { TestContext } from 'node:test'
import type { SocketFactory } from '../../src/index.ts'

// Plaintext only: with tls set, the bytes on the socket are encrypted and no frame can be read.

export interface BrokerFaultOptions {
  // How many times the rule applies, once by default
  times?: number
  // 'host:port' as passed to the socketFactory: the rule only applies to the connections to that broker
  broker?: string
}

type FaultKind = 'closeOnRequest' | 'dropResponse' | 'holdResponse'

interface Rule {
  kind: FaultKind
  apiKey: number
  times: number
  broker?: string
  held: Set<BrokerConnection>
}

interface BrokerConnection {
  socket: Socket
  broker: string
  // correlationId -> apiKey of the requests sent on the connection
  apiKeys: Map<number, number>
  // The held response followed by every later frame, until the release
  held?: Buffer[]
  release: () => void
}

// A chunk can hold part of a frame or several frames
function readFrames (handle: (frame: Buffer) => void): (chunk: Uint8Array) => void {
  let pending = Buffer.alloc(0)

  return chunk => {
    pending = Buffer.concat([pending, chunk])

    while (pending.length >= 4 && pending.length >= 4 + pending.readInt32BE(0)) {
      const size = 4 + pending.readInt32BE(0)
      handle(pending.subarray(0, size))
      pending = pending.subarray(size)
    }
  }
}

export function createBrokerFaults (t: TestContext) {
  const rules: Rule[] = []
  const connections = new Set<BrokerConnection>()

  function addRule (kind: FaultKind, apiKey: number, options: BrokerFaultOptions = {}): Rule {
    const rule = { kind, apiKey, times: options.times ?? 1, broker: options.broker, held: new Set<BrokerConnection>() }
    rules.push(rule)
    return rule
  }

  function takeRule (kind: FaultKind, apiKey: number | undefined, connection: BrokerConnection): Rule | undefined {
    const rule = rules.find(
      rule =>
        rule.kind === kind &&
        rule.apiKey === apiKey &&
        rule.times > 0 &&
        (rule.broker ?? connection.broker) === connection.broker
    )

    if (rule) {
      rule.times--
    }

    return rule
  }

  // The client writes a request in several chunks: only complete frames are forwarded
  function patchWrite (connection: BrokerConnection): void {
    const { socket, apiKeys } = connection
    const write = socket.write
    const ready: Buffer[] = []

    const push = readFrames(frame => {
      const apiKey = frame.readInt16BE(4)
      apiKeys.set(frame.readInt32BE(8), apiKey)

      if (socket.destroyed) {
        return
      }

      if (takeRule('closeOnRequest', apiKey, connection)) {
        socket.destroy()
      } else {
        ready.push(frame)
      }
    })

    socket.write = function (this: Socket, chunk: Uint8Array, ...args: unknown[]): boolean {
      push(chunk)
      // Once destroyed, the socket fails the callback as it does for any write after a close
      return Reflect.apply(write, this, [Buffer.concat(ready.splice(0)), args.find(arg => typeof arg === 'function')])
    } as typeof socket.write
  }

  function patchData (connection: BrokerConnection): void {
    const { socket, apiKeys } = connection
    const emit = socket.emit
    const deliver = (frame: Buffer) => Reflect.apply(emit, socket, ['data', frame])

    const onFrame = (frame: Buffer): void => {
      if (socket.destroyed) {
        return
      } else if (connection.held) {
        connection.held.push(frame)
        return
      }

      const correlationId = frame.readInt32BE(4)
      const apiKey = apiKeys.get(correlationId)
      apiKeys.delete(correlationId)

      if (takeRule('dropResponse', apiKey, connection)) {
        socket.destroy()
        return
      }

      const hold = takeRule('holdResponse', apiKey, connection)

      if (hold) {
        connection.held = [frame]
        hold.held.add(connection)
      } else {
        deliver(frame)
      }
    }

    connection.release = () => {
      const [first, ...rest] = connection.held ?? []
      connection.held = undefined

      if (first && !socket.destroyed) {
        deliver(first)
        rest.forEach(onFrame)
      }
    }

    const push = readFrames(onFrame)

    socket.emit = function (this: Socket, event: string | symbol, ...args: unknown[]): boolean {
      if (event !== 'data') {
        return Reflect.apply(emit, this, [event, ...args])
      }

      push(args[0] as Buffer)
      return true
    } as typeof socket.emit
  }

  const socketFactory: SocketFactory = ({ host, port, signal }) => {
    const socket = connect({ host, port, signal })
    const connection: BrokerConnection = { socket, broker: `${host}:${port}`, apiKeys: new Map(), release () {} }

    patchWrite(connection)
    patchData(connection)
    connections.add(connection)

    socket.once('close', () => {
      connections.delete(connection)
      connection.held = undefined
    })

    return socket
  }

  function closeAll (): void {
    for (const { socket } of connections) {
      socket.destroy()
    }
  }

  function release (rule: Rule): void {
    rule.times = 0
    rule.held.forEach(connection => connection.release())
    rule.held.clear()
  }

  // This runs before the clients close: they must close without faults or held responses
  t.after(() => rules.splice(0).forEach(release))
  // This runs after every hook, even a failed one
  t.signal.addEventListener('abort', closeAll)

  return {
    socketFactory,
    closeAll,

    // The request never reaches the broker: the connection is closed instead
    closeOnRequest (apiKey: number, options?: BrokerFaultOptions): void {
      addRule('closeOnRequest', apiKey, options)
    },

    // The broker handles the request, then its response is discarded and the connection is closed
    dropResponse (apiKey: number, options?: BrokerFaultOptions): void {
      addRule('dropResponse', apiKey, options)
    },

    // The response, and every later frame on the same connection, is delivered on release()
    holdResponse (apiKey: number, options?: BrokerFaultOptions): { release (): void } {
      const rule = addRule('holdResponse', apiKey, options)
      return { release: () => release(rule) }
    }
  }
}
