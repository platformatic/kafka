import { consumerHandlesChannel, createDiagnosticContext } from '../../diagnostic.ts'
import { UserError } from '../../errors.ts'
import type { Message } from '../../protocol/records.ts'
import { kPendingCommitTargets } from '../../symbols.ts'
import type { Base } from '../base/base.ts'
import { partitionKey } from './utils.ts'

export const MessagesProcessOrderings = {
  PARTITION: 'partition',
  KEY: 'key',
  NONE: 'none'
} as const
export const allowedMessagesProcessOrderings = Object.values(MessagesProcessOrderings) as MessagesProcessOrderingValue[]

export type MessagesProcessOrdering = keyof typeof MessagesProcessOrderings
export type MessagesProcessOrderingValue = (typeof MessagesProcessOrderings)[keyof typeof MessagesProcessOrderings]

export interface MessagesProcessOptions {
  concurrency?: number
  ordering?: MessagesProcessOrderingValue
}

export type MessagesProcessHandler<Key, Value, HeaderKey, HeaderValue> = (
  message: Message<Key, Value, HeaderKey, HeaderValue>
) => void | Promise<void>

export interface ProcessableStream {
  [kPendingCommitTargets]?: Map<string, bigint>
  consumer: Base
  readableHighWaterMark: number
  iterator (options: { destroyOnReturn: boolean }): AsyncIterableIterator<unknown>
  close (): Promise<void>
}

function noop (): void {}

// Records read ahead of the handlers, so that a key or partition which is busy does not stop the others
const minimumPending = 64
const pendingPerHandler = 4

interface Track<Key, Value, HeaderKey, HeaderValue> {
  entries: Entry<Key, Value, HeaderKey, HeaderValue>[]
  head: number
  lanes: Map<string, Entry<Key, Value, HeaderKey, HeaderValue>[]>
  // The last message below which every message is done, which is the one to commit
  committable?: Message<Key, Value, HeaderKey, HeaderValue>
}

interface Entry<Key, Value, HeaderKey, HeaderValue> {
  message: Message<Key, Value, HeaderKey, HeaderValue>
  key: string
  track: Track<Key, Value, HeaderKey, HeaderValue>
  lane: string | undefined
  done: boolean
}

export function validateMessagesProcessOptions (options: MessagesProcessOptions): Required<MessagesProcessOptions> {
  const concurrency = options.concurrency ?? 1
  const ordering = options.ordering ?? MessagesProcessOrderings.PARTITION

  if (!Number.isSafeInteger(concurrency) || concurrency < 1) {
    throw new UserError('/concurrency must be a positive integer.')
  }

  if (!allowedMessagesProcessOrderings.includes(ordering)) {
    throw new UserError(`/ordering must be one of: ${allowedMessagesProcessOrderings.join(', ')}.`)
  }

  return { concurrency, ordering }
}

// The identity of a key for the ordering. Keys which have none are ordered with their partition.
function keyIdentity (key: unknown): string | undefined {
  if (key === null || typeof key === 'undefined') {
    return undefined
  }

  if (typeof key === 'string') {
    return 's' + key
  }

  if (key instanceof Uint8Array) {
    return key.byteLength === 0
      ? undefined
      : 'b' + Buffer.from(key.buffer, key.byteOffset, key.byteLength).toString('latin1')
  }

  if (typeof key === 'number' || typeof key === 'bigint' || typeof key === 'boolean') {
    return 'p' + String(key)
  }

  return 'j' + JSON.stringify(key)
}

/*
  Runs the handler for the records of a stream, up to concurrency at a time.

  The ordering decides which records wait for each other: the records of a partition, or the records of a partition
  with the same key, or none. A record starts when the previous one in its lane is done.

  Each partition commits through the last record below which every record is done, so a record is never committed
  while an earlier one of its partition is still being handled. If the process fails before a commit succeeds, the
  records after the commit are delivered again.
*/
export class MessagesProcessor<Key, Value, HeaderKey, HeaderValue> {
  #stream: ProcessableStream
  #handler: MessagesProcessHandler<Key, Value, HeaderKey, HeaderValue>
  #concurrency: number
  #ordering: MessagesProcessOrderingValue
  #maxPending: number
  #maxStarvedPending: number
  #isAssigned: (topic: string, partition: number) => boolean
  #tracks: Map<string, Track<Key, Value, HeaderKey, HeaderValue>>
  #runnable: Entry<Key, Value, HeaderKey, HeaderValue>[]
  #runnableHead: number
  #inflight: number
  #pending: number
  #commits: number
  #failure: Error | undefined
  #wake: (() => void) | undefined
  #fail: (() => void) | undefined

  constructor (
    stream: ProcessableStream,
    handler: MessagesProcessHandler<Key, Value, HeaderKey, HeaderValue>,
    options: Required<MessagesProcessOptions>,
    isAssigned: (topic: string, partition: number) => boolean
  ) {
    this.#stream = stream
    this.#handler = handler
    this.#concurrency = options.concurrency
    this.#ordering = options.ordering
    this.#maxPending = Math.max(minimumPending, options.concurrency * pendingPerHandler)
    // While every message read waits behind a busy lane and a handler is free, reading goes on up to the buffer of the
    // stream, which holds messages of every partition of a fetch
    this.#maxStarvedPending = Math.max(this.#maxPending, stream.readableHighWaterMark)
    this.#isAssigned = isAssigned
    this.#tracks = new Map()
    this.#runnable = []
    this.#runnableHead = 0
    this.#inflight = 0
    this.#pending = 0
    this.#commits = 0
  }

  async run (isRevoked?: (message: unknown) => boolean): Promise<void> {
    const iterator = this.#stream.iterator({ destroyOnReturn: false })

    try {
      while (!this.#failure) {
        // A failure must not wait for the next message, which may never come
        const next = iterator.next()

        // Not Promise.race() with a promise which lives as long as the run: each race would add a reaction to it, and
        // every message read would be retained until the end
        const { promise, resolve, reject } = Promise.withResolvers<Awaited<typeof next> | void>()
        this.#fail = resolve
        next.then(resolve, reject)
        const result = await promise

        if (!result || this.#failure) {
          next.catch(noop)
          break
        }

        if (result.done) {
          break
        }

        // The Readable can still contain messages from a previous assignment of this partition.
        if (isRevoked?.(result.value)) {
          continue
        }

        this.#accept(result.value as Message<Key, Value, HeaderKey, HeaderValue>)

        while (!this.#failure && this.#pending >= this.#maxPending && !this.#starved()) {
          await this.#sleep()
        }
      }
    } catch (error) {
      this.#setFailure(error as Error)
    }

    // After a failure the records which did not start are left to the next delivery
    while ((this.#failure ? this.#inflight : this.#pending) > 0 || this.#commits > 0) {
      await this.#sleep()
    }

    if (this.#failure) {
      try {
        await this.#stream.close()
      } catch {
        // The failure of the handler is the one which is reported
      }

      throw this.#failure
    }
  }

  forgetRevokedPartitions (assigned: Set<string>): void {
    for (const key of this.#tracks.keys()) {
      if (!assigned.has(key)) {
        this.#forgetTrack(key)
      }
    }
  }

  #forgetTrack (key: string): void {
    const track = this.#tracks.get(key)
    if (!track) {
      return
    }

    this.#tracks.delete(key)
    track.entries.length = 0
    track.committable = undefined

    let dropped = 0
    for (const waiting of track.lanes.values()) {
      dropped += waiting.length
    }
    track.lanes.clear()

    if (dropped > 0) {
      this.#pending -= dropped
      this.#notify()
    }
  }

  #accept (message: Message<Key, Value, HeaderKey, HeaderValue>): void {
    const key = partitionKey(message.topic, message.partition)

    // Buffered before its partition was revoked: the next owner starts from the committed offset
    if (!this.#isAssigned(message.topic, message.partition)) {
      this.#forgetTrack(key)
      return
    }

    let track = this.#tracks.get(key)
    if (!track) {
      track = {
        entries: [],
        head: 0,
        lanes: new Map()
      }
      this.#tracks.set(key, track)
    }

    // A revocation waits until the records read here are committed
    const targets = this.#stream[kPendingCommitTargets]
    if (targets) {
      const next = message.offset + 1n
      const target = targets.get(key)
      if (typeof target === 'undefined' || target < next) {
        targets.set(key, next)
      }
    }

    const entry: Entry<Key, Value, HeaderKey, HeaderValue> = {
      message,
      key,
      track,
      lane: this.#laneOf(message),
      done: false
    }

    track.entries.push(entry)
    this.#pending++

    if (typeof entry.lane === 'undefined') {
      this.#runnable.push(entry)
    } else {
      const waiting = track.lanes.get(entry.lane)

      if (waiting) {
        waiting.push(entry)
      } else {
        track.lanes.set(entry.lane, [])
        this.#runnable.push(entry)
      }
    }

    this.#pump()
  }

  // A handler is free, and every message read waits behind a busy lane
  #starved (): boolean {
    return (
      this.#inflight < this.#concurrency &&
      this.#runnableHead >= this.#runnable.length &&
      this.#pending < this.#maxStarvedPending
    )
  }

  #laneOf (message: Message<Key, Value, HeaderKey, HeaderValue>): string | undefined {
    if (this.#ordering === MessagesProcessOrderings.NONE) {
      return undefined
    }

    if (this.#ordering === MessagesProcessOrderings.PARTITION) {
      return ''
    }

    return keyIdentity(message.key) ?? ''
  }

  #pump (): void {
    while (!this.#failure && this.#inflight < this.#concurrency && this.#runnableHead < this.#runnable.length) {
      const entry = this.#runnable[this.#runnableHead++]

      if (this.#runnableHead > 1024 && this.#runnableHead * 2 > this.#runnable.length) {
        this.#runnable = this.#runnable.slice(this.#runnableHead)
        this.#runnableHead = 0
      }

      // Revoked while it waited: it is not handled and not committed
      if (entry.track !== this.#tracks.get(entry.key)) {
        this.#pending--
        continue
      }

      if (!this.#isAssigned(entry.message.topic, entry.message.partition)) {
        this.#forgetTrack(entry.key)
        this.#pending--
        continue
      }

      this.#start(entry)
    }
  }

  #start (entry: Entry<Key, Value, HeaderKey, HeaderValue>): void {
    this.#inflight++

    let result: void | Promise<void>
    try {
      result = consumerHandlesChannel.hasSubscribers ? this.#trace(entry.message) : this.#handler(entry.message)
    } catch (error) {
      result = Promise.reject(error)
    }

    Promise.resolve(result).then(
      () => this.#settle(entry, null),
      error => {
        this.#settle(entry, error instanceof Error ? error : new UserError('The handler failed.', { cause: error }))
      }
    )
  }

  #settle (entry: Entry<Key, Value, HeaderKey, HeaderValue>, error: Error | null): void {
    this.#inflight--
    this.#pending--

    if (error) {
      this.#setFailure(error)
    } else {
      entry.done = true
      this.#advance(entry)
    }

    this.#release(entry)
    this.#pump()
    this.#notify()
  }

  // Commits through the last record of the partition below which every record is done
  #advance (entry: Entry<Key, Value, HeaderKey, HeaderValue>): void {
    const track = entry.track

    if (track !== this.#tracks.get(entry.key)) {
      return
    }

    if (!this.#isAssigned(entry.message.topic, entry.message.partition)) {
      this.#forgetTrack(entry.key)
      return
    }

    let last: Entry<Key, Value, HeaderKey, HeaderValue> | undefined
    while (track.head < track.entries.length && track.entries[track.head].done) {
      last = track.entries[track.head++]
    }

    if (track.head > 1024 && track.head * 2 > track.entries.length) {
      track.entries = track.entries.slice(track.head)
      track.head = 0
    }

    if (last) {
      track.committable = last.message
      this.#commit(entry.key, track, last.message)
    }
  }

  #commit (
    key: string,
    track: Track<Key, Value, HeaderKey, HeaderValue>,
    message: Message<Key, Value, HeaderKey, HeaderValue>
  ): void {
    this.#commits++

    message.commit(error => {
      this.#commits--

      // A failure does not matter once the partition is revoked or a later commit is on its way. Otherwise the
      // client has already retried it, and on a closed stream of an inactive consumer it is never sent.
      if (
        error &&
        track === this.#tracks.get(key) &&
        track.committable === message &&
        this.#isAssigned(message.topic, message.partition)
      ) {
        this.#setFailure(error)
      }

      this.#notify()
    })
  }

  // The next record of the lane can start
  #release (entry: Entry<Key, Value, HeaderKey, HeaderValue>): void {
    if (typeof entry.lane === 'undefined') {
      return
    }

    const waiting = entry.track.lanes.get(entry.lane)
    if (!waiting) {
      return
    }

    const next = waiting.shift()

    if (next) {
      this.#runnable.push(next)
    } else {
      entry.track.lanes.delete(entry.lane)
    }
  }

  #setFailure (error: Error): void {
    this.#failure ??= error
    this.#fail?.()
  }

  #sleep (): Promise<void> {
    const { promise, resolve } = Promise.withResolvers<void>()
    this.#wake = resolve
    return promise
  }

  #notify (): void {
    const wake = this.#wake
    this.#wake = undefined
    wake?.()
  }

  #trace (message: Message<Key, Value, HeaderKey, HeaderValue>): Promise<void> {
    const context = createDiagnosticContext({ client: this.#stream.consumer, stream: this.#stream, message })
    return consumerHandlesChannel.tracePromise(this.#call, context, this, message)
  }

  // Always a promise: tracePromise publishes asyncStart and asyncEnd only for a promise, and not for a sync throw
  #call (message: Message<Key, Value, HeaderKey, HeaderValue>): Promise<void> {
    try {
      return Promise.resolve(this.#handler(message))
    } catch (error) {
      return Promise.reject(error)
    }
  }
}
