/*
  A pool of the large buffers which hold the record batches of a Produce request.

  A buffer of this size is allocated outside of the JavaScript heap. Allocating a new one for each request makes
  V8 run a full garbage collection every few requests, and the memory which was freed is only returned afterwards.

  A buffer is acquired when a batch is encoded and released by the connection once the socket has written it.
  A buffer which is never released is not tracked by the pool and it is simply garbage collected, so that
  releasing is an optimization and never a requirement.
*/

// Smaller buffers are cheap to allocate, and the smallest ones already come from the pool of Node.js
export const MIN_POOLED_BUFFER_SIZE = 8192
// Larger buffers are allocated and never kept
export const MAX_POOLED_BUFFER_SIZE = 1 << 20
// How many bytes of buffers which are not in use can be kept. Once reached, released buffers are dropped.
export const MAX_IDLE_POOLED_BYTES = 4 * (1 << 20)

const MIN_CLASS = 13 // 2^13 is MIN_POOLED_BUFFER_SIZE
const MAX_CLASS = 20 // 2^20 is MAX_POOLED_BUFFER_SIZE

/*
  A buffer handed out by the pool is a view of a pooled one, and each of the two references the other while it
  is in use. Only the view which was handed out last can release its memory, which makes a second release, or
  the release of any other view, a no-op. Nothing else references the two, so they are collected together if
  the buffer is never released.

  The references are not enumerable so that the buffers still compare as equal to any other one with the same
  content, for instance with deepStrictEqual.
*/
const kPooled = Symbol('plt.kafka.bufferPool.pooled')
const kLease = Symbol('plt.kafka.bufferPool.lease')

type Pooled = Buffer & { [kLease]?: Buffer }
type Lease = Buffer & { [kPooled]?: Pooled }

const idle: Pooled[][] = []
for (let i = MIN_CLASS; i <= MAX_CLASS; i++) {
  idle.push([])
}

let idleBytes = 0

/*
  Returns a buffer of the requested size, whose content is not initialized.

  Its memory can be longer than the buffer, so buffer.buffer and buffer.byteOffset must not be used to
  infer its size.
*/
export function acquireBuffer (size: number): Buffer {
  if (size < MIN_POOLED_BUFFER_SIZE || size > MAX_POOLED_BUFFER_SIZE) {
    return Buffer.allocUnsafe(size)
  }

  // Buffers are pooled by the smallest power of two which can hold them
  const sizeClass = 32 - Math.clz32(size - 1)
  let pooled = idle[sizeClass - MIN_CLASS].pop()

  if (pooled) {
    idleBytes -= pooled.length
  } else {
    pooled = Buffer.allocUnsafeSlow(1 << sizeClass) as Pooled
    Object.defineProperty(pooled, kLease, { value: undefined, writable: true })
  }

  const lease = pooled.subarray(0, size) as Lease
  Object.defineProperty(lease, kPooled, { value: pooled, writable: true })
  pooled[kLease] = lease

  return lease
}

/*
  Gives a buffer back to the pool. The caller must not use the buffer, or any view of it, afterwards.

  Anything which is not a buffer returned by acquireBuffer and not yet released, including a view of one, is
  ignored.
*/
export function releaseBuffer (buffer: Buffer): void {
  const pooled = (buffer as Lease)[kPooled]

  if (!pooled || pooled[kLease] !== buffer) {
    return
  }

  pooled[kLease] = undefined
  ;(buffer as Lease)[kPooled] = undefined

  if (idleBytes + pooled.length > MAX_IDLE_POOLED_BYTES) {
    return
  }

  idleBytes += pooled.length
  idle[32 - Math.clz32(pooled.length - 1) - MIN_CLASS].push(pooled)
}

export function idlePooledBytes (): number {
  return idleBytes
}

// Drops all the buffers which are not in use
export function clearBufferPool (): void {
  for (const buffers of idle) {
    buffers.length = 0
  }

  idleBytes = 0
}
