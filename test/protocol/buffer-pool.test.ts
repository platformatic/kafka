import { notStrictEqual, ok, strictEqual } from 'node:assert'
import test from 'node:test'
import {
  acquireBuffer,
  clearBufferPool,
  idlePooledBytes,
  MAX_IDLE_POOLED_BYTES,
  MAX_POOLED_BUFFER_SIZE,
  MIN_POOLED_BUFFER_SIZE,
  releaseBuffer
} from '../../src/protocol/buffer-pool.ts'

test('acquireBuffer should return a buffer of the requested size', () => {
  clearBufferPool()

  for (const size of [0, 1, MIN_POOLED_BUFFER_SIZE - 1, MIN_POOLED_BUFFER_SIZE, 10000, 65536, 65537, 1 << 21]) {
    strictEqual(acquireBuffer(size).length, size)
  }
})

test('acquireBuffer should reuse the memory of a released buffer of the same size class', () => {
  clearBufferPool()

  const first = acquireBuffer(40000)
  const memory = first.buffer
  strictEqual(memory.byteLength, 65536)

  // A buffer which is still in use is never handed out again
  notStrictEqual(acquireBuffer(40000).buffer, memory)

  releaseBuffer(first)
  strictEqual(idlePooledBytes(), 65536)

  // Another size class does not use it
  notStrictEqual(acquireBuffer(70000).buffer, memory)
  strictEqual(idlePooledBytes(), 65536)

  const second = acquireBuffer(50000)
  strictEqual(second.buffer, memory)
  strictEqual(second.length, 50000)
  strictEqual(idlePooledBytes(), 0)
})

test('acquireBuffer should not pool small and very large buffers', () => {
  clearBufferPool()

  for (const size of [100, MIN_POOLED_BUFFER_SIZE - 1, MAX_POOLED_BUFFER_SIZE + 1]) {
    const buffer = acquireBuffer(size)

    releaseBuffer(buffer)
    strictEqual(idlePooledBytes(), 0)
  }

  const largest = acquireBuffer(MAX_POOLED_BUFFER_SIZE)
  releaseBuffer(largest)
  strictEqual(idlePooledBytes(), MAX_POOLED_BUFFER_SIZE)
})

test('releaseBuffer should ignore buffers which are not in use', () => {
  clearBufferPool()

  // Not acquired from the pool
  releaseBuffer(Buffer.allocUnsafeSlow(65536))
  releaseBuffer(Buffer.alloc(10))
  strictEqual(idlePooledBytes(), 0)

  // Released twice
  const buffer = acquireBuffer(65536)
  releaseBuffer(buffer)
  releaseBuffer(buffer)
  strictEqual(idlePooledBytes(), 65536)

  const first = acquireBuffer(65536)
  const second = acquireBuffer(65536)
  notStrictEqual(first.buffer, second.buffer)
})

test('releaseBuffer should ignore the other views of an acquired buffer', () => {
  clearBufferPool()

  const buffer = acquireBuffer(40000)
  releaseBuffer(buffer.subarray(0, 20000))
  releaseBuffer(Buffer.from(buffer.buffer, 0, 40000))
  strictEqual(idlePooledBytes(), 0)

  releaseBuffer(buffer)
  strictEqual(idlePooledBytes(), 65536)

  // Once the memory is in use again, the buffer it was released with cannot release it
  const again = acquireBuffer(40000)
  strictEqual(again.buffer, buffer.buffer)
  releaseBuffer(buffer)
  strictEqual(idlePooledBytes(), 0)

  releaseBuffer(again)
  strictEqual(idlePooledBytes(), 65536)
})

test('releaseBuffer should drop the buffers which exceed the idle limit', () => {
  clearBufferPool()

  const count = MAX_IDLE_POOLED_BYTES / MAX_POOLED_BUFFER_SIZE
  const buffers = []

  for (let i = 0; i < count + 2; i++) {
    buffers.push(acquireBuffer(MAX_POOLED_BUFFER_SIZE))
  }

  for (const buffer of buffers) {
    releaseBuffer(buffer)
  }

  strictEqual(idlePooledBytes(), MAX_IDLE_POOLED_BYTES)

  // A smaller buffer does not fit either
  releaseBuffer(acquireBuffer(MIN_POOLED_BUFFER_SIZE))
  strictEqual(idlePooledBytes(), MAX_IDLE_POOLED_BYTES)

  clearBufferPool()
  strictEqual(idlePooledBytes(), 0)
  ok(acquireBuffer(MAX_POOLED_BUFFER_SIZE))
})
