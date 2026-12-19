import type { FetchResponse } from '../../apis/consumer/fetch-v17.ts'
import { findErrorBy, ResponseError } from '../../errors.ts'
import type { CommitOptions, CommitOptionsPartition } from './types.ts'

// A commit can outlive a revocation. Keep the original request intact for diagnostics,
// but only retry and acknowledge offsets whose assignment survived the rebalance.
const retainedOffsets = new WeakMap<CommitOptions, CommitOptionsPartition[]>()

export function currentCommitOffsets (request: CommitOptions): CommitOptionsPartition[] {
  return retainedOffsets.get(request) ?? request.offsets
}

export function forgetRevokedOffsets (request: CommitOptions, assigned: Set<string>): void {
  const offsets = currentCommitOffsets(request)
  const kept = offsets.filter(({ topic, partition }) => assigned.has(partitionKey(topic, partition)))
  if (kept.length !== offsets.length) {
    retainedOffsets.set(request, kept)
  }
}

export function recoverableFetchResponse (error: Error | null): FetchResponse | undefined {
  const latest = findErrorBy<ResponseError>(error, 'code', ResponseError.code, { latestAttempt: true })
  const response = latest?.response as FetchResponse | undefined

  // Only partition-local unknown server errors can be treated as empty partitions.
  if (
    response?.errorCode === 0 &&
    response.responses.some(topic => topic.partitions.some(partition => partition.errorCode === -1)) &&
    response.responses.every(topic =>
      topic.partitions.every(partition => partition.errorCode === 0 || partition.errorCode === -1))
  ) {
    return response
  }
}

export function partitionKey (topic: string, partition: number): string {
  return `${topic}:${partition}`
}

export function nextFetchEpoch (epoch: number): number {
  if (epoch < 0) {
    return 0
  }

  return epoch >= 0x7fffffff ? 1 : epoch + 1
}
