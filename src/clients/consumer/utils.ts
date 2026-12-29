import type { FetchResponse } from '../../apis/consumer/fetch-v17.ts'
import { findErrorBy, ResponseError } from '../../errors.ts'
import type { CommitOptions, CommitOptionsPartition } from './types.ts'

// Only streams create these requests. A caller's CommitOptions is never filtered.
// A partition that comes back during a retry belongs to a different assignment.
export class StreamCommit implements CommitOptions {
  offsets: CommitOptionsPartition[]

  constructor (offsets: CommitOptionsPartition[]) {
    this.offsets = offsets
  }

  forgetRevokedPartitions (assigned: Set<string>): void {
    this.offsets = this.offsets.filter(({ topic, partition }) => assigned.has(partitionKey(topic, partition)))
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
