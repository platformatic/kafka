import { strictEqual } from 'node:assert'
import { test } from 'node:test'
import type { FetchResponse } from '../../../src/apis/consumer/fetch-v17.ts'
import { recoverableFetchResponse } from '../../../src/clients/consumer/utils.ts'
import { ResponseError } from '../../../src/errors.ts'

for (const [globalError, partitionError, recoverable] of [
  [0, -1, true],
  [-1, -1, false],
  [0, 29, false],
  [0, 1, false]
] as const) {
  test(`fetch recovery with global error ${globalError} and partition error ${partitionError}`, () => {
    const response: FetchResponse = {
      errorCode: globalError,
      sessionId: 1,
      throttleTimeMs: 0,
      responses: [{
        topicId: 'topic',
        partitions: [-1, partitionError].map((errorCode, partitionIndex) => ({
          partitionIndex,
          errorCode,
          highWatermark: 0n,
          lastStableOffset: 0n,
          logStartOffset: 0n,
          abortedTransactions: [],
          preferredReadReplica: -1,
          records: []
        }))
      }]
    }
    const error = new ResponseError(1, 17, { '/responses/0/partitions/0': [-1, null] }, response)
    strictEqual(recoverableFetchResponse(error), recoverable ? response : undefined)
  })
}
