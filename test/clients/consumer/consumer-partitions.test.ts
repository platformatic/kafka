import { deepStrictEqual, ok, strictEqual } from 'node:assert'
import { once } from 'node:events'
import { test } from 'node:test'
import {
  COOPERATIVE_STICKY_ASSIGNOR,
  type GroupPartitionsAssigner,
  MessagesStreamFallbackModes,
  MessagesStreamModes
} from '../../../src/index.ts'
import { createAdmin, createConsumer, createProducer, createTopic, waitFor } from '../../helpers.ts'

// Each member subscribes to a different topic in these tests.
const assignDisjointTopics: GroupPartitionsAssigner = (_current, members, _topics, metadata) => {
  return [...members].map(([memberId, subscription]) => ({
    memberId,
    assignments: new Map(
      subscription.topics!.map(topic => [
        topic,
        { topic, partitions: Array.from({ length: metadata.topics.get(topic)!.partitionsCount }, (_, i) => i) }
      ])
    )
  }))
}

for (const protocol of ['roundrobin', COOPERATIVE_STICKY_ASSIGNOR]) {
  test(
    `new topic partitions are assigned and consumed without another member joining (${protocol})`,
    { timeout: 30_000 },
    async t => {
      const topic = await createTopic(t, true, 2)
      const admin = createAdmin(t)
      const producer = createProducer(t)
      const consumer = createConsumer(t, {
        metadataMaxAge: 100,
        heartbeatInterval: 100
      })
      const stream = await consumer.consume({
        topics: [topic],
        protocols: [{ name: protocol, version: 1 }],
        mode: MessagesStreamModes.COMMITTED,
        fallbackMode: MessagesStreamFallbackModes.EARLIEST,
        maxWaitTime: 100
      })
      t.after(() => stream.close())

      const received = new Set<number>()
      stream.on('data', message => {
        received.add(message.partition)
      })
      await once(stream, 'fetch')
      deepStrictEqual(consumer.assignments, [{ topic, partitions: [0, 1] }])

      await admin.createPartitions({ topics: [{ name: topic, count: 4 }] })
      // Wait for the producer's broker to observe the expansion before selecting partitions.
      await waitFor(async () => {
        const metadata = await producer.metadata({ topics: [topic], forceUpdate: true })
        strictEqual(metadata.topics.get(topic)!.partitionsCount, 4)
      })
      await producer.send({
        messages: [2, 3].map(partition => ({ topic, partition, value: Buffer.from(`partition-${partition}`) }))
      })

      await waitFor(
        () => {
          deepStrictEqual(consumer.assignments, [{ topic, partitions: [0, 1, 2, 3] }])
          deepStrictEqual([...received].sort(), [2, 3])
        },
        { timeout: 10_000, interval: 50 }
      )

      // A second expansion must be compared with the most recent group assignment.
      await admin.createPartitions({ topics: [{ name: topic, count: 6 }] })
      await waitFor(async () => {
        const metadata = await producer.metadata({ topics: [topic], forceUpdate: true })
        strictEqual(metadata.topics.get(topic)!.partitionsCount, 6)
      })
      await producer.send({
        messages: [4, 5].map(partition => ({ topic, partition, value: Buffer.from(`partition-${partition}`) }))
      })
      await waitFor(
        () => {
          deepStrictEqual(consumer.assignments, [{ topic, partitions: [0, 1, 2, 3, 4, 5] }])
          deepStrictEqual([...received].sort(), [2, 3, 4, 5])
        },
        { timeout: 10_000, interval: 50 }
      )

      // Repeated refreshes of unchanged metadata must not start another rebalance.
      const generationId = consumer.generationId
      for (let i = 0; i < 5; i++) {
        await once(consumer, 'consumer:heartbeat:end')
      }
      strictEqual(consumer.generationId, generationId)
    }
  )

  test(
    `partition discovery continues while a latest-mode stream is paused (${protocol})`,
    { timeout: 30_000 },
    async t => {
      const topic = await createTopic(t, true, 2)
      const admin = createAdmin(t)
      const producer = createProducer(t)
      const consumer = createConsumer(t, {
        metadataMaxAge: 100,
        heartbeatInterval: 100,
        protocols: [{ name: protocol, version: 1 }]
      })
      const stream = await consumer.consume({ topics: [topic], maxWaitTime: 100 })
      t.after(() => stream.close())

      const received = new Set<number>()
      stream.on('data', message => {
        received.add(message.partition)
      })
      await once(stream, 'fetch')
      stream.pause()

      const refreshed = once(stream, 'offsets')
      await admin.createPartitions({ topics: [{ name: topic, count: 4 }] })
      await refreshed
      deepStrictEqual(consumer.assignments, [{ topic, partitions: [0, 1, 2, 3] }])

      // LATEST intentionally skips records written before its fallback offsets are resolved.
      await producer.send({
        messages: [2, 3].map(partition => ({ topic, partition, value: Buffer.from(`partition-${partition}`) }))
      })
      stream.resume()
      await waitFor(
        () => {
          deepStrictEqual([...received].sort(), [2, 3])
        },
        { timeout: 10_000, interval: 50 }
      )
    }
  )

  test(
    `new topic partitions are distributed across existing group members (${protocol})`,
    { timeout: 30_000 },
    async t => {
      const topic = await createTopic(t, true, 2)
      const admin = createAdmin(t)
      const options = {
        metadataMaxAge: 100,
        heartbeatInterval: 100,
        protocols: [{ name: protocol, version: 1 }]
      }
      const leader = createConsumer(t, options)
      const follower = createConsumer(t, { ...options, groupId: leader.groupId })
      leader.topics.track(topic)
      await leader.joinGroup()
      follower.topics.track(topic)
      await follower.joinGroup()
      await waitFor(
        () => {
          strictEqual(leader.assignments?.[0]?.partitions.length, 1)
          strictEqual(follower.assignments?.[0]?.partitions.length, 1)
        },
        { timeout: 10_000, interval: 50 }
      )

      await admin.createPartitions({ topics: [{ name: topic, count: 4 }] })
      await waitFor(
        () => {
          strictEqual(leader.assignments?.[0]?.partitions.length, 2)
          strictEqual(follower.assignments?.[0]?.partitions.length, 2)
          deepStrictEqual(
            [...leader.assignments![0].partitions, ...follower.assignments![0].partitions].sort(),
            [0, 1, 2, 3]
          )
        },
        { timeout: 10_000, interval: 50 }
      )
    }
  )

  test(
    `the leader discovers new partitions of a topic subscribed only by a follower (${protocol})`,
    { timeout: 30_000 },
    async t => {
      const leaderTopic = await createTopic(t, true)
      const followerTopic = await createTopic(t, true, 2)
      const admin = createAdmin(t)
      const options = {
        metadataMaxAge: 100,
        heartbeatInterval: 100,
        protocols: [{ name: protocol, version: 1 }],
        partitionAssigner: assignDisjointTopics
      }
      const leader = createConsumer(t, options)
      const follower = createConsumer(t, { ...options, groupId: leader.groupId })

      // No stream fetches metadata: discovery must also work through heartbeats.
      leader.topics.track(leaderTopic)
      await leader.joinGroup()
      follower.topics.track(followerTopic)
      await follower.joinGroup()
      await waitFor(
        () => {
          deepStrictEqual(leader.assignments, [{ topic: leaderTopic, partitions: [0] }])
          deepStrictEqual(follower.assignments, [{ topic: followerTopic, partitions: [0, 1] }])
        },
        { timeout: 10_000, interval: 50 }
      )

      await admin.createPartitions({ topics: [{ name: followerTopic, count: 4 }] })
      await waitFor(
        () => {
          deepStrictEqual(follower.assignments, [{ topic: followerTopic, partitions: [0, 1, 2, 3] }])
        },
        { timeout: 10_000, interval: 50 }
      )
      deepStrictEqual(leader.assignments, [{ topic: leaderTopic, partitions: [0] }])
    }
  )

  test(
    `the leader can assign a new member after a follower's topic is deleted (${protocol})`,
    { timeout: 30_000 },
    async t => {
      const admin = createAdmin(t)
      const leaderTopic = await createTopic(t, true)
      const followerTopic = await createTopic(t, true)
      const thirdTopic = await createTopic(t, true)
      const options = {
        metadataMaxAge: 0,
        heartbeatInterval: 100,
        protocols: [{ name: protocol, version: 1 }],
        partitionAssigner: assignDisjointTopics
      }
      const leader = createConsumer(t, options)
      const follower = createConsumer(t, { ...options, groupId: leader.groupId })
      const third = createConsumer(t, { ...options, groupId: leader.groupId })
      const leaderStream = await leader.consume({ topics: [leaderTopic] })
      const deleted: string[] = []
      leaderStream.on('topicDeleted', topic => deleted.push(topic))
      const followerStream = await follower.consume({ topics: [followerTopic] })
      const followerDeleted = once(followerStream, 'topicDeleted')
      await waitFor(() => deepStrictEqual(follower.assignments, [{ topic: followerTopic, partitions: [0] }]), {
        timeout: 10_000
      })

      await admin.deleteTopics({ topics: [followerTopic] })
      deepStrictEqual(await followerDeleted, [followerTopic])

      // The follower keeps its subscription, so the leader needs the missing topic for this new generation.
      third.topics.track(thirdTopic)
      await third.joinGroup()
      await waitFor(
        () => {
          strictEqual(leader.generationId, third.generationId)
          strictEqual(follower.generationId, third.generationId)
          strictEqual(leader.currentMetadata?.topics.get(followerTopic)?.partitionsCount, 0)
          deepStrictEqual(leader.assignments, [{ topic: leaderTopic, partitions: [0] }])
          deepStrictEqual(follower.assignments, [])
          deepStrictEqual(third.assignments, [{ topic: thirdTopic, partitions: [0] }])
        },
        { timeout: 10_000 }
      )
      deepStrictEqual(follower.topics.current, [followerTopic])
      deepStrictEqual(deleted, [])
    }
  )

  test(
    `the leader keeps heartbeating when a topic subscribed only by a follower is deleted (${protocol})`,
    { timeout: 30_000 },
    async t => {
      const leaderTopic = await createTopic(t, true)
      const followerTopic = await createTopic(t, true)
      const admin = createAdmin(t)
      const partitionAssigner: GroupPartitionsAssigner = (_current, members, _topics, metadata) => {
        return [...members].map(([memberId, subscription]) => ({
          memberId,
          assignments: new Map(
            subscription.topics!.map(topic => [
              topic,
              { topic, partitions: Array.from({ length: metadata.topics.get(topic)!.partitionsCount }, (_, i) => i) }
            ])
          )
        }))
      }
      const options = {
        metadataMaxAge: 100,
        heartbeatInterval: 100,
        protocols: [{ name: protocol, version: 1 }],
        partitionAssigner
      }
      const leader = createConsumer(t, options)
      const follower = createConsumer(t, { ...options, groupId: leader.groupId })

      leader.topics.track(leaderTopic)
      await leader.joinGroup()
      follower.topics.track(followerTopic)
      await follower.joinGroup()
      await waitFor(
        () => {
          deepStrictEqual(leader.assignments, [{ topic: leaderTopic, partitions: [0] }])
          deepStrictEqual(follower.assignments, [{ topic: followerTopic, partitions: [0] }])
        },
        { timeout: 10_000, interval: 50 }
      )

      await admin.deleteTopics({ topics: [followerTopic] })
      await waitFor(
        () => {
          strictEqual(leader.currentMetadata?.topics.get(followerTopic)?.partitionsCount, 0)
        },
        { timeout: 10_000, interval: 50 }
      )

      // Only count successful heartbeats after the leader has observed the deletion.
      let heartbeats = 0
      leader.on('consumer:heartbeat:end', () => {
        heartbeats++
      })

      await waitFor(
        () => {
          ok(heartbeats >= 10)
        },
        { timeout: 10_000, interval: 50 }
      )
    }
  )

  test(
    `the default assigner assigns the topics subscribed only by a follower (${protocol})`,
    { timeout: 30_000 },
    async t => {
      const leaderTopic = await createTopic(t, true, 2)
      const followerTopic = await createTopic(t, true, 2)
      const options = { protocols: [{ name: protocol, version: 1 }] }
      const leader = createConsumer(t, options)
      const follower = createConsumer(t, { ...options, groupId: leader.groupId })

      leader.topics.track(leaderTopic)
      await leader.joinGroup()
      follower.topics.track(followerTopic)
      await follower.joinGroup()
      await waitFor(
        () => {
          deepStrictEqual(leader.assignments, [{ topic: leaderTopic, partitions: [0, 1] }])
          deepStrictEqual(follower.assignments, [{ topic: followerTopic, partitions: [0, 1] }])
        },
        { timeout: 10_000, interval: 50 }
      )
    }
  )
}
