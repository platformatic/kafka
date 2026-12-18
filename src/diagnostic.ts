import { channel as simpleChannel, tracingChannel, type Channel, type TracingChannel } from 'node:diagnostics_channel'
import { type Base } from './clients/base/base.ts'
import { type ConnectionPool } from './network/connection-pool.ts'
import { type Connection } from './network/connection.ts'

export type ClientType = 'base' | 'producer' | 'consumer' | 'share-consumer' | 'admin'

export interface CreationEvent<InstanceType> {
  type: ClientType | 'connection' | 'connection-pool' | 'messages-stream' | 'producer-stream'
  instance: InstanceType
}

export type ConnectionDiagnosticEvent<Attributes = Record<string, unknown>> = { connection: Connection } & Attributes

export type ConnectionPoolDiagnosticEvent<Attributes = Record<string, unknown>> = {
  connectionPool: ConnectionPool
} & Attributes

export type ClientDiagnosticEvent<InstanceType extends Base = Base, Attributes = Record<string, unknown>> = {
  client: InstanceType
} & Attributes

export type ChannelWithName<EventType extends object> = Channel<EventType> & { name: string }
export type TracingChannelWithName<EventType extends object> = TracingChannel<EventType> & { name: string }

export type DiagnosticContext<BaseContext = {}> = BaseContext & {
  operationId: bigint
  result?: unknown
  error?: unknown
}

export const channelsNamespace = 'plt:kafka' as const

let operationId = 0n

export function createDiagnosticContext<BaseContext = {}> (context: BaseContext): DiagnosticContext<BaseContext> {
  return { operationId: operationId++, ...context }
}

export function notifyCreation<InstanceType> (
  type: ClientType | 'connection' | 'connection-pool' | 'messages-stream' | 'producer-stream',
  instance: InstanceType
): void {
  instancesChannel.publish({ type, instance })
}

export function createChannel<DiagnosticEvent extends object> (name: string): ChannelWithName<DiagnosticEvent> {
  name = `${channelsNamespace}:${name}`
  const channel = simpleChannel(name) as ChannelWithName<DiagnosticEvent>
  channel.name = name
  return channel
}

export function createTracingChannel<DiagnosticEvent extends object> (
  name: string
): TracingChannelWithName<DiagnosticEvent> {
  name = `${channelsNamespace}:${name}`
  const channel = tracingChannel<DiagnosticEvent>(name) as TracingChannelWithName<DiagnosticEvent>
  channel.name = name
  return channel
}

// Generic channel for objects creation
export const instancesChannel = createChannel('instances')

// Connection related channels
export const connectionsConnectsChannel = createTracingChannel<ConnectionDiagnosticEvent>('connections:connects')
export const connectionsApiChannel = createTracingChannel<ConnectionDiagnosticEvent>('connections:api')
export const connectionsPoolGetsChannel = createTracingChannel<ConnectionPoolDiagnosticEvent>('connections:pool:get')

// Base channels
export const baseApisChannel = createTracingChannel<ClientDiagnosticEvent>('base:apis')
export const baseMetadataChannel = createTracingChannel<ClientDiagnosticEvent>('base:metadata')

// Admin channels
export const adminTopicsChannel = createTracingChannel<ClientDiagnosticEvent>('admin:topics')
export const adminGroupsChannel = createTracingChannel<ClientDiagnosticEvent>('admin:groups')
export const adminClientQuotasChannel = createTracingChannel<ClientDiagnosticEvent>('admin:clientQuotas')
export const adminLogDirsChannel = createTracingChannel<ClientDiagnosticEvent>('admin:logDirs')
export const adminConsumerGroupOffsetsChannel =
  createTracingChannel<ClientDiagnosticEvent>('admin:consumerGroupOffsets')
export const adminShareGroupOffsetsChannel = createTracingChannel<ClientDiagnosticEvent>('admin:shareGroupOffsets')
export const adminConfigsChannel = createTracingChannel<ClientDiagnosticEvent>('admin:configs')
export const adminAclsChannel = createTracingChannel<ClientDiagnosticEvent>('admin:acls')
export const adminOffsetsChannel = createTracingChannel<ClientDiagnosticEvent>('admin:offsets')

// Producer channels
export const producerInitIdempotentChannel = createTracingChannel<ClientDiagnosticEvent>('producer:initIdempotent')
export const producerSendsChannel = createTracingChannel<ClientDiagnosticEvent>('producer:sends')
export const producerTransactionsChannel = createTracingChannel<ClientDiagnosticEvent>('producer:transactions')

// Consumer channels
export const consumerGroupChannel = createTracingChannel<ClientDiagnosticEvent>('consumer:group')
export const consumerHeartbeatChannel = createTracingChannel<ClientDiagnosticEvent>('consumer:heartbeat')
export const consumerReceivesChannel = createTracingChannel<ClientDiagnosticEvent>('consumer:receives')
export const consumerFetchesChannel = createTracingChannel<ClientDiagnosticEvent>('consumer:fetches')
export const consumerConsumesChannel = createTracingChannel<ClientDiagnosticEvent>('consumer:consumes')
export const consumerCommitsChannel = createTracingChannel<ClientDiagnosticEvent>('consumer:commits')
export const consumerOffsetsChannel = createTracingChannel<ClientDiagnosticEvent>('consumer:offsets')
export const consumerHandlesChannel = createTracingChannel<ClientDiagnosticEvent>('consumer:handles')
export const consumerLagChannel = createChannel<ClientDiagnosticEvent>('consumer:lag')

// Share consumer channels
export const shareConsumerGroupChannel = createTracingChannel<ClientDiagnosticEvent>('share-consumer:group')
export const shareConsumerHeartbeatChannel = createTracingChannel<ClientDiagnosticEvent>('share-consumer:heartbeat')
