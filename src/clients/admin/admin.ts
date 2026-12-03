import {
  type AlterClientQuotasRequest,
  type AlterClientQuotasResponse,
  type AlterClientQuotasResponseEntries
} from '../../apis/admin/alter-client-quotas-v1.ts'
import { type AlterConfigsRequest, type AlterConfigsResponse } from '../../apis/admin/alter-configs-v2.ts'
import {
  type AlterShareGroupOffsetsRequest,
  type AlterShareGroupOffsetsResponse
} from '../../apis/admin/alter-share-group-offsets-v0.ts'
import { type CreateAclsRequest, type CreateAclsResponse } from '../../apis/admin/create-acls-v3.ts'
import { type CreatePartitionsRequest, type CreatePartitionsResponse } from '../../apis/admin/create-partitions-v3.ts'
import {
  type CreateTopicsRequest,
  type CreateTopicsRequestTopic,
  type CreateTopicsRequestTopicAssignment,
  type CreateTopicsResponse
} from '../../apis/admin/create-topics-v7.ts'
import { type DeleteAclsRequest, type DeleteAclsResponse } from '../../apis/admin/delete-acls-v3.ts'
import { type DeleteGroupsRequest, type DeleteGroupsResponse } from '../../apis/admin/delete-groups-v2.ts'
import {
  type DeleteRecordsRequest,
  type DeleteRecordsRequestTopics,
  type DeleteRecordsResponse
} from '../../apis/admin/delete-records-v2.ts'
import {
  type DeleteShareGroupOffsetsRequest,
  type DeleteShareGroupOffsetsResponse
} from '../../apis/admin/delete-share-group-offsets-v0.ts'
import {
  type DeleteTopicsRequest,
  type DeleteTopicsRequestTopic,
  type DeleteTopicsResponse
} from '../../apis/admin/delete-topics-v6.ts'
import {
  type DescribeAclsRequest,
  type DescribeAclsResponse,
  type DescribeAclsResponseResource
} from '../../apis/admin/describe-acls-v3.ts'
import {
  type DescribeClientQuotasRequest,
  type DescribeClientQuotasResponse,
  type DescribeClientQuotasResponseEntry
} from '../../apis/admin/describe-client-quotas-v0.ts'
import { type DescribeConfigsRequest, type DescribeConfigsResponse } from '../../apis/admin/describe-configs-v4.ts'
import { type DescribeGroupsRequest, type DescribeGroupsResponse } from '../../apis/admin/describe-groups-v5.ts'
import { type DescribeLogDirsRequest, type DescribeLogDirsResponse } from '../../apis/admin/describe-log-dirs-v4.ts'
import {
  type DescribeShareGroupOffsetsRequest,
  type DescribeShareGroupOffsetsRequestGroup,
  type DescribeShareGroupOffsetsResponse
} from '../../apis/admin/describe-share-group-offsets-v1.ts'
import {
  type IncrementalAlterConfigsRequest,
  type IncrementalAlterConfigsResponse
} from '../../apis/admin/incremental-alter-configs-v1.ts'
import { type ListGroupsRequest as ListGroupsRequestV4 } from '../../apis/admin/list-groups-v4.ts'
import {
  type ListGroupsRequest as ListGroupsRequestV5,
  type ListGroupsResponse
} from '../../apis/admin/list-groups-v5.ts'
import { type OffsetDeleteRequest, type OffsetDeleteResponse } from '../../apis/admin/offset-delete-v0.ts'
import {
  type ShareGroupDescribeRequest,
  type ShareGroupDescribeResponse
} from '../../apis/admin/share-group-describe-v1.ts'
import {
  createPromisifiedCallback,
  kCallbackPromise,
  runConcurrentCallbacks,
  type CallbackWithPromise
} from '../../apis/callbacks.ts'
import {
  type LeaveGroupRequest,
  type LeaveGroupRequestMember,
  type LeaveGroupResponse
} from '../../apis/consumer/leave-group-v5.ts'
import {
  type ListOffsetsRequest,
  type ListOffsetsRequestTopic,
  type ListOffsetsResponse
} from '../../apis/consumer/list-offsets-v9.ts'
import {
  type OffsetCommitRequest,
  type OffsetCommitRequestTopic,
  type OffsetCommitResponse
} from '../../apis/consumer/offset-commit-v9.ts'
import {
  type OffsetFetchRequest,
  type OffsetFetchRequestGroup,
  type OffsetFetchResponse
} from '../../apis/consumer/offset-fetch-v9.ts'
import { type OffsetFetchResponse as LegacyOffsetFetchResponse } from '../../apis/consumer/offset-fetch-v3.ts'
import { type Callback } from '../../apis/definitions.ts'
import {
  ConfigResourceTypes,
  FetchIsolationLevels,
  FindCoordinatorKeyTypes,
  legacyConsumerGroupStates,
  type ConfigResourceTypeValue,
  type ConsumerGroupStateValue,
  type KafkaConsumerGroupStateValue
} from '../../apis/enumerations.ts'
import { type FindCoordinatorRequest, type FindCoordinatorResponse } from '../../apis/metadata/find-coordinator-v6.ts'
import { type MetadataRequest, type MetadataResponse } from '../../apis/metadata/metadata-v12.ts'
import { type Acl } from '../../apis/types.ts'
import {
  adminAclsChannel,
  adminClientQuotasChannel,
  adminConfigsChannel,
  adminConsumerGroupOffsetsChannel,
  adminGroupsChannel,
  adminLogDirsChannel,
  adminOffsetsChannel,
  adminShareGroupOffsetsChannel,
  adminTopicsChannel,
  createDiagnosticContext
} from '../../diagnostic.ts'
import { findErrorBy, MultipleErrors, NetworkError, ResponseError, UserError } from '../../errors.ts'
import { type Broker, type Connection } from '../../index.ts'
import {
  Base,
  kAfterCreate,
  kCheckNotClosed,
  kConnections,
  kGetApi,
  kGetBootstrapConnection,
  kGetConnection,
  kMetadata,
  kOptions,
  kPerformDeduplicated,
  kPerformWithRetry,
  kValidateOptions
} from '../base/base.ts'
import { type BaseOptions } from '../base/types.ts'
import { decodeConsumerProtocolAssignment, decodeConsumerProtocolSubscription } from '../consumer/consumer-protocol.ts'
import {
  adminListOffsetsOptionsValidator,
  alterClientQuotasOptionsValidator,
  alterConfigsOptionsValidator,
  alterConsumerGroupOffsetsOptionsValidator,
  createAclsOptionsValidator,
  createPartitionsOptionsValidator,
  createTopicsOptionsValidator,
  deleteAclsOptionsValidator,
  deleteConsumerGroupOffsetsOptionsValidator,
  deleteGroupsOptionsValidator,
  deleteRecordsOptionsValidator,
  deleteShareGroupOffsetsOptionsValidator,
  deleteTopicsOptionsValidator,
  describeAclsOptionsValidator,
  describeClientQuotasOptionsValidator,
  describeConfigsOptionsValidator,
  describeGroupsOptionsValidator,
  describeLogDirsOptionsValidator,
  findCoordinatorOptionsValidator,
  incrementalAlterConfigsOptionsValidator,
  listConsumerGroupOffsetsOptionsValidator,
  listGroupsOptionsValidator,
  listShareGroupOffsetsOptionsValidator,
  listTopicsOptionsValidator,
  removeMembersFromConsumerGroupOptionsValidator
} from './validators.ts'
import {
  type AdminListOffsetsOptions,
  type AdminOptions,
  type AlterClientQuotasOptions,
  type AlterConfigsOptions,
  type AlterConsumerGroupOffsetsOptions,
  type AlterShareGroupOffsetsOptions,
  type BrokerAssignment,
  type BrokerLogDirDescription,
  type ConfigDescription,
  type CreateAclsOptions,
  type CreatedTopic,
  type CreatePartitionsOptions,
  type CreateTopicsOptions,
  type DeleteAclsOptions,
  type DeleteConsumerGroupOffsetsOptions,
  type DeletedRecordsTopic,
  type DeleteGroupsOptions,
  type DeleteRecordsOptions,
  type DeleteShareGroupOffsetsOptions,
  type DeleteTopicsOptions,
  type DescribeAclsOptions,
  type DescribeClientQuotasOptions,
  type DescribeConfigsOptions,
  type DescribeGroupsOptions,
  type DescribeLogDirsOptions,
  type FindCoordinatorOptions,
  type FindCoordinatorResult,
  type Group,
  type GroupBase,
  type GroupMember,
  type IncrementalAlterConfigsOptions,
  type ListConsumerGroupOffsetsGroup,
  type ListConsumerGroupOffsetsOptions,
  type ListedOffsetsTopic,
  type ListGroupsOptions,
  type ListShareGroupOffsetsGroup,
  type ListShareGroupOffsetsOptions,
  type ListTopicsOptions,
  type RemoveMembersFromConsumerGroupOptions,
  type ShareGroup,
  type ShareGroupMember
} from './types.ts'

export class Admin extends Base<AdminOptions> {
  #controller: Broker | null = null

  constructor (options: AdminOptions) {
    super(options as BaseOptions)
    this[kAfterCreate]('admin')
  }

  listTopics (options: ListTopicsOptions, callback: Callback<string[]>): void
  listTopics (options?: ListTopicsOptions): Promise<string[]>
  listTopics (options?: ListTopicsOptions, callback?: CallbackWithPromise<string[]>): void | Promise<string[]> {
    if (!callback) {
      callback = createPromisifiedCallback<string[]>()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    if (!options) {
      options = {}
    }

    const validationError = this[kValidateOptions](options, listTopicsOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    adminTopicsChannel.traceCallback(
      this.#listTopics,
      1,
      createDiagnosticContext({ client: this, operation: 'listTopics', options }),
      this,
      options,
      callback
    )

    return callback[kCallbackPromise]
  }

  createTopics (options: CreateTopicsOptions, callback: Callback<CreatedTopic[]>): void
  createTopics (options: CreateTopicsOptions): Promise<CreatedTopic[]>
  createTopics (
    options: CreateTopicsOptions,
    callback?: CallbackWithPromise<CreatedTopic[]>
  ): void | Promise<CreatedTopic[]> {
    if (!callback) {
      callback = createPromisifiedCallback<CreatedTopic[]>()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, createTopicsOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    adminTopicsChannel.traceCallback(
      this.#createTopics,
      1,
      createDiagnosticContext({ client: this, operation: 'createTopics', options }),
      this,
      options,
      callback
    )

    return callback[kCallbackPromise]
  }

  deleteTopics (options: DeleteTopicsOptions, callback: CallbackWithPromise<void>): void
  deleteTopics (options: DeleteTopicsOptions): Promise<void>
  deleteTopics (options: DeleteTopicsOptions, callback?: CallbackWithPromise<void>): void | Promise<void> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, deleteTopicsOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    adminTopicsChannel.traceCallback(
      this.#deleteTopics,
      1,
      createDiagnosticContext({ client: this, operation: 'deleteTopics', options }),
      this,
      options,
      callback
    )

    return callback[kCallbackPromise]
  }

  createPartitions (options: CreatePartitionsOptions, callback: CallbackWithPromise<void>): void
  createPartitions (options: CreatePartitionsOptions): Promise<void>
  createPartitions (options: CreatePartitionsOptions, callback?: CallbackWithPromise<void>): void | Promise<void> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, createPartitionsOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError, undefined)
      return callback[kCallbackPromise]
    }

    adminTopicsChannel.traceCallback(
      this.#createPartitions,
      1,
      createDiagnosticContext({ client: this, operation: 'createPartitions', options }),
      this,
      options,
      callback
    )

    return callback[kCallbackPromise]
  }

  listGroups (options: ListGroupsOptions, callback: CallbackWithPromise<Map<string, GroupBase>>): void
  listGroups (options?: ListGroupsOptions): Promise<Map<string, GroupBase>>
  listGroups (
    options?: ListGroupsOptions,
    callback?: CallbackWithPromise<Map<string, GroupBase>>
  ): void | Promise<Map<string, GroupBase>> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    if (!options) {
      options = {}
    }

    const validationError = this[kValidateOptions](options, listGroupsOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    options.types ??= ['classic']

    adminGroupsChannel.traceCallback(
      this.#listGroups,
      1,
      createDiagnosticContext({ client: this, operation: 'listGroups', options }),
      this,
      options,
      callback
    )

    return callback[kCallbackPromise]
  }

  describeGroups (options: DescribeGroupsOptions, callback: CallbackWithPromise<Map<string, Group>>): void
  describeGroups (options: DescribeGroupsOptions): Promise<Map<string, Group>>
  describeGroups (
    options: DescribeGroupsOptions,
    callback?: CallbackWithPromise<Map<string, Group>>
  ): void | Promise<Map<string, Group>> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, describeGroupsOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    adminGroupsChannel.traceCallback(
      this.#describeGroups,
      1,
      createDiagnosticContext({ client: this, operation: 'describeGroups', options }),
      this,
      options,
      callback
    )

    return callback[kCallbackPromise]
  }

  describeShareGroups (options: DescribeGroupsOptions, callback: CallbackWithPromise<Map<string, ShareGroup>>): void
  describeShareGroups (options: DescribeGroupsOptions): Promise<Map<string, ShareGroup>>
  describeShareGroups (
    options: DescribeGroupsOptions,
    callback?: CallbackWithPromise<Map<string, ShareGroup>>
  ): void | Promise<Map<string, ShareGroup>> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, describeGroupsOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    adminGroupsChannel.traceCallback(
      this.#describeShareGroups,
      1,
      createDiagnosticContext({ client: this, operation: 'describeShareGroups', options }),
      this,
      options,
      callback
    )

    return callback[kCallbackPromise]
  }

  findCoordinator (options: FindCoordinatorOptions, callback: CallbackWithPromise<FindCoordinatorResult[]>): void
  findCoordinator (options: FindCoordinatorOptions): Promise<FindCoordinatorResult[]>
  findCoordinator (
    options: FindCoordinatorOptions,
    callback?: CallbackWithPromise<FindCoordinatorResult[]>
  ): void | Promise<FindCoordinatorResult[]> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, findCoordinatorOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    adminGroupsChannel.traceCallback(
      this.#findCoordinator,
      1,
      createDiagnosticContext({ client: this, operation: 'findCoordinator', options }),
      this,
      options,
      callback
    )

    return callback[kCallbackPromise]
  }

  deleteGroups (options: DeleteGroupsOptions, callback: CallbackWithPromise<void>): void
  deleteGroups (options: DeleteGroupsOptions): Promise<void>
  deleteGroups (options: DeleteGroupsOptions, callback?: CallbackWithPromise<void>): void | Promise<void> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, deleteGroupsOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    adminGroupsChannel.traceCallback(
      this.#deleteGroups,
      1,
      createDiagnosticContext({ client: this, operation: 'deleteGroups', options }),
      this,
      options,
      callback
    )

    return callback[kCallbackPromise]
  }

  removeMembersFromConsumerGroup (
    options: RemoveMembersFromConsumerGroupOptions,
    callback: CallbackWithPromise<void>
  ): void
  removeMembersFromConsumerGroup (options: RemoveMembersFromConsumerGroupOptions): Promise<void>
  removeMembersFromConsumerGroup (
    options: RemoveMembersFromConsumerGroupOptions,
    callback?: CallbackWithPromise<void>
  ): void | Promise<void> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](
      options,
      removeMembersFromConsumerGroupOptionsValidator,
      '/options',
      false
    )
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    adminGroupsChannel.traceCallback(
      this.#removeMembersFromConsumerGroup,
      1,
      createDiagnosticContext({ client: this, operation: 'removeMembersFromConsumerGroup', options }),
      this,
      options,
      callback
    )

    return callback[kCallbackPromise]
  }

  describeClientQuotas (
    options: DescribeClientQuotasOptions,
    callback: CallbackWithPromise<DescribeClientQuotasResponseEntry[]>
  ): void
  describeClientQuotas (options: DescribeClientQuotasOptions): Promise<DescribeClientQuotasResponseEntry[]>
  describeClientQuotas (
    options: DescribeClientQuotasOptions,
    callback?: CallbackWithPromise<DescribeClientQuotasResponseEntry[]>
  ): void | Promise<DescribeClientQuotasResponseEntry[]> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, describeClientQuotasOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    adminClientQuotasChannel.traceCallback(
      this.#describeClientQuotas,
      1,
      createDiagnosticContext({ client: this, operation: 'describeClientQuotas', options }),
      this,
      options,
      callback
    )

    return callback[kCallbackPromise]
  }

  alterClientQuotas (
    options: AlterClientQuotasOptions,
    callback: CallbackWithPromise<AlterClientQuotasResponseEntries[]>
  ): void
  alterClientQuotas (options: AlterClientQuotasOptions): Promise<AlterClientQuotasResponseEntries[]>
  alterClientQuotas (
    options: AlterClientQuotasOptions,
    callback?: CallbackWithPromise<AlterClientQuotasResponseEntries[]>
  ): void | Promise<AlterClientQuotasResponseEntries[]> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, alterClientQuotasOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    adminClientQuotasChannel.traceCallback(
      this.#alterClientQuotas,
      1,
      createDiagnosticContext({ client: this, operation: 'alterClientQuotas', options }),
      this,
      options,
      callback
    )

    return callback[kCallbackPromise]
  }

  describeLogDirs (options: DescribeLogDirsOptions, callback: CallbackWithPromise<BrokerLogDirDescription[]>): void
  describeLogDirs (options: DescribeLogDirsOptions): Promise<BrokerLogDirDescription[]>
  describeLogDirs (
    options: DescribeLogDirsOptions,
    callback?: CallbackWithPromise<BrokerLogDirDescription[]>
  ): void | Promise<BrokerLogDirDescription[]> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    /* c8 ignore next 3 - Hard to test */
    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, describeLogDirsOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    adminLogDirsChannel.traceCallback(
      this.#describeLogDirs,
      1,
      createDiagnosticContext({ client: this, operation: 'describeLogDirs', options }),
      this,
      options,
      callback
    )

    return callback[kCallbackPromise]
  }

  listConsumerGroupOffsets (
    options: ListConsumerGroupOffsetsOptions,
    callback: CallbackWithPromise<ListConsumerGroupOffsetsGroup[]>
  ): void
  listConsumerGroupOffsets (options: ListConsumerGroupOffsetsOptions): Promise<ListConsumerGroupOffsetsGroup[]>
  listConsumerGroupOffsets (
    options: ListConsumerGroupOffsetsOptions,
    callback?: CallbackWithPromise<ListConsumerGroupOffsetsGroup[]>
  ): void | Promise<ListConsumerGroupOffsetsGroup[]> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, listConsumerGroupOffsetsOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    adminConsumerGroupOffsetsChannel.traceCallback(
      this.#listConsumerGroupOffsets,
      1,
      createDiagnosticContext({ client: this, operation: 'listConsumerGroupOffsets', options }),
      this,
      options,
      callback
    )

    return callback[kCallbackPromise]
  }

  alterConsumerGroupOffsets (options: AlterConsumerGroupOffsetsOptions, callback: CallbackWithPromise<void>): void
  alterConsumerGroupOffsets (options: AlterConsumerGroupOffsetsOptions): Promise<void>
  alterConsumerGroupOffsets (
    options: AlterConsumerGroupOffsetsOptions,
    callback?: CallbackWithPromise<void>
  ): void | Promise<void> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](
      options,
      alterConsumerGroupOffsetsOptionsValidator,
      '/options',
      false
    )
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    adminConsumerGroupOffsetsChannel.traceCallback(
      this.#alterConsumerGroupOffsets,
      1,
      createDiagnosticContext({ client: this, operation: 'alterConsumerGroupOffsets', options }),
      this,
      options,
      callback
    )

    return callback[kCallbackPromise]
  }

  deleteConsumerGroupOffsets (
    options: DeleteConsumerGroupOffsetsOptions,
    callback: CallbackWithPromise<{ name: string; partitionIndexes: number[] }[]>
  ): void
  deleteConsumerGroupOffsets (
    options: DeleteConsumerGroupOffsetsOptions
  ): Promise<{ name: string; partitionIndexes: number[] }[]>
  deleteConsumerGroupOffsets (
    options: DeleteConsumerGroupOffsetsOptions,
    callback?: CallbackWithPromise<{ name: string; partitionIndexes: number[] }[]>
  ): void | Promise<{ name: string; partitionIndexes: number[] }[]> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](
      options,
      deleteConsumerGroupOffsetsOptionsValidator,
      '/options',
      false
    )
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    adminConsumerGroupOffsetsChannel.traceCallback(
      this.#deleteConsumerGroupOffsets,
      1,
      createDiagnosticContext({ client: this, operation: 'deleteConsumerGroupOffsets', options }),
      this,
      options,
      callback
    )

    return callback[kCallbackPromise]
  }

  listShareGroupOffsets (
    options: ListShareGroupOffsetsOptions,
    callback: CallbackWithPromise<ListShareGroupOffsetsGroup[]>
  ): void
  listShareGroupOffsets (options: ListShareGroupOffsetsOptions): Promise<ListShareGroupOffsetsGroup[]>
  listShareGroupOffsets (
    options: ListShareGroupOffsetsOptions,
    callback?: CallbackWithPromise<ListShareGroupOffsetsGroup[]>
  ): void | Promise<ListShareGroupOffsetsGroup[]> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, listShareGroupOffsetsOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    adminShareGroupOffsetsChannel.traceCallback(
      this.#listShareGroupOffsets,
      1,
      createDiagnosticContext({ client: this, operation: 'listShareGroupOffsets', options }),
      this,
      options,
      callback
    )

    return callback[kCallbackPromise]
  }

  alterShareGroupOffsets (options: AlterShareGroupOffsetsOptions, callback: CallbackWithPromise<void>): void
  alterShareGroupOffsets (options: AlterShareGroupOffsetsOptions): Promise<void>
  alterShareGroupOffsets (
    options: AlterShareGroupOffsetsOptions,
    callback?: CallbackWithPromise<void>
  ): void | Promise<void> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    // The options are the same as the ones of alterConsumerGroupOffsets
    const validationError = this[kValidateOptions](
      options,
      alterConsumerGroupOffsetsOptionsValidator,
      '/options',
      false
    )
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    adminShareGroupOffsetsChannel.traceCallback(
      this.#alterShareGroupOffsets,
      1,
      createDiagnosticContext({ client: this, operation: 'alterShareGroupOffsets', options }),
      this,
      options,
      callback
    )

    return callback[kCallbackPromise]
  }

  deleteShareGroupOffsets (options: DeleteShareGroupOffsetsOptions, callback: CallbackWithPromise<void>): void
  deleteShareGroupOffsets (options: DeleteShareGroupOffsetsOptions): Promise<void>
  deleteShareGroupOffsets (
    options: DeleteShareGroupOffsetsOptions,
    callback?: CallbackWithPromise<void>
  ): void | Promise<void> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](
      options,
      deleteShareGroupOffsetsOptionsValidator,
      '/options',
      false
    )
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    adminShareGroupOffsetsChannel.traceCallback(
      this.#deleteShareGroupOffsets,
      1,
      createDiagnosticContext({ client: this, operation: 'deleteShareGroupOffsets', options }),
      this,
      options,
      callback
    )

    return callback[kCallbackPromise]
  }

  describeConfigs (options: DescribeConfigsOptions, callback: CallbackWithPromise<ConfigDescription[]>): void
  describeConfigs (options: DescribeConfigsOptions): Promise<ConfigDescription[]>
  describeConfigs (
    options: DescribeConfigsOptions,
    callback?: CallbackWithPromise<ConfigDescription[]>
  ): void | Promise<ConfigDescription[]> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, describeConfigsOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    adminConfigsChannel.traceCallback(
      this.#describeConfigs,
      1,
      createDiagnosticContext({ client: this, operation: 'describeConfigs', options }),
      this,
      options,
      callback
    )

    return callback[kCallbackPromise]
  }

  alterConfigs (options: AlterConfigsOptions, callback: CallbackWithPromise<void>): void
  alterConfigs (options: AlterConfigsOptions): Promise<void>
  alterConfigs (options: AlterConfigsOptions, callback?: CallbackWithPromise<void>): void | Promise<void> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, alterConfigsOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError, undefined)
      return callback[kCallbackPromise]
    }

    adminConfigsChannel.traceCallback(
      this.#alterConfigs,
      1,
      createDiagnosticContext({ client: this, operation: 'alterConfigs', options }),
      this,
      options,
      callback
    )

    return callback[kCallbackPromise]
  }

  incrementalAlterConfigs (options: IncrementalAlterConfigsOptions, callback: CallbackWithPromise<void>): void
  incrementalAlterConfigs (options: IncrementalAlterConfigsOptions): Promise<void>
  incrementalAlterConfigs (
    options: IncrementalAlterConfigsOptions,
    callback?: CallbackWithPromise<void>
  ): void | Promise<void> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, incrementalAlterConfigsOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError, undefined)
      return callback[kCallbackPromise]
    }

    adminConfigsChannel.traceCallback(
      this.#incrementalAlterConfigs,
      1,
      createDiagnosticContext({ client: this, operation: 'incrementalAlterConfigs', options }),
      this,
      options,
      callback
    )

    return callback[kCallbackPromise]
  }

  createAcls (options: CreateAclsOptions, callback: CallbackWithPromise<void>): void
  createAcls (options: CreateAclsOptions): Promise<void>
  createAcls (options: CreateAclsOptions, callback?: CallbackWithPromise<void>): void | Promise<void> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, createAclsOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError, undefined)
      return callback[kCallbackPromise]
    }

    adminAclsChannel.traceCallback(
      this.#createAcls,
      1,
      createDiagnosticContext({ client: this, operation: 'createAcls', options }),
      this,
      options,
      callback
    )

    return callback[kCallbackPromise]
  }

  describeAcls (options: DescribeAclsOptions, callback: CallbackWithPromise<DescribeAclsResponseResource[]>): void
  describeAcls (options: DescribeAclsOptions): Promise<DescribeAclsResponseResource[]>
  describeAcls (
    options: DescribeAclsOptions,
    callback?: CallbackWithPromise<DescribeAclsResponseResource[]>
  ): void | Promise<DescribeAclsResponseResource[]> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, describeAclsOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    adminAclsChannel.traceCallback(
      this.#describeAcls,
      1,
      createDiagnosticContext({ client: this, operation: 'describeAcls', options }),
      this,
      options,
      callback
    )

    return callback[kCallbackPromise]
  }

  deleteAcls (options: DeleteAclsOptions, callback: CallbackWithPromise<Acl[]>): void
  deleteAcls (options: DeleteAclsOptions): Promise<Acl[]>
  deleteAcls (options: DeleteAclsOptions, callback?: CallbackWithPromise<Acl[]>): void | Promise<Acl[]> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, deleteAclsOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    adminAclsChannel.traceCallback(
      this.#deleteAcls,
      1,
      createDiagnosticContext({ client: this, operation: 'deleteAcls', options }),
      this,
      options,
      callback
    )

    return callback[kCallbackPromise]
  }

  listOffsets (options: AdminListOffsetsOptions, callback: CallbackWithPromise<ListedOffsetsTopic[]>): void
  listOffsets (options: AdminListOffsetsOptions): Promise<ListedOffsetsTopic[]>
  listOffsets (
    options: AdminListOffsetsOptions,
    callback?: CallbackWithPromise<ListedOffsetsTopic[]>
  ): void | Promise<ListedOffsetsTopic[]> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, adminListOffsetsOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    adminOffsetsChannel.traceCallback(
      this.#listOffsets,
      1,
      createDiagnosticContext({ client: this, operation: 'listOffsets', options }),
      this,
      options,
      callback
    )

    return callback![kCallbackPromise]
  }

  deleteRecords (options: DeleteRecordsOptions, callback: CallbackWithPromise<DeletedRecordsTopic[]>): void
  deleteRecords (options: DeleteRecordsOptions): Promise<DeletedRecordsTopic[]>
  deleteRecords (
    options: DeleteRecordsOptions,
    callback?: CallbackWithPromise<DeletedRecordsTopic[]>
  ): void | Promise<DeletedRecordsTopic[]> {
    if (!callback) {
      callback = createPromisifiedCallback()
    }

    if (this[kCheckNotClosed](callback)) {
      return callback[kCallbackPromise]
    }

    const validationError = this[kValidateOptions](options, deleteRecordsOptionsValidator, '/options', false)
    if (validationError) {
      callback(validationError)
      return callback[kCallbackPromise]
    }

    adminOffsetsChannel.traceCallback(
      this.#deleteRecords,
      1,
      createDiagnosticContext({ client: this, operation: 'deleteRecords', options }),
      this,
      options,
      callback
    )

    return callback[kCallbackPromise]
  }

  #getControllerConnection (callback: Callback<Connection>): void {
    if (this.#controller) {
      this[kConnections].get(this.#controller, (error, connection) => {
        if (NetworkError.isRetryable(error)) {
          this.#controller = null
        }

        callback(error, connection)
      })
    } else {
      this[kGetBootstrapConnection](callback)
    }
  }

  #handleNotControllerError<T> (error: Error | null, value: T, callback: Callback<T>): void {
    if (findErrorBy(error, 'apiCode', 41)) {
      this[kMetadata]({ topics: [], forceUpdate: true }, (metadataError, metadata) => {
        /* c8 ignore next 4 - Hard to test */
        if (metadataError) {
          callback(metadataError)
          return
        }

        this.#controller = metadata!.brokers.get(metadata!.controllerId)!
        callback(error)
      })
    } else {
      callback(error, value)
    }
  }

  #listTopics (options: ListTopicsOptions, callback: CallbackWithPromise<string[]>): void {
    const includeInternals = options.includeInternals ?? false

    this[kPerformDeduplicated](
      'metadata',
      deduplicateCallback => {
        this[kPerformWithRetry]<MetadataResponse>(
          'metadata',
          retryCallback => {
            this[kGetBootstrapConnection]((error, connection) => {
              if (error) {
                retryCallback(error)
                return
              }

              this[kGetApi]<MetadataRequest, MetadataResponse>('Metadata', (error, api) => {
                if (error) {
                  retryCallback(error)
                  return
                }

                api!(connection!, null, false, false, (error, response) => {
                  // Topic names remain usable when only partition metadata has errors.
                  if (
                    error instanceof ResponseError &&
                    error.errors.length > 0 &&
                    (error.response as MetadataResponse).topics.every(topic => topic.errorCode === 0) &&
                    (error.response as MetadataResponse).topics.some(topic =>
                      topic.partitions.some(partition => partition.errorCode !== 0)
                    )
                  ) {
                    retryCallback(null, error.response as MetadataResponse)
                    return
                  }

                  retryCallback(error, response)
                })
              })
            })
          },
          (error, metadata) => {
            if (error) {
              deduplicateCallback(new MultipleErrors('Listing topics failed.', [error]))
              return
            }

            const topics: Set<string> = new Set()

            for (const { name, isInternal } of metadata!.topics) {
              /* c8 ignore next 3 - Sometimes internal topics might be returned by Kafka */
              if (isInternal && !includeInternals) {
                continue
              }

              topics.add(name!)
            }

            deduplicateCallback(null, Array.from(topics).sort())
          },
          0
        )
      },
      callback
    )
  }

  #mapTopicAssignments (assignments?: BrokerAssignment[]): CreateTopicsRequestTopicAssignment[] {
    const mapped: CreateTopicsRequestTopicAssignment[] = []

    for (const { partition, brokers } of assignments ?? []) {
      mapped.push({ partitionIndex: partition, brokerIds: brokers })
    }

    return mapped
  }

  #createTopics (options: CreateTopicsOptions, callback: CallbackWithPromise<CreatedTopic[]>): void {
    // -1 is required if manual assignments are used. If no manual assignments are used, -1 will default to broker settings.
    const numPartitions = options.partitions ?? -1
    const replicationFactor = options.replicas ?? -1
    const assignments = this.#mapTopicAssignments(options.assignments)
    const configs = options.configs ?? []

    const requests: CreateTopicsRequestTopic[] = []
    for (const topic of options.topics) {
      if (typeof topic === 'string') {
        requests.push({ name: topic, numPartitions, replicationFactor, assignments, configs })
        continue
      }

      requests.push({
        name: topic.topic,
        numPartitions: topic.partitions ?? numPartitions,
        replicationFactor: topic.replicas ?? replicationFactor,
        assignments: topic.assignments ? this.#mapTopicAssignments(topic.assignments) : assignments,
        configs
      })
    }

    this[kPerformDeduplicated](
      `createTopics-${options.topics.map(topic => (typeof topic === 'string' ? topic : topic.topic)).join(',')}`,
      deduplicateCallback => {
        this[kPerformWithRetry](
          'createTopics',
          retryCallback => {
            this.#getControllerConnection((error, connection) => {
              if (error) {
                retryCallback(error)
                return
              }

              this[kGetApi]<CreateTopicsRequest, CreateTopicsResponse>('CreateTopics', (error, api) => {
                if (error) {
                  retryCallback(error)
                  return
                }

                api!(connection!, requests, this[kOptions].timeout!, false, (error, response) => {
                  this.#handleNotControllerError(error, response!, retryCallback)
                })
              })
            })
          },
          (error, response) => {
            if (error) {
              deduplicateCallback(new MultipleErrors('Creating topics failed.', [error]))
              return
            }

            const created: CreatedTopic[] = []
            const topics = (response as CreateTopicsResponse).topics

            for (const {
              name,
              topicId: id = '',
              numPartitions: partitions = -1,
              replicationFactor: replicas = -1,
              configs: topicConfigs
            } of topics) {
              const configuration: CreatedTopic['configuration'] = {}

              for (const { name, value } of topicConfigs ?? []) {
                configuration[name] = value
              }

              created.push({ id, name, partitions, replicas, configuration })
            }

            deduplicateCallback(null, created)
          },
          0
        )
      },
      callback
    )
  }

  #deleteTopics (options: DeleteTopicsOptions, callback: CallbackWithPromise<void>): void {
    this[kPerformDeduplicated](
      `deleteTopics-${options.topics.join(',')}`,
      deduplicateCallback => {
        this[kPerformWithRetry](
          'deleteTopics',
          retryCallback => {
            this.#getControllerConnection((error, connection) => {
              if (error) {
                retryCallback(error, undefined)
                return
              }

              const requests: DeleteTopicsRequestTopic[] = []
              for (const topic of options.topics) {
                requests.push({ name: topic })
              }

              this[kGetApi]<DeleteTopicsRequest, DeleteTopicsResponse>('DeleteTopics', (error, api) => {
                if (error) {
                  retryCallback(error)
                  return
                }

                api!(connection!, requests, this[kOptions].timeout!, (error, response) => {
                  this.#handleNotControllerError(error, response, retryCallback)
                })
              })
            })
          },
          (error, response) => {
            if (error) {
              deduplicateCallback(new MultipleErrors('Deleting topics failed.', [error]))
              return
            }

            deduplicateCallback(null, response)
          },
          0
        )
      },
      error => callback(error)
    )
  }

  #createPartitions (options: CreatePartitionsOptions, callback: CallbackWithPromise<void>): void {
    this[kPerformDeduplicated](
      'createPartitions',
      deduplicateCallback => {
        this[kPerformWithRetry](
          'createPartitions',
          retryCallback => {
            this.#getControllerConnection((error, connection) => {
              if (error) {
                retryCallback(error)
                return
              }

              this[kGetApi]<CreatePartitionsRequest, CreatePartitionsResponse>('CreatePartitions', (error, api) => {
                if (error) {
                  retryCallback(error)
                  return
                }

                api!(connection!, options.topics, this[kOptions].timeout!, options.validateOnly ?? false, (
                  error,
                  response
                ) => {
                  this.#handleNotControllerError(error, response, retryCallback)
                })
              })
            })
          },
          deduplicateCallback,
          0
        )
      },
      error => {
        if (error) {
          callback(new MultipleErrors('Creating partitions failed.', [error]))
        } else {
          callback(null)
        }
      }
    )
  }

  #listGroups (options: ListGroupsOptions, callback: CallbackWithPromise<Map<string, GroupBase>>): void {
    this[kMetadata]({ topics: [], forceUpdate: true }, (error, metadata) => {
      if (error) {
        callback(error)
        return
      }

      runConcurrentCallbacks(
        'Listing groups failed.',
        // metadata must be defined as error was undefined
        metadata!.brokers,
        ([, broker], concurrentCallback) => {
          this[kGetConnection](broker, (error, connection) => {
            if (error) {
              concurrentCallback(error)
              return
            }

            this[kPerformWithRetry]<ListGroupsResponse>(
              'listGroups',
              retryCallback => {
                this[kGetApi]<ListGroupsRequestV4 | ListGroupsRequestV5, ListGroupsResponse>('ListGroups', (
                  error,
                  api
                ) => {
                  if (error) {
                    retryCallback(error)
                    return
                  }

                  // Brokers filter on the values they put on the wire, so the legacy Java enum
                  // constant names have to be translated or they would silently match nothing.
                  const states = ((options.states as ConsumerGroupStateValue[]) ?? []).map(
                    state => legacyConsumerGroupStates[state as KafkaConsumerGroupStateValue] ?? state
                  )

                  /* c8 ignore next 5 */
                  api!(connection!, states as ConsumerGroupStateValue[], options.types!, retryCallback)
                })
              },
              concurrentCallback,
              0
            )
          })
        },
        (error, results) => {
          if (error) {
            callback(error)
            return
          }

          const groups: Map<string, GroupBase> = new Map()
          for (const result of results! as ListGroupsResponse[]) {
            for (const raw of result.groups) {
              groups.set(raw.groupId, {
                id: raw.groupId,
                // ListGroups only carries group_state from v4, so below that the codec has nothing
                // to report. 'Unknown' is the value Kafka itself uses for exactly this case.
                state: (raw.groupState || 'Unknown') as ConsumerGroupStateValue,
                groupType: raw.groupType || undefined,
                protocolType: raw.protocolType
              })
            }
          }

          callback(null, groups)
        }
      )
    })
  }

  #describeGroups (options: DescribeGroupsOptions, callback: CallbackWithPromise<Map<string, Group>>): void {
    this[kPerformWithRetry](
      'describeGroups',
      retryCallback => {
        this.#findCoordinator({ keyType: FindCoordinatorKeyTypes.GROUP, keys: options.groups }, (
          error,
          coordinators
        ) => {
          if (error) {
            // FindCoordinator already retried some times so no retry again
            callback(
              new MultipleErrors('Describing groups failed.', error instanceof MultipleErrors ? error.errors : [error])
            )
            return
          }

          const coordinatorsMap: Map<number, { host: string; port: number; groups: string[] }> = new Map()
          // coordinators must be defined as error was undefined
          for (const coordinator of coordinators!) {
            let coordinatorAggregate = coordinatorsMap.get(coordinator.nodeId)
            if (!coordinatorAggregate) {
              coordinatorAggregate = { host: coordinator.host, port: coordinator.port, groups: [] }
              coordinatorsMap.set(coordinator.nodeId, coordinatorAggregate)
            }

            coordinatorAggregate.groups.push(coordinator.key)
          }

          runConcurrentCallbacks(
            'Describing groups failed.',
            coordinatorsMap.values(),
            (coordinator, concurrentCallback: Callback<DescribeGroupsResponse>) => {
              this[kPerformWithRetry]<DescribeGroupsResponse>(
                'describeGroupsOnCoordinator',
                retryCallback => {
                  this[kGetConnection](coordinator, (error, connection) => {
                    if (error) {
                      retryCallback(error)
                      return
                    }

                    this[kGetApi]<DescribeGroupsRequest, DescribeGroupsResponse>('DescribeGroups', (error, api) => {
                      if (error) {
                        retryCallback(error)
                        return
                      }

                      api!(connection!, coordinator.groups, options.includeAuthorizedOperations ?? false, retryCallback)
                    })
                  })
                },
                concurrentCallback,
                0
              )
            },
            (error, results) => {
              if (error) {
                retryCallback(error)
                return
              }

              const groups: Map<string, Group> = new Map()
              for (const result of results! as DescribeGroupsResponse[]) {
                for (const raw of result.groups) {
                  const group: Group = {
                    id: raw.groupId,
                    state: raw.groupState as ConsumerGroupStateValue,
                    protocolType: raw.protocolType,
                    protocol: raw.protocolData,
                    members: new Map(),
                    authorizedOperations: raw.authorizedOperations
                  }

                  for (const member of raw.members) {
                    // Preserve identity even when either opaque consumer payload is malformed.
                    const groupMember: GroupMember = {
                      id: member.memberId,
                      groupInstanceId: member.groupInstanceId,
                      clientId: member.clientId,
                      clientHost: member.clientHost,
                      metadata: undefined,
                      assignments: undefined
                    }
                    group.members.set(member.memberId, groupMember)

                    if (raw.protocolType !== 'consumer') {
                      continue
                    }

                    if (member.memberMetadata.length > 0) {
                      try {
                        const subscription = decodeConsumerProtocolSubscription(member.memberMetadata)
                        groupMember.metadata = {
                          version: subscription.version,
                          topics: subscription.topics,
                          metadata: subscription.userData,
                          ownedPartitions: subscription.ownedPartitions,
                          generationId: subscription.generationId,
                          rackId: subscription.rackId
                        }
                      } catch (e) {
                        groupMember.metadataError = e as Error
                        group.error ??= groupMember.metadataError
                      }
                    }

                    // Assignments remain available independently of subscription metadata.
                    try {
                      groupMember.assignments = new Map(
                        decodeConsumerProtocolAssignment(member.memberAssignment).assignedPartitions.map(assignment => [
                          assignment.topic,
                          assignment
                        ])
                      )
                    } catch (e) {
                      groupMember.assignmentError = e as Error
                      group.error ??= groupMember.assignmentError
                    }
                  }

                  groups.set(group.id, group)
                }
              }

              retryCallback(null, groups)
            }
          )
        })
      },
      callback,
      0
    )
  }

  #describeShareGroups (options: DescribeGroupsOptions, callback: CallbackWithPromise<Map<string, ShareGroup>>): void {
    this[kPerformWithRetry](
      'describeShareGroups',
      retryCallback => {
        this.#findCoordinator({ keyType: FindCoordinatorKeyTypes.GROUP, keys: options.groups }, (
          error,
          coordinators
        ) => {
          if (error) {
            // FindCoordinator already retried some times so no retry again
            callback(
              new MultipleErrors(
                'Describing share groups failed.',
                error instanceof MultipleErrors ? error.errors : [error]
              )
            )
            return
          }

          const coordinatorsMap: Map<number, { host: string; port: number; groups: string[] }> = new Map()
          // coordinators must be defined as error was undefined
          for (const coordinator of coordinators!) {
            let coordinatorAggregate = coordinatorsMap.get(coordinator.nodeId)
            if (!coordinatorAggregate) {
              coordinatorAggregate = { host: coordinator.host, port: coordinator.port, groups: [] }
              coordinatorsMap.set(coordinator.nodeId, coordinatorAggregate)
            }

            coordinatorAggregate.groups.push(coordinator.key)
          }

          runConcurrentCallbacks(
            'Describing share groups failed.',
            coordinatorsMap.values(),
            (coordinator, concurrentCallback: Callback<ShareGroupDescribeResponse>) => {
              this[kPerformWithRetry]<ShareGroupDescribeResponse>(
                'describeShareGroupsOnCoordinator',
                retryCallback => {
                  this[kGetConnection](coordinator, (error, connection) => {
                    if (error) {
                      retryCallback(error)
                      return
                    }

                    this[kGetApi]<ShareGroupDescribeRequest, ShareGroupDescribeResponse>('ShareGroupDescribe', (
                      error,
                      api
                    ) => {
                      if (error) {
                        retryCallback(error)
                        return
                      }

                      api!(connection!, coordinator.groups, options.includeAuthorizedOperations ?? false, retryCallback)
                    })
                  })
                },
                concurrentCallback,
                0
              )
            },
            (error, results) => {
              if (error) {
                retryCallback(error)
                return
              }

              const groups: Map<string, ShareGroup> = new Map()
              for (const result of results! as ShareGroupDescribeResponse[]) {
                for (const raw of result.groups) {
                  const members: Map<string, ShareGroupMember> = new Map()

                  for (const member of raw.members) {
                    members.set(member.memberId, {
                      id: member.memberId,
                      rackId: member.rackId,
                      memberEpoch: member.memberEpoch,
                      clientId: member.clientId,
                      clientHost: member.clientHost,
                      subscribedTopics: member.subscribedTopicNames,
                      assignments: new Map(
                        member.assignment.topicPartitions.map(({ topicName, partitions }) => [
                          topicName,
                          { topic: topicName, partitions }
                        ])
                      )
                    })
                  }

                  groups.set(raw.groupId, {
                    id: raw.groupId,
                    state: raw.groupState as ConsumerGroupStateValue,
                    groupEpoch: raw.groupEpoch,
                    assignmentEpoch: raw.assignmentEpoch,
                    assignor: raw.assignorName,
                    members,
                    authorizedOperations: raw.authorizedOperations
                  })
                }
              }

              retryCallback(null, groups)
            }
          )
        })
      },
      callback,
      0
    )
  }

  #deleteGroups (options: DeleteGroupsOptions, callback: CallbackWithPromise<void>): void {
    this[kPerformWithRetry](
      'deleteGroups',
      retryCallback => {
        this.#findCoordinator({ keyType: FindCoordinatorKeyTypes.GROUP, keys: options.groups }, (
          error,
          coordinators
        ) => {
          if (error) {
            // FindCoordinator already retried some times so no retry again
            callback(
              new MultipleErrors('Deleting groups failed.', error instanceof MultipleErrors ? error.errors : [error])
            )
            return
          }

          const coordinatorsMap: Map<number, { host: string; port: number; groups: string[] }> = new Map()
          // coordinators must be defined as error was undefined
          for (const coordinator of coordinators!) {
            let coordinatorAggregate = coordinatorsMap.get(coordinator.nodeId)
            if (!coordinatorAggregate) {
              coordinatorAggregate = { host: coordinator.host, port: coordinator.port, groups: [] }
              coordinatorsMap.set(coordinator.nodeId, coordinatorAggregate)
            }

            coordinatorAggregate.groups.push(coordinator.key)
          }

          runConcurrentCallbacks(
            'Deleting groups failed.',
            coordinatorsMap.values(),
            (coordinator, concurrentCallback: Callback<DeleteGroupsResponse>) => {
              this[kPerformWithRetry](
                'deleteGroupsOnCoordinator',
                retryCallback => {
                  this[kGetConnection](coordinator, (error, connection) => {
                    if (error) {
                      retryCallback(error)
                      return
                    }

                    this[kGetApi]<DeleteGroupsRequest, DeleteGroupsResponse>('DeleteGroups', (error, api) => {
                      if (error) {
                        retryCallback(error)
                        return
                      }

                      api!(connection!, coordinator.groups, retryCallback)
                    })
                  })
                },
                concurrentCallback,
                0
              )
            },
            retryCallback as Callback<unknown> as Callback<DeleteGroupsResponse[]>
          )
        })
      },
      callback,
      0
    )
  }

  #removeMembersFromConsumerGroup (
    options: RemoveMembersFromConsumerGroupOptions,
    callback: CallbackWithPromise<void>
  ): void {
    if (!options.members || options.members.length === 0) {
      // Remove all members if none are specified
      this.#describeGroups({ groups: [options.groupId] }, (error, groupsMap) => {
        if (error) {
          callback(new MultipleErrors('Removing members from consumer group failed.', [error]))
          return
        }

        // groupsMap must be defined as error was undefined
        const group = groupsMap!.get(options.groupId)
        /* c8 ignore next 4 - Hard to test */
        if (!group) {
          callback(new MultipleErrors('Removing members from consumer group failed.', []))
          return
        }

        const allMemberIds = Array.from(group.members.keys())
        /* c8 ignore next 4 - Hard to test */
        if (allMemberIds.length === 0) {
          callback(null)
          return
        }

        this.#removeMembersFromConsumerGroup(
          { ...options, members: allMemberIds.map(memberId => ({ memberId })) },
          callback
        )
      })
      return
    }

    this[kPerformWithRetry]<void>(
      'removeMembersFromConsumerGroup',
      retryCallback => {
        this.#findCoordinator({ keyType: FindCoordinatorKeyTypes.GROUP, keys: [options.groupId] }, (
          error,
          coordinators
        ) => {
          if (error) {
            // FindCoordinator already retried some times so no retry again
            callback(
              new MultipleErrors(
                'Removing members from consumer group failed.',
                error instanceof MultipleErrors ? error.errors : [error]
              )
            )
            return
          }

          const coordinator = coordinators!.find(c => c.key === options.groupId)
          /* c8 ignore next 8 - Hard to test */
          if (!coordinator) {
            retryCallback(new Error('Group coordinator not found'))
            return
          }

          this[kGetConnection](coordinator, (error, connection) => {
            if (error) {
              retryCallback(error)
              return
            }

            this[kGetApi]<LeaveGroupRequest, LeaveGroupResponse>('LeaveGroup', (error, api) => {
              if (error) {
                retryCallback(error)
                return
              }

              /* c8 ignore next 5 - Hard to test */
              const members: LeaveGroupRequestMember[] = options.members!.map(member => ({
                memberId: typeof member === 'string' ? member : member.memberId,
                groupInstanceId: null,
                reason: typeof member === 'string' ? 'Not specified' : member.reason
              }))

              if (api!.version >= 3) {
                api!(
                  connection!,
                  options.groupId,
                  members,
                  retryCallback as Callback<unknown> as Callback<LeaveGroupResponse>
                )
                return
              }

              runConcurrentCallbacks<LeaveGroupResponse, LeaveGroupRequestMember>(
                'Removing members from consumer group failed.',
                members,
                (member, concurrentCallback) => {
                  api!(connection!, options.groupId, [member], concurrentCallback)
                },
                error => retryCallback(error)
              )
            })
          })
        })
      },
      error => {
        if (error) {
          callback(new MultipleErrors('Removing members from consumer group failed.', [error]))
          return
        }

        callback(null)
      },
      0
    )
  }

  #findCoordinator (options: FindCoordinatorOptions, callback: CallbackWithPromise<FindCoordinatorResult[]>): void {
    this[kPerformWithRetry]<FindCoordinatorResponse>(
      'findCoordinator',
      retryCallback => {
        this[kGetBootstrapConnection]((error, connection) => {
          if (error) {
            retryCallback(error)
            return
          }

          this[kGetApi]<FindCoordinatorRequest, FindCoordinatorResponse>('FindCoordinator', (error, api) => {
            if (error) {
              retryCallback(error)
              return
            }

            if (api!.version >= 4) {
              api!(connection!, options.keyType, options.keys, retryCallback)
              return
            }

            runConcurrentCallbacks<FindCoordinatorResponse, string>(
              'Finding coordinator failed.',
              options.keys,
              (key, concurrentCallback) => {
                api!(connection!, options.keyType, [key], (error, response) => {
                  if (response) {
                    response.coordinators[0].key = key
                  }

                  concurrentCallback(error, response)
                })
              },
              (error, responses) => {
                if (error) {
                  retryCallback(error)
                  return
                }

                retryCallback(null, {
                  // The caller controls how many keys are looked up, so reduce rather than spread.
                  throttleTimeMs: responses!.reduce((max, response) => Math.max(max, response.throttleTimeMs), 0),
                  coordinators: responses!.flatMap(response => response.coordinators)
                })
              }
            )
          })
        })
      },
      (error, response) => {
        if (error) {
          callback(new MultipleErrors('Finding coordinator failed.', [error]))
          return
        }

        callback(
          null,
          response!.coordinators.map(coordinator => ({
            key: coordinator.key,
            nodeId: coordinator.nodeId,
            host: coordinator.host,
            port: coordinator.port
          }))
        )
      },
      0
    )
  }

  #describeClientQuotas (
    options: DescribeClientQuotasOptions,
    callback: CallbackWithPromise<DescribeClientQuotasResponseEntry[]>
  ): void {
    this[kPerformWithRetry](
      'describeClientQuotas',
      retryCallback => {
        this[kGetBootstrapConnection]((error, connection) => {
          if (error) {
            retryCallback(error)
            return
          }

          this[kGetApi]<DescribeClientQuotasRequest, DescribeClientQuotasResponse>('DescribeClientQuotas', (
            error,
            api
          ) => {
            if (error) {
              retryCallback(error)
              return
            }

            api!(connection!, options.components, options.strict ?? false, retryCallback)
          })
        })
      },
      (error, response) => {
        if (error) {
          callback(new MultipleErrors('Describing client quotas failed.', [error]))
          return
        }

        callback(null, (response as DescribeClientQuotasResponse).entries ?? [])
      },
      0
    )
  }

  #alterClientQuotas (
    options: AlterClientQuotasOptions,
    callback: CallbackWithPromise<AlterClientQuotasResponseEntries[]>
  ): void {
    this[kPerformWithRetry](
      'alterClientQuotas',
      retryCallback => {
        this[kGetBootstrapConnection]((error, connection) => {
          if (error) {
            retryCallback(error)
            return
          }

          this[kGetApi]<AlterClientQuotasRequest, AlterClientQuotasResponse>('AlterClientQuotas', (error, api) => {
            if (error) {
              retryCallback(error)
              return
            }

            api!(connection!, options.entries, options.validateOnly ?? false, retryCallback)
          })
        })
      },
      (error, response) => {
        if (error) {
          callback(new MultipleErrors('Altering client quotas failed.', [error]))
          return
        }

        callback(null, (response as AlterClientQuotasResponse).entries)
      },
      0
    )
  }

  #describeLogDirs (options: DescribeLogDirsOptions, callback: CallbackWithPromise<BrokerLogDirDescription[]>): void {
    this[kMetadata]({ topics: [], forceUpdate: true }, (error, metadata) => {
      /* c8 ignore next 4 - Hard to test */
      if (error) {
        callback(error)
        return
      }

      runConcurrentCallbacks(
        'Describing log dirs failed.',
        // metadata must be defined as error was undefined
        metadata!.brokers,
        ([id, broker], concurrentCallback) => {
          this[kPerformWithRetry]<DescribeLogDirsResponse>(
            'describeLogDirs',
            retryCallback => {
              this[kGetConnection](broker, (error, connection) => {
                if (error) {
                  retryCallback(error)
                  return
                }

                this[kGetApi]<DescribeLogDirsRequest, DescribeLogDirsResponse>('DescribeLogDirs', (error, api) => {
                  if (error) {
                    retryCallback(error)
                    return
                  }

                  api!(connection!, options.topics, retryCallback)
                })
              })
            },
            (error, response) => {
              if (error) {
                concurrentCallback(error)
                return
              }

              concurrentCallback(null, {
                broker: id,
                throttleTimeMs: response!.throttleTimeMs,
                results: response!.results.map(result => ({
                  logDir: result.logDir,
                  topics: result.topics,
                  totalBytes: result.totalBytes,
                  usableBytes: result.usableBytes
                }))
              })
            },
            0
          )
        },
        callback
      )
    })
  }

  #listConsumerGroupOffsets (
    options: ListConsumerGroupOffsetsOptions,
    callback: CallbackWithPromise<ListConsumerGroupOffsetsGroup[]>
  ): void {
    this[kPerformWithRetry](
      'listConsumerGroupOffsets',
      retryCallback => {
        /* c8 ignore next - Hard to test */
        const groupIds = options.groups.map(group => (typeof group === 'string' ? group : group.groupId))

        this.#findCoordinator({ keyType: FindCoordinatorKeyTypes.GROUP, keys: groupIds }, (error, coordinators) => {
          if (error) {
            // FindCoordinator already retried some times so no retry again
            callback(
              new MultipleErrors(
                'Listing consumer group offsets failed.',
                error instanceof MultipleErrors ? error.errors : [error]
              )
            )
            return
          }

          const coordinatorsMap: Map<number, { coordinator: Broker; groupRequests: OffsetFetchRequestGroup[] }> =
            new Map()
          for (const coordinator of coordinators!) {
            const groupRequest: OffsetFetchRequestGroup = {
              groupId: coordinator.key,
              memberId: null,
              memberEpoch: -1
            }

            for (const group of options.groups) {
              if (
                typeof group !== 'string' &&
                group.groupId === coordinator.key &&
                !!group.topics &&
                group.topics.length > 0
              ) {
                groupRequest.topics = group.topics
                break
              }
            }

            let offsetFetchRequestGroups = coordinatorsMap.get(coordinator.nodeId)
            if (!offsetFetchRequestGroups) {
              offsetFetchRequestGroups = { coordinator, groupRequests: [] }
              coordinatorsMap.set(coordinator.nodeId, offsetFetchRequestGroups)
            }

            offsetFetchRequestGroups.groupRequests.push(groupRequest)
          }

          runConcurrentCallbacks(
            'Listing consumer group offsets failed.',
            coordinatorsMap.values(),
            ({ coordinator, groupRequests }, concurrentCallback: Callback<OffsetFetchResponse>) => {
              this[kPerformWithRetry]<OffsetFetchResponse>(
                'offsetFetch',
                retryCallback => {
                  this[kGetConnection](coordinator, (error, connection) => {
                    if (error) {
                      retryCallback(error)
                      return
                    }

                    this[kGetApi]<OffsetFetchRequest, OffsetFetchResponse>('OffsetFetch', (error, api) => {
                      if (error) {
                        retryCallback(error)
                        return
                      }

                      if (api!.version >= 8) {
                        api!(connection!, groupRequests, options.requireStable ?? false, retryCallback)
                        return
                      }

                      runConcurrentCallbacks(
                        'Listing consumer group offsets failed.',
                        groupRequests,
                        (groupRequest, groupCallback: Callback<OffsetFetchResponse>) => {
                          api!(connection!, [groupRequest], options.requireStable ?? false, (error, response) => {
                            if (error) {
                              groupCallback(error)
                              return
                            }

                            const legacyResponse = response as unknown as LegacyOffsetFetchResponse
                            groupCallback(null, {
                              throttleTimeMs: legacyResponse.throttleTimeMs,
                              groups: [
                                {
                                  groupId: groupRequest.groupId,
                                  topics: legacyResponse.topics,
                                  errorCode: legacyResponse.errorCode
                                }
                              ]
                            })
                          })
                        },
                        (error, responses) => {
                          if (error) {
                            retryCallback(error)
                            return
                          }

                          retryCallback(null, {
                            throttleTimeMs: responses!.reduce(
                              (max, response) => Math.max(max, response.throttleTimeMs),
                              0
                            ),
                            groups: responses!.flatMap(response => response.groups)
                          })
                        }
                      )
                    })
                  })
                },
                concurrentCallback,
                0
              )
            },
            (error, responses) => {
              if (error) {
                retryCallback(error)
                return
              }

              retryCallback(
                null,
                // responses must be defined as error was undefined
                responses!.flatMap(r =>
                  r.groups.map(group => ({
                    groupId: group.groupId,
                    topics: group.topics.map(topic => ({
                      name: topic.name,
                      partitions: topic.partitions.map(p => ({
                        partitionIndex: p.partitionIndex,
                        committedOffset: p.committedOffset,
                        committedLeaderEpoch: p.committedLeaderEpoch,
                        metadata: p.metadata
                      }))
                    }))
                  })))
              )
            }
          )
        })
      },
      callback,
      0
    )
  }

  #alterConsumerGroupOffsets (options: AlterConsumerGroupOffsetsOptions, callback: CallbackWithPromise<void>): void {
    this[kPerformWithRetry](
      'alterConsumerGroupOffsets',
      retryCallback => {
        this.#findCoordinator({ keyType: FindCoordinatorKeyTypes.GROUP, keys: [options.groupId] }, (
          error,
          coordinators
        ) => {
          if (error) {
            // FindCoordinator already retried some times so no retry again
            callback(
              new MultipleErrors(
                'Altering consumer group offsets failed.',
                error instanceof MultipleErrors ? error.errors : [error]
              )
            )
            return
          }

          const coordinator = coordinators!.find(c => c.key === options.groupId)
          /* c8 ignore next 9 - Hard to test */
          if (!coordinator) {
            retryCallback(new Error('Group coordinator not found'))
            return
          }

          this[kGetConnection](coordinator, (error, connection) => {
            if (error) {
              retryCallback(error)
              return
            }

            this[kGetApi]<OffsetCommitRequest, OffsetCommitResponse>('OffsetCommit', (error, api) => {
              if (error) {
                retryCallback(error)
                return
              }

              const topics: OffsetCommitRequestTopic[] = []
              for (const topic of options.topics) {
                const partitions = topic.partitionOffsets.map(p => ({
                  partitionIndex: p.partition,
                  committedOffset: p.offset,
                  committedLeaderEpoch: -1,
                  committedMetadata: null
                }))
                topics.push({ name: topic.name, partitions })
              }

              api!(
                connection!,
                options.groupId,
                -1,
                '',
                null,
                topics,
                retryCallback as Callback<unknown> as Callback<OffsetCommitResponse>
              )
            })
          })
        })
      },
      error => {
        if (error) {
          callback(new MultipleErrors('Altering consumer group offsets failed.', [error]))
          return
        }

        callback(null)
      },
      0
    )
  }

  #deleteConsumerGroupOffsets (
    options: DeleteConsumerGroupOffsetsOptions,
    callback: CallbackWithPromise<{ name: string; partitionIndexes: number[] }[]>
  ): void {
    this[kPerformWithRetry]<{ name: string; partitionIndexes: number[] }[]>(
      'deleteConsumerGroupOffsets',
      retryCallback => {
        this.#findCoordinator({ keyType: FindCoordinatorKeyTypes.GROUP, keys: [options.groupId] }, (
          error,
          coordinators
        ) => {
          if (error) {
            // FindCoordinator already retried some times so no retry again
            callback(
              new MultipleErrors(
                'Deleting consumer group offsets failed.',
                error instanceof MultipleErrors ? error.errors : [error]
              )
            )
            return
          }

          const coordinator = coordinators!.find(c => c.key === options.groupId)
          /* c8 ignore next 9 - Hard to test */
          if (!coordinator) {
            retryCallback(new Error('Group coordinator not found'))
            return
          }

          this[kGetConnection](coordinator, (error, connection) => {
            if (error) {
              retryCallback(error)
              return
            }

            this[kGetApi]<OffsetDeleteRequest, OffsetDeleteResponse>('OffsetDelete', (error, api) => {
              if (error) {
                retryCallback(error)
                return
              }

              api!(
                connection!,
                options.groupId,
                options.topics.map(t => ({
                  name: t.name,
                  partitions: t.partitionIndexes.map(p => ({ partitionIndex: p }))
                })),
                (error, response) => {
                  if (error) {
                    retryCallback(error)
                    return
                  }

                  retryCallback(
                    null,
                    (response as OffsetDeleteResponse).topics.map(topic => ({
                      name: topic.name,
                      partitionIndexes: topic.partitions.map(p => p.partitionIndex)
                    }))
                  )
                }
              )
            })
          })
        })
      },
      (error, results) => {
        if (error) {
          callback(new MultipleErrors('Deleting consumer group offsets failed.', [error]))
          return
        }

        callback(null, results!)
      },
      0
    )
  }

  #listShareGroupOffsets (
    options: ListShareGroupOffsetsOptions,
    callback: CallbackWithPromise<ListShareGroupOffsetsGroup[]>
  ): void {
    this[kPerformWithRetry](
      'listShareGroupOffsets',
      retryCallback => {
        const groupIds = options.groups.map(group => (typeof group === 'string' ? group : group.groupId))

        this.#findCoordinator({ keyType: FindCoordinatorKeyTypes.GROUP, keys: groupIds }, (error, coordinators) => {
          if (error) {
            // FindCoordinator already retried some times so no retry again
            callback(
              new MultipleErrors(
                'Listing share group offsets failed.',
                error instanceof MultipleErrors ? error.errors : [error]
              )
            )
            return
          }

          const coordinatorsMap: Map<number, { coordinator: Broker; groups: DescribeShareGroupOffsetsRequestGroup[] }> =
            new Map()
          for (const coordinator of coordinators!) {
            // Without topics, the broker describes all the topics of the group
            let topics: DescribeShareGroupOffsetsRequestGroup['topics'] = null

            for (const group of options.groups) {
              if (typeof group !== 'string' && group.groupId === coordinator.key && group.topics?.length) {
                topics = group.topics.map(topic => ({ topicName: topic.name, partitions: topic.partitionIndexes }))
                break
              }
            }

            let requestGroups = coordinatorsMap.get(coordinator.nodeId)
            if (!requestGroups) {
              requestGroups = { coordinator, groups: [] }
              coordinatorsMap.set(coordinator.nodeId, requestGroups)
            }

            requestGroups.groups.push({ groupId: coordinator.key, topics })
          }

          runConcurrentCallbacks(
            'Listing share group offsets failed.',
            coordinatorsMap.values(),
            ({ coordinator, groups }, concurrentCallback: Callback<DescribeShareGroupOffsetsResponse>) => {
              this[kPerformWithRetry]<DescribeShareGroupOffsetsResponse>(
                'describeShareGroupOffsets',
                retryCallback => {
                  this[kGetConnection](coordinator, (error, connection) => {
                    if (error) {
                      retryCallback(error)
                      return
                    }

                    this[kGetApi]<DescribeShareGroupOffsetsRequest, DescribeShareGroupOffsetsResponse>(
                      'DescribeShareGroupOffsets',
                      (error, api) => {
                        if (error) {
                          retryCallback(error)
                          return
                        }

                        api!(connection!, groups, retryCallback)
                      }
                    )
                  })
                },
                concurrentCallback,
                0
              )
            },
            (error, responses) => {
              if (error) {
                retryCallback(error)
                return
              }

              retryCallback(
                null,
                responses!.flatMap(response =>
                  response.groups.map(group => ({
                    groupId: group.groupId,
                    topics: group.topics.map(topic => ({
                      name: topic.topicName,
                      partitions: topic.partitions.map(({ partitionIndex, startOffset, leaderEpoch, lag }) => ({
                        partitionIndex,
                        startOffset,
                        leaderEpoch,
                        lag
                      }))
                    }))
                  })))
              )
            }
          )
        })
      },
      callback,
      0
    )
  }

  #alterShareGroupOffsets (options: AlterShareGroupOffsetsOptions, callback: CallbackWithPromise<void>): void {
    this[kPerformWithRetry](
      'alterShareGroupOffsets',
      retryCallback => {
        this.#findCoordinator({ keyType: FindCoordinatorKeyTypes.GROUP, keys: [options.groupId] }, (
          error,
          coordinators
        ) => {
          if (error) {
            // FindCoordinator already retried some times so no retry again
            callback(
              new MultipleErrors(
                'Altering share group offsets failed.',
                error instanceof MultipleErrors ? error.errors : [error]
              )
            )
            return
          }

          const coordinator = coordinators!.find(c => c.key === options.groupId)
          /* c8 ignore next 4 - Hard to test */
          if (!coordinator) {
            retryCallback(new Error('Group coordinator not found'))
            return
          }

          this[kGetConnection](coordinator, (error, connection) => {
            if (error) {
              retryCallback(error)
              return
            }

            this[kGetApi]<AlterShareGroupOffsetsRequest, AlterShareGroupOffsetsResponse>(
              'AlterShareGroupOffsets',
              (error, api) => {
                if (error) {
                  retryCallback(error)
                  return
                }

                api!(
                  connection!,
                  options.groupId,
                  options.topics.map(topic => ({
                    topicName: topic.name,
                    partitions: topic.partitionOffsets.map(p => ({ partitionIndex: p.partition, startOffset: p.offset }))
                  })),
                  retryCallback as Callback<unknown> as Callback<AlterShareGroupOffsetsResponse>
                )
              }
            )
          })
        })
      },
      error => {
        if (error) {
          callback(new MultipleErrors('Altering share group offsets failed.', [error]))
          return
        }

        callback(null)
      },
      0
    )
  }

  #deleteShareGroupOffsets (options: DeleteShareGroupOffsetsOptions, callback: CallbackWithPromise<void>): void {
    this[kPerformWithRetry](
      'deleteShareGroupOffsets',
      retryCallback => {
        this.#findCoordinator({ keyType: FindCoordinatorKeyTypes.GROUP, keys: [options.groupId] }, (
          error,
          coordinators
        ) => {
          if (error) {
            // FindCoordinator already retried some times so no retry again
            callback(
              new MultipleErrors(
                'Deleting share group offsets failed.',
                error instanceof MultipleErrors ? error.errors : [error]
              )
            )
            return
          }

          const coordinator = coordinators!.find(c => c.key === options.groupId)
          /* c8 ignore next 4 - Hard to test */
          if (!coordinator) {
            retryCallback(new Error('Group coordinator not found'))
            return
          }

          this[kGetConnection](coordinator, (error, connection) => {
            if (error) {
              retryCallback(error)
              return
            }

            this[kGetApi]<DeleteShareGroupOffsetsRequest, DeleteShareGroupOffsetsResponse>(
              'DeleteShareGroupOffsets',
              (error, api) => {
                if (error) {
                  retryCallback(error)
                  return
                }

                api!(
                  connection!,
                  options.groupId,
                  options.topics,
                  retryCallback as Callback<unknown> as Callback<DeleteShareGroupOffsetsResponse>
                )
              }
            )
          })
        })
      },
      error => {
        if (error) {
          callback(new MultipleErrors('Deleting share group offsets failed.', [error]))
          return
        }

        callback(null)
      },
      0
    )
  }

  #getConfigRequestsDistributedToBrokers<T extends { resourceType: ConfigResourceTypeValue; resourceName: string }> (
    resources: T[]
  ): Map<number, T[]> {
    const brokerConfigResourceMap = new Map<number, T[]>()
    for (const resource of resources) {
      if (
        resource.resourceType === ConfigResourceTypes.BROKER ||
        resource.resourceType === ConfigResourceTypes.BROKER_LOGGER
      ) {
        if (!brokerConfigResourceMap.has(Number(resource.resourceName))) {
          brokerConfigResourceMap.set(Number(resource.resourceName), [])
        }
        brokerConfigResourceMap.get(Number(resource.resourceName))!.push(resource)
      } else {
        if (!brokerConfigResourceMap.has(-1)) {
          brokerConfigResourceMap.set(-1, [])
        }
        brokerConfigResourceMap.get(-1)!.push(resource)
      }
    }
    return brokerConfigResourceMap
  }

  #getAnyOrSpecificBrokerConnection (brokerId: number, callback: CallbackWithPromise<Connection>): void {
    if (brokerId === -1) {
      this[kGetBootstrapConnection](callback)
      return
    }

    this[kMetadata]({ topics: [], forceUpdate: true }, (error, metadata) => {
      /* c8 ignore next 4 - Hard to test */
      if (error) {
        callback(error)
        return
      }

      const brokerInstance = metadata!.brokers.get(brokerId)
      /* c8 ignore next 4 - Hard to test */
      if (!brokerInstance) {
        callback(new Error(`Broker with id ${brokerId} not found in cluster.`))
        return
      }

      this[kGetConnection](brokerInstance, callback)
    })
  }

  #describeConfigs (options: DescribeConfigsOptions, callback: CallbackWithPromise<ConfigDescription[]>): void {
    runConcurrentCallbacks(
      'Describing configs failed.',
      this.#getConfigRequestsDistributedToBrokers(options.resources),
      ([brokerId, resources], concurrentCallback: Callback<ConfigDescription[]>) => {
        this.#describeConfigsOnBroker({ ...options, resources }, brokerId, concurrentCallback)
      },
      (error, results) => {
        callback(error, results?.flat())
      }
    )
  }

  #describeConfigsOnBroker (
    options: DescribeConfigsOptions,
    broker: number | Connection,
    callback: CallbackWithPromise<ConfigDescription[]>
  ): void {
    if (typeof broker === 'number') {
      this.#getAnyOrSpecificBrokerConnection(broker, (error, connection) => {
        /* c8 ignore next 4 - Hard to test */
        if (error) {
          callback(error)
          return
        }

        this.#describeConfigsOnBroker(options, connection!, callback)
      })
      return
    }

    this[kPerformWithRetry](
      'describeConfigs',
      retryCallback => {
        this[kGetApi]<DescribeConfigsRequest, DescribeConfigsResponse>('DescribeConfigs', (error, api) => {
          if (error) {
            retryCallback(error)
            return
          }

          api!(
            broker,
            options.resources,
            options.includeSynonyms ?? false,
            options.includeDocumentation ?? false,
            retryCallback
          )
        })
      },
      (error, response) => {
        if (error) {
          callback(error)
          return
        }

        const resultsWithoutErrors = (response as DescribeConfigsResponse).results.map(result => ({
          resourceType: result.resourceType,
          resourceName: result.resourceName,
          configs: result.configs
        }))
        callback(null, resultsWithoutErrors)
      },
      0
    )
  }

  #alterConfigs (options: AlterConfigsOptions, callback: CallbackWithPromise<void>): void {
    runConcurrentCallbacks(
      'Altering configs failed.',
      this.#getConfigRequestsDistributedToBrokers(options.resources),
      ([brokerId, resources], concurrentCallback) => {
        this.#alterConfigsOnBroker({ ...options, resources }, brokerId, concurrentCallback)
      },
      error => {
        callback(error)
      }
    )
  }

  #alterConfigsOnBroker (
    options: AlterConfigsOptions,
    broker: number | Connection,
    callback: CallbackWithPromise<void>
  ): void {
    if (typeof broker === 'number') {
      this.#getAnyOrSpecificBrokerConnection(broker, (error, connection) => {
        /* c8 ignore next 4 - Hard to test */
        if (error) {
          callback(error)
          return
        }

        this.#alterConfigsOnBroker(options, connection!, callback)
      })
      return
    }

    this[kPerformWithRetry](
      'alterConfigs',
      retryCallback => {
        this[kGetApi]<AlterConfigsRequest, AlterConfigsResponse>('AlterConfigs', (error, api) => {
          if (error) {
            retryCallback(error)
            return
          }

          api!(
            broker,
            options.resources,
            options.validateOnly ?? false,
            retryCallback as CallbackWithPromise<AlterConfigsResponse>
          )
        })
      },
      callback,
      0
    )
  }

  #incrementalAlterConfigs (options: IncrementalAlterConfigsOptions, callback: CallbackWithPromise<void>): void {
    runConcurrentCallbacks(
      'Incrementally altering configs failed.',
      this.#getConfigRequestsDistributedToBrokers(options.resources),
      ([brokerId, resources], concurrentCallback) => {
        this.#incrementalAlterConfigsOnBroker({ ...options, resources }, brokerId, concurrentCallback)
      },
      error => {
        callback(error)
      }
    )
  }

  #incrementalAlterConfigsOnBroker (
    options: IncrementalAlterConfigsOptions,
    broker: number | Connection,
    callback: CallbackWithPromise<void>
  ): void {
    if (typeof broker === 'number') {
      this.#getAnyOrSpecificBrokerConnection(broker, (error, connection) => {
        /* c8 ignore next 4 - Hard to test */
        if (error) {
          callback(error)
          return
        }

        this.#incrementalAlterConfigsOnBroker(options, connection!, callback)
      })
      return
    }

    this[kPerformWithRetry](
      'incrementalAlterConfigs',
      retryCallback => {
        this[kGetApi]<IncrementalAlterConfigsRequest, IncrementalAlterConfigsResponse>('IncrementalAlterConfigs', (
          error,
          api
        ) => {
          if (error) {
            retryCallback(error)
            return
          }

          api!(
            broker,
            options.resources,
            options.validateOnly ?? false,
            retryCallback as CallbackWithPromise<IncrementalAlterConfigsResponse>
          )
        })
      },
      callback,
      0
    )
  }

  #createAcls (options: CreateAclsOptions, callback: CallbackWithPromise<void>): void {
    this[kPerformWithRetry](
      'createAcls',
      retryCallback => {
        this[kGetBootstrapConnection]((error, connection) => {
          if (error) {
            retryCallback(error, undefined)
            return
          }

          this[kGetApi]<CreateAclsRequest, CreateAclsResponse>('CreateAcls', (error, api) => {
            if (error) {
              retryCallback(error, undefined)
              return
            }

            api!(connection!, options.creations, retryCallback)
          })
        })
      },
      error => {
        if (error) {
          callback(new MultipleErrors('Creating ACLs failed.', [error]), undefined)
          return
        }

        callback(null, undefined)
      },
      0
    )
  }

  #describeAcls (options: DescribeAclsOptions, callback: CallbackWithPromise<DescribeAclsResponseResource[]>): void {
    this[kPerformWithRetry]<DescribeAclsResponse>(
      'describeAcls',
      retryCallback => {
        this[kGetBootstrapConnection]((error, connection) => {
          if (error) {
            retryCallback(error)
            return
          }

          this[kGetApi]<DescribeAclsRequest, DescribeAclsResponse>('DescribeAcls', (error, api) => {
            if (error) {
              retryCallback(error)
              return
            }

            api!(connection!, options.filter, retryCallback)
          })
        })
      },
      (error, response) => {
        if (error) {
          callback(new MultipleErrors('Describing ACLs failed.', [error]))
          return
        }

        callback(null, response!.resources)
      },
      0
    )
  }

  #deleteAcls (options: DeleteAclsOptions, callback: CallbackWithPromise<Acl[]>): void {
    this[kPerformWithRetry]<DeleteAclsResponse>(
      'deleteAcls',
      retryCallback => {
        this[kGetBootstrapConnection]((error, connection) => {
          if (error) {
            retryCallback(error)
            return
          }

          this[kGetApi]<DeleteAclsRequest, DeleteAclsResponse>('DeleteAcls', (error, api) => {
            if (error) {
              retryCallback(error)
              return
            }

            api!(connection!, options.filters, retryCallback)
          })
        })
      },
      (error, response) => {
        if (error) {
          callback(new MultipleErrors('Deleting ACLs failed.', [error]))
          return
        }

        callback(
          null,
          response!.filterResults.flatMap(results =>
            results.matchingAcls.map(acl => {
              return {
                resourceType: acl.resourceType,
                resourceName: acl.resourceName,
                resourcePatternType: acl.resourcePatternType,
                principal: acl.principal,
                host: acl.host,
                operation: acl.operation,
                permissionType: acl.permissionType
              }
            }))
        )
      },
      0
    )
  }

  #deleteRecords (options: DeleteRecordsOptions, callback: CallbackWithPromise<DeletedRecordsTopic[]>): void {
    this[kPerformWithRetry](
      'deleteRecords',
      retryCallback => {
        this[kMetadata]({ topics: options.topics.map(topic => topic.name), forceUpdate: true }, (error, metadata) => {
          if (error) {
            // Metadata request already retried some times so no retry again
            callback(error)
            return
          }

          const requests = new Map<Broker, DeleteRecordsRequestTopics[]>()

          for (const topic of options.topics) {
            for (const partition of topic.partitions) {
              // metadata!.topics.get(topic.name) must be defined as the metadata request was successful
              const topicData = metadata!.topics.get(topic.name)!

              const targetPartitionData = topicData.partitions[partition.partition]
              /* c8 ignore next 4 - Hard to test */
              if (!targetPartitionData) {
                retryCallback(new UserError('Unknown partition.'))
                return
              }

              const broker = metadata!.brokers.get(targetPartitionData.leader)!

              let leaderRequests = requests.get(broker)
              if (!leaderRequests) {
                leaderRequests = []
                requests.set(broker, leaderRequests)
              }

              let topicRequest = leaderRequests.find(tr => tr.name === topic.name)
              if (!topicRequest) {
                topicRequest = { name: topic.name, partitions: [] }
                leaderRequests.push(topicRequest)
              }

              topicRequest.partitions.push({
                partitionIndex: partition.partition,
                offset: partition.offset
              })
            }
          }

          runConcurrentCallbacks(
            'Deleting records failed.',
            requests,
            ([leader, requests], concurrentCallback: Callback<DeleteRecordsResponse>) => {
              this[kPerformWithRetry](
                'deleteRecordsOnLeader',
                retryCallback => {
                  this[kGetConnection](leader, (error, connection) => {
                    if (error) {
                      retryCallback(error)
                      return
                    }
                    this[kGetApi]<DeleteRecordsRequest, DeleteRecordsResponse>('DeleteRecords', (error, api) => {
                      if (error) {
                        retryCallback(error)
                        return
                      }

                      api!(connection!, requests, this[kOptions].timeout!, retryCallback)
                    })
                  })
                },
                concurrentCallback,
                0
              )
            },
            (error, responses) => {
              if (error) {
                // Do not retry failed deletion requests
                callback(error)
                return
              }

              const deletedRecordsByTopic = new Map<string, DeletedRecordsTopic>()

              for (const response of responses as DeleteRecordsResponse[]) {
                for (const topic of response.topics) {
                  let topicDeletedRecords = deletedRecordsByTopic.get(topic.name)
                  if (!topicDeletedRecords) {
                    topicDeletedRecords = { name: topic.name, partitions: [] }
                    deletedRecordsByTopic.set(topic.name, topicDeletedRecords)
                  }

                  for (const partition of topic.partitions) {
                    topicDeletedRecords.partitions.push({
                      partition: partition.partitionIndex,
                      lowWatermark: partition.lowWatermark
                    })
                  }
                }
              }

              retryCallback(null, Array.from(deletedRecordsByTopic.values()))
            }
          )
        })
      },
      callback,
      0
    )
  }

  #listOffsets (options: AdminListOffsetsOptions, callback: CallbackWithPromise<ListedOffsetsTopic[]>): void {
    this[kPerformWithRetry](
      'listOffsets',
      retryCallback => {
        this[kMetadata]({ topics: options.topics.map(topic => topic.name), forceUpdate: true }, (error, metadata) => {
          if (error) {
            // Metadata request already retried some times so no retry again
            callback(error)
            return
          }

          // metadata must be defined at this point
          const { topics, brokers } = metadata!

          const requests = new Map<Broker, ListOffsetsRequestTopic[]>()

          for (const topic of options.topics) {
            for (const partition of topic.partitions) {
              // topics.get(topic.name) must be defined as the metadata request was successful
              const topicData = topics.get(topic.name)!

              const targetPartitionData = topicData.partitions[partition.partitionIndex]
              /* c8 ignore next 4 - Hard to test */
              if (!targetPartitionData) {
                retryCallback(new UserError('Unknown partition.'))
                return
              }

              const broker = brokers.get(targetPartitionData.leader)!

              let leaderRequests = requests.get(broker)
              if (!leaderRequests) {
                leaderRequests = []
                requests.set(broker, leaderRequests)
              }

              let topicRequest = leaderRequests.find(t => t.name === topic.name)
              if (!topicRequest) {
                topicRequest = { name: topic.name, partitions: [] }
                leaderRequests.push(topicRequest)
              }

              topicRequest.partitions.push({
                partitionIndex: partition.partitionIndex,
                currentLeaderEpoch: targetPartitionData.leaderEpoch,
                /* c8 ignore next - Hard to test */
                timestamp: partition.timestamp ?? -1n
              })
            }
          }

          runConcurrentCallbacks(
            'Listing offsets failed.',
            requests,
            ([leader, requests], concurrentCallback: Callback<ListOffsetsResponse>) => {
              this[kPerformWithRetry](
                'listOffsets',
                retryCallback => {
                  this[kGetConnection](leader, (error, connection) => {
                    if (error) {
                      retryCallback(error)
                      return
                    }
                    this[kGetApi]<ListOffsetsRequest, ListOffsetsResponse>('ListOffsets', (error, api) => {
                      if (error) {
                        retryCallback(error)
                        return
                      }

                      api!(
                        connection!,
                        -1,
                        options.isolationLevel ?? FetchIsolationLevels.READ_UNCOMMITTED,
                        requests,
                        retryCallback
                      )
                    })
                  })
                },
                concurrentCallback,
                0
              )
            },
            (error, responses) => {
              if (error) {
                retryCallback(error)
                return
              }

              const ret: ListedOffsetsTopic[] = []

              for (const response of responses as ListOffsetsResponse[]) {
                for (const topic of response.topics) {
                  let topicOffsets = ret.find(t => t.name === topic.name)
                  if (!topicOffsets) {
                    topicOffsets = { name: topic.name, partitions: [] }
                    ret.push(topicOffsets)
                  }
                  for (const partition of topic.partitions) {
                    topicOffsets.partitions.push({
                      offset: partition.offset,
                      timestamp: partition.timestamp,
                      partitionIndex: partition.partitionIndex,
                      leaderEpoch: partition.leaderEpoch
                    })
                  }
                }
              }

              retryCallback(null, ret)
            }
          )
        })
      },
      callback,
      0
    )
  }
}
