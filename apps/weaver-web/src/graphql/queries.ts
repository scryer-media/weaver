// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { gql } from "urql";

const FACADE_QUEUE_ITEM_FIELDS = `
  fragment FacadeQueueItemFields on QueueItem {
    id
    name
    protocol
    displayTitle
    originalTitle
    status: state
    deliveryStage
    waitReason
    downloadWait
    downloadWaitReason
    downloadWaitServers
    downloadWaitDetail
    downloadRetryAtEpochMs
    progressPercent
    totalBytes
    downloadedBytes
    optionalRecoveryBytes
    optionalRecoveryDownloadedBytes
    remainingBytes
    wantedBytes
    phaseProgress {
      phase
      completedBytes
      totalBytes
      progressPercent
      rateBps
      estimatedRemainingMs
      startedAtEpochMs
      updatedAtEpochMs
    }
    failedBytes
    health
    hasPassword
    category: storedCategory
    tags
    metadata: attributes {
      key
      value
    }
  }
`;

const QUEUE_TABLE_ITEM_FIELDS = `
  fragment QueueTableItemFields on QueueItem {
    id
    name
    protocol
    displayTitle
    originalTitle
    status: state
    deliveryStage
    error
    failure {
      code
      file
    }
    waitReason
    downloadWait
    downloadWaitReason
    downloadWaitServers
    downloadWaitDetail
    downloadRetryAtEpochMs
    diskNeedBytes
    diskFreeBytes
    diskWrite {
      volume
      slow
      draining
    }
    progressPercent
    totalBytes
    downloadedBytes
    optionalRecoveryBytes
    optionalRecoveryDownloadedBytes
    remainingBytes
    wantedBytes
    phaseProgress {
      phase
      completedBytes
      totalBytes
      progressPercent
      rateBps
      estimatedRemainingMs
      startedAtEpochMs
      updatedAtEpochMs
    }
    failedBytes
    health
    hasPassword
    category: storedCategory
    tags
    metadata: attributes {
      key
      value
    }
  }
`;

export const FACADE_HISTORY_ITEM_FIELDS = `
  fragment FacadeHistoryItemFields on HistoryItem {
    id
    name
    protocol
    displayTitle
    originalTitle
    status: state
    progressPercent
    totalBytes
    downloadedBytes
    optionalRecoveryBytes
    optionalRecoveryDownloadedBytes
    failedBytes
    health
    hasPassword
    category: storedCategory
    tags
    outputDir
    outputShare {
      host
      port
      share
      path
    }
    createdAt
    completedAt
    deleteOperation {
      operationId
      state
      locked
      deleteFiles
      errorMessage
    }
    metadata: attributes {
      key
      value
    }
  }
`;

export const HISTORY_TABLE_ITEM_FIELDS = `
  fragment HistoryTableItemFields on HistoryItem {
    id
    name
    protocol
    displayTitle
    originalTitle
    status: state
    error
    failure {
      code
      file
    }
    totalBytes
    health
    category: storedCategory
    completedAt
    deleteOperation {
      operationId
      state
      locked
      deleteFiles
      errorMessage
    }
  }
`;

const DOWNLOAD_SUMMARY_FIELDS = `
  fragment DownloadSummaryFields on DownloadSummary {
    layout
    nodes {
      id
      parentId
      kind
      name
      volumes
      extracted
      givenUp
      reason
      encrypted
      encryptedHeaders
      passwordNeeded
      passwordOrigin
    }
    nodeCount
    maxDepth
    recovery {
      kind
      outcome
      sets {
        blocksReachable
        damagedSlices
        outcome
        slicesRepaired
      }
      setCount
    }
    recoveryCount
    post {
      files
      articles
      missingArticles
      failedArticles
      oldestPost
      newestPost
      groups
    }
  }
`;

const SERVER_FIELDS = `
  fragment ServerFields on Server {
    routing: route { failover legs { egressId weight path { kind directFallback rungs { kind proxyId poolId chainIds } } } }
    routingStatus { state selectedProxyId failures { proxyId message code params } }
    id
    host
    port
    tls
    connections
    active
    supportsPipelining
    priority
    backfill
    retentionDays
    maxDownloadSpeed
    tlsNameMismatchCertificateFingerprint
    tlsCipherSuite
    tlsHonorsClientCipherOrder
    downloadQuota {
      enabled
      period
      limitBytes
      resetTimeMinutesLocal
      weeklyResetWeekday
      monthlyResetDay
      usedBytes
      reservedBytes
      remainingBytes
      blocked
      windowStartsAtEpochMs
      windowEndsAtEpochMs
      timezone {
        name
        offsetSeconds
      }
    }
  }
`;

const SERVER_DETAILS_FIELDS = `
  fragment ServerDetailsFields on ServerDetails {
    routing: route { failover legs { egressId weight path { kind directFallback rungs { kind proxyId poolId chainIds } } } }
    routingStatus { state selectedProxyId failures { proxyId message code params } }
    id
    host
    port
    tls
    username
    connections
    active
    supportsPipelining
    priority
    backfill
    retentionDays
    maxDownloadSpeed
    tlsNameMismatchCertificateDerBase64
    tlsNameMismatchCertificateFingerprint
    tlsCipherSuite
    tlsHonorsClientCipherOrder
    downloadQuota {
      enabled
      period
      limitBytes
      resetTimeMinutesLocal
      weeklyResetWeekday
      monthlyResetDay
      usedBytes
      reservedBytes
      remainingBytes
      blocked
      windowStartsAtEpochMs
      windowEndsAtEpochMs
      timezone {
        name
        offsetSeconds
      }
    }
  }
`;

export const SEEDING_POLICY_FIELDS = `
  fragment SeedingPolicyFields on SeedingPolicySettings {
    ratioGoal {
      state
      value
    }
    seedTimeGoalMinutes {
      state
      value
    }
    inactiveGoalMinutes {
      state
      value
    }
    mode {
      state
      value
    }
    action {
      state
      value
    }
    seedTimeCounting {
      state
      value
    }
  }
`;

const CATEGORY_FIELDS = `
  fragment CategoryFields on Category {
    id
    name
    destDir
    aliases
    seeding {
      ...SeedingPolicyFields
    }
    torrentRoute
    unpack
    uploadCap {
      state
      value
    }
  }
  ${SEEDING_POLICY_FIELDS}
`;

export const VERSION_QUERY = gql`
  query Version {
    version
    dismissedConfirmations
    scriptOffer
    settings {
      torrent {
        crossSeedInBuild
        crossSeedEnabled
        searchInBuild
        rssInBuild
        i2pBrowsingInBuild
      }
    }
  }
`;

export const UPDATE_STATUS_QUERY = gql`
  query UpdateStatus {
    updateStatus {
      currentVersion
      latestVersion
      updateAvailable
      releaseUrl
      publishedAtEpochMs
      checking
      lastCheckedAtEpochMs
      lastSuccessfulCheckAtEpochMs
      lastError
    }
  }
`;

export const UPDATE_STATUS_SUBSCRIPTION = gql`
  subscription UpdateStatusUpdates {
    updateStatusUpdates {
      currentVersion
      latestVersion
      updateAvailable
      releaseUrl
      publishedAtEpochMs
      checking
      lastCheckedAtEpochMs
      lastSuccessfulCheckAtEpochMs
      lastError
    }
  }
`;

export const CHECK_FOR_UPDATES_MUTATION = gql`
  mutation CheckForUpdates {
    checkForUpdates {
      currentVersion
      latestVersion
      updateAvailable
      releaseUrl
      publishedAtEpochMs
      checking
      lastCheckedAtEpochMs
      lastSuccessfulCheckAtEpochMs
      lastError
    }
  }
`;

const APPLICATION_UPGRADE_FIELDS = `
  currentVersion
  updateVersion
  updateTag
  updateAvailable
  installationKind
  managementOwner
  eligible
  eligibilityReason
  activeRun {
    runId
    status
    phase
    downloadedBytes
    totalBytes
    targetVersion
    targetTag
    fromVersion
    error
    failure
    startedAtEpochMs
    completedAtEpochMs
  }
  latestRun {
    runId
    status
    phase
    downloadedBytes
    totalBytes
    targetVersion
    targetTag
    fromVersion
    error
    failure
    startedAtEpochMs
    completedAtEpochMs
  }
`;

export const APPLICATION_UPGRADE_STATUS_QUERY = gql`
  query ApplicationUpgradeStatus {
    applicationUpgradeStatus {
      ${APPLICATION_UPGRADE_FIELDS}
    }
  }
`;

export const APPLICATION_UPGRADE_SUBSCRIPTION = gql`
  subscription ApplicationUpgradeUpdates {
    applicationUpgradeUpdates {
      ${APPLICATION_UPGRADE_FIELDS}
    }
  }
`;

export const START_APPLICATION_UPGRADE_MUTATION = gql`
  mutation StartApplicationUpgrade($input: StartApplicationUpgradeInput!) {
    startApplicationUpgrade(input: $input) {
      run {
        runId
        status
        phase
        downloadedBytes
        totalBytes
        targetVersion
        targetTag
        fromVersion
        error
        failure
        startedAtEpochMs
        completedAtEpochMs
      }
    }
  }
`;

export const BROWSE_DIRECTORIES_QUERY = gql`
  query BrowseDirectories($path: String) {
    browseDirectories(path: $path) {
      currentPath
      parentPath
      entries {
        name
        path
      }
    }
  }
`;

export const BROWSE_FILES_QUERY = gql`
  query BrowseFiles($path: String) {
    browseDirectories(path: $path, includeFiles: true) {
      currentPath
      parentPath
      entries {
        name
        path
      }
      files {
        name
        path
      }
    }
  }
`;

export const CREATE_DIRECTORY_MUTATION = gql`
  mutation CreateDirectory($path: String!, $name: String!) {
    createDirectory(path: $path, name: $name) {
      currentPath
      parentPath
      entries {
        name
        path
      }
    }
  }
`;

export const JOB_OUTPUT_FILES_QUERY = gql`
  query JobOutputFiles($jobId: Int!, $first: Int, $after: String) {
    jobOutputFiles(jobId: $jobId, first: $first, after: $after) {
      outputDir
      files {
        name
        path
        sizeBytes
      }
      totalBytes
      totalCount
      archived
      onShare
      nextCursor
    }
  }
`;

/** A later page of a job's output files: the totals came with the first. */
export const JOB_OUTPUT_FILES_PAGE_QUERY = gql`
  query JobOutputFilesPage($jobId: Int!, $first: Int, $after: String) {
    jobOutputFiles(jobId: $jobId, first: $first, after: $after) {
      files {
        name
        path
        sizeBytes
      }
      nextCursor
    }
  }
`;

/** The first files of a job as the queue inspector lists them, and how many there are. */
export const JOB_OUTPUT_FILES_INSPECTOR_QUERY = gql`
  query JobOutputFilesInspector($jobId: Int!, $first: Int) {
    jobOutputFiles(jobId: $jobId, first: $first) {
      outputDir
      files {
        name
        path
        sizeBytes
      }
      totalCount
    }
  }
`;

/** One page of a job's older events, before an event's cursor. */
export const JOB_EVENTS_BEFORE_QUERY = gql`
  query JobEventsBefore($jobId: Int!, $before: String, $limit: Int) {
    jobEvents(jobId: $jobId, before: $before, limit: $limit) {
      kind
      fileId
      message
      timestamp
      cursor
    }
  }
`;

const GENERAL_SETTINGS_FIELDS = `
  fragment GeneralSettingsFields on GeneralSettings {
    dataDir
    intermediateDir
    completeDir
    cleanupAfterExtract
    deleteFailedJobFiles
    historyRetentionDays
    maxRetries
    propagationDelaySecs
    maxConcurrentNzbs
    enableSrrdbLookup
    duplicatePolicy {
      strictActiveOrSuccess
      strictFailedOrCancelled
      articleLayoutActiveOrSuccess
      articleLayoutFailedOrCancelled
      articleSet
      normalizedName
    }
    watchFolder {
      mode
      path
      pollIntervalSecs
      stabilitySecs
      categoryFromSubfolders
      scanningPaused
    }
  }
`;

const DOWNLOAD_BLOCK_FIELDS = `
  fragment DownloadBlockFields on DownloadBlock {
    kind
    egressId
    egressName
    usedBytes
    limitBytes
    remainingBytes
    windowStartsAtEpochMs
    windowEndsAtEpochMs
    timezone {
      name
      offsetSeconds
    }
    scheduledSpeedLimit
    speedLimitInForce
    speedLimitBySchedule
    scheduleHoldReason
    resumeAtEpochMs
  }
`;

const METRICS_FIELDS = `
  fragment MetricsFields on Metrics {
    bytesDownloaded
    bytesDecoded
    bytesCommitted
    downloadQueueDepth
    articlesInFlight
    activeDecodes
    decodePending
    decodePendingBytes
    decodeActiveBytes
    commitPending
    writeBufferedBytes
    writeBufferedSegments
    directWriteEvictions
    decodePressureSoftLimitBytes
    decodePressureHardLimitBytes
    writePressureSoftLimitBytes
    writePressureHardLimitBytes
    downloadPressureState
    downloadPressureReason
    downloadPressureStallsTotal
    downloadPressureStallDurationMs
    downloadPressureCurrentStallMs
    segmentsDownloaded
    segmentsDecoded
    segmentsCommitted
    articlesNotFound
    decodeErrors
    verifyActive
    repairActive
    extractActive
    segmentsRetried
    segmentsFailedPermanent
    downloadFailuresArticleNotFound
    downloadFailuresCapacityUnavailable
    downloadFailuresTransient
    downloadFailuresAuth
    downloadFailuresPermanent
    currentDownloadSpeed
    crcErrors
    recoveryQueueDepth
    articlesPerSec
    decodeRateMbps
  }
`;

const JOB_TIMELINE_FIELDS = `
  fragment JobTimelineFields on JobTimeline {
    startedAt
    endedAt
    outcome
    lanes {
      stage
      spans {
        startedAt
        endedAt
        state
        label
      }
    }
    extractionGroups {
      setName
      members {
        member
        state
        error
        spans {
          kind
          startedAt
          endedAt
          state
          label
        }
      }
    }
  }
`;

const API_KEY_FIELDS = `
  fragment ApiKeyFields on ApiKey {
    id
    name
    scope
    createdAt
    lastUsedAt
  }
`;

const RSS_RULE_FIELDS = `
  fragment RssRuleFields on RssRule {
    id
    feedId
    sortOrder
    enabled
    action
    titleRegex
    itemCategories
    minSizeBytes
    maxSizeBytes
    categoryOverride
    metadata {
      key
      value
    }
  }
`;

const RSS_FEED_FIELDS = `
  fragment RssFeedFields on RssFeed {
    routing: route { failover legs { egressId weight path { kind directFallback rungs { kind proxyId poolId chainIds } } } }
    routingStatus { state selectedProxyId failures { proxyId message code params } }
    id
    name
    url
    enabled
    pollIntervalSecs
    scriptInstanceIds
    username
    hasPassword
    passwordSecret {
      id
      name
    }
    defaultCategory
    defaultMetadata {
      key
      value
    }
    etag
    lastModified
    lastPolledAt
    lastSuccessAt
    lastFault
    consecutiveFailures
    rules {
      ...RssRuleFields
    }
  }
`;

const RSS_SEEN_ITEM_FIELDS = `
  fragment RssSeenItemFields on RssSeenItem {
    feedId
    itemId
    itemTitle
    publishedAt
    sizeBytes
    decision
    seenAt
    jobId
    itemUrl
    error
  }
`;

const QUEUE_PAGE_FIELDS = `
  fragment QueuePageFields on QueuePage {
    items {
      ...QueueTableItemFields
    }
    totalCount
    categoryCounts {
      category
      count
    }
    protocolCounts {
      protocol
      count
    }
    stateCounts {
      state
      count
    }
    remainingBytes
    etaTotalBytes
    etaDownloadedBytes
    etaThrough {
      id
      bytesThrough
    }
    latestCursor
  }
`;

export const QUEUE_PAGE_QUERY = gql`
  query QueuePage($input: QueuePageInput!) {
    queuePage(input: $input) {
      ...QueuePageFields
    }
  }
  ${QUEUE_PAGE_FIELDS}
  ${QUEUE_TABLE_ITEM_FIELDS}
`;

/** One page of the queue, pushed again whenever the queue moves. */
export const QUEUE_PAGE_UPDATES_SUBSCRIPTION = gql`
  subscription QueuePageUpdates($input: QueuePageInput!) {
    queuePageUpdates(input: $input) {
      ...QueuePageFields
    }
  }
  ${QUEUE_PAGE_FIELDS}
  ${QUEUE_TABLE_ITEM_FIELDS}
`;

const QUEUE_TOTALS_FIELDS = `
  fragment QueueTotalsFields on QueuePage {
    totalCount
    summary {
      totalItems
      queuedItems
      activeItems
      pausedItems
    }
    stateCounts {
      state
      count
    }
    categories
  }
`;

/** The queue's totals, which every screen shows; no rows. */
export const QUEUE_TOTALS_QUERY = gql`
  query QueueTotals {
    queuePage(input: { pageIndex: 0, pageSize: 1 }) {
      ...QueueTotalsFields
    }
  }
  ${QUEUE_TOTALS_FIELDS}
`;

export const QUEUE_TOTALS_SUBSCRIPTION = gql`
  subscription QueueTotalsUpdates {
    queuePageUpdates(input: { pageIndex: 0, pageSize: 1 }) {
      ...QueueTotalsFields
    }
  }
  ${QUEUE_TOTALS_FIELDS}
`;

const QUEUE_BATCH_RESULT_FIELDS = `
  matched
  applied
  refused {
    id
    code
    message
  }
`;

export const PAUSE_QUEUE_ITEMS_MUTATION = gql`
  mutation PauseQueueItems($target: QueueBatchTarget!) {
    pauseQueueItems(target: $target) {${QUEUE_BATCH_RESULT_FIELDS}}
  }
`;

export const RESUME_QUEUE_ITEMS_MUTATION = gql`
  mutation ResumeQueueItems($target: QueueBatchTarget!) {
    resumeQueueItems(target: $target) {${QUEUE_BATCH_RESULT_FIELDS}}
  }
`;

export const CANCEL_QUEUE_ITEMS_MUTATION = gql`
  mutation CancelQueueItems($target: QueueBatchTarget!, $deleteTorrentFiles: Boolean!) {
    cancelQueueItems(target: $target, deleteTorrentFiles: $deleteTorrentFiles) {${QUEUE_BATCH_RESULT_FIELDS}}
  }
`;

export const SET_QUEUE_ITEMS_CATEGORY_MUTATION = gql`
  mutation SetQueueItemsCategory($target: QueueBatchTarget!, $category: String!) {
    setQueueItemsCategory(target: $target, category: $category) {${QUEUE_BATCH_RESULT_FIELDS}}
  }
`;

export const SET_QUEUE_ITEMS_PRIORITY_MUTATION = gql`
  mutation SetQueueItemsPriority($target: QueueBatchTarget!, $priority: QueuePriority!) {
    setQueueItemsPriority(target: $target, priority: $priority) {${QUEUE_BATCH_RESULT_FIELDS}}
  }
`;

export const JOB_QUERY = gql`
  query Job($id: Int!) {
    jobDetailSnapshot(jobId: $id) {
      queueItem {
        ...FacadeQueueItemFields
        outcome
        error
        failure {
          code
          file
        }
        outputDir
        outputShare {
          host
          port
          share
          path
        }
        createdAt
      }
      historyItem {
        ...FacadeHistoryItemFields
        outcome
        error
        failure {
          code
          file
        }
        failedForMemory
        archivedAt
        deleteOperation {
          action
          archiveOutcome
        }
      }
      jobTimeline {
        ...JobTimelineFields
      }
      jobEvents {
        kind
        jobId
        fileId
        message
        timestamp
        cursor
      }
      jobEventCount
      serverAttribution {
        serverId
        serverHost
        articles
        wireBytes
      }
      downloadSummary {
        ...DownloadSummaryFields
      }
    }
  }
  ${JOB_TIMELINE_FIELDS}
  ${DOWNLOAD_SUMMARY_FIELDS}
  ${FACADE_QUEUE_ITEM_FIELDS}
  ${FACADE_HISTORY_ITEM_FIELDS}
`;

export const DUPLICATE_SNAPSHOT_QUERY = gql`
  query DuplicateSnapshot($id: Int!) {
    duplicateSnapshot(id: $id) {
      jobId
      lifecycle
      normalizedName
      semantic {
        groupId
        normalizedKey
        score
        state
        terminalCause
        promotionState
      }
    }
  }
`;

export const MARK_DUPLICATE_GOOD_MUTATION = gql`
  mutation MarkDuplicateGood($id: Int!) {
    markDuplicateGood(id: $id)
  }
`;

export const MARK_DUPLICATE_BAD_MUTATION = gql`
  mutation MarkDuplicateBad($id: Int!) {
    markDuplicateBad(id: $id) {
      accepted
      jobId
      message
    }
  }
`;

export const PROMOTE_DUPLICATE_CANDIDATE_MUTATION = gql`
  mutation PromoteDuplicateCandidate($id: Int!) {
    promoteDuplicateCandidate(id: $id) {
      accepted
      jobId
      message
    }
  }
`;

export const FORGET_DUPLICATE_IDENTITY_MUTATION = gql`
  mutation ForgetDuplicateIdentity($id: Int!) {
    forgetDuplicateIdentity(id: $id)
  }
`;

export const JOB_DETAIL_UPDATES_SUBSCRIPTION = gql`
  subscription JobDetailUpdates($id: Int!) {
    jobDetailUpdates(jobId: $id) {
      queueItem {
        ...FacadeQueueItemFields
        outcome
        error
        failure {
          code
          file
        }
        outputDir
        outputShare {
          host
          port
          share
          path
        }
        createdAt
      }
      historyItem {
        ...FacadeHistoryItemFields
        outcome
        error
        failure {
          code
          file
        }
        failedForMemory
        archivedAt
        deleteOperation {
          action
          archiveOutcome
        }
      }
      jobTimeline {
        ...JobTimelineFields
      }
      jobEvents {
        kind
        jobId
        fileId
        message
        timestamp
        cursor
      }
      jobEventCount
      serverAttribution {
        serverId
        serverHost
        articles
        wireBytes
      }
      downloadSummary {
        ...DownloadSummaryFields
      }
    }
  }
  ${JOB_TIMELINE_FIELDS}
  ${DOWNLOAD_SUMMARY_FIELDS}
  ${FACADE_QUEUE_ITEM_FIELDS}
  ${FACADE_HISTORY_ITEM_FIELDS}
`;

/** What the TV app's page of a job shows of it: no event log, no providers, and of the summary its counts. */
const TV_JOB_FIELDS = `
      queueItem {
        ...FacadeQueueItemFields
        outcome
        error
        failure {
          code
          file
        }
        outputDir
        outputShare {
          host
          port
          share
          path
        }
        createdAt
      }
      historyItem {
        ...FacadeHistoryItemFields
        outcome
        error
        failure {
          code
          file
        }
        failedForMemory
        archivedAt
        deleteOperation {
          action
          archiveOutcome
        }
      }
      jobTimeline {
        ...JobTimelineFields
      }
      downloadSummary {
        recovery {
          sets {
            blocksReachable
            damagedSlices
          }
        }
        post {
          missingArticles
        }
      }
`;

export const TV_JOB_QUERY = gql`
  query TvJob($id: Int!) {
    jobDetailSnapshot(jobId: $id) {${TV_JOB_FIELDS}}
  }
  ${JOB_TIMELINE_FIELDS}
  ${FACADE_QUEUE_ITEM_FIELDS}
  ${FACADE_HISTORY_ITEM_FIELDS}
`;

export const TV_JOB_UPDATES_SUBSCRIPTION = gql`
  subscription TvJobUpdates($id: Int!) {
    jobDetailUpdates(jobId: $id) {${TV_JOB_FIELDS}}
  }
  ${JOB_TIMELINE_FIELDS}
  ${FACADE_QUEUE_ITEM_FIELDS}
  ${FACADE_HISTORY_ITEM_FIELDS}
`;

export const METRICS_QUERY = gql`
  query Metrics {
    metrics {
      ...MetricsFields
    }
  }
  ${METRICS_FIELDS}
`;

export const METRICS_PAGE_QUERY = gql`
  query MetricsPage {
    metrics: systemMetrics {
      ...MetricsFields
    }
    globalState: globalQueueState {
      isPaused
      downloadBlock {
        ...DownloadBlockFields
      }
    }
  }
  ${METRICS_FIELDS}
  ${DOWNLOAD_BLOCK_FIELDS}
`;

/** Whether torrents are on and whether there are torrents: what torrent things show by. */
const TORRENT_PRESENCE_FIELDS = `
  fragment TorrentPresenceFields on TorrentPresence {
    available
    enabled
    jobs
    running
    windingDown
    windDown
  }
`;

/** Whether posting is on and whether there are upload jobs: what posting things show by. */
const UPLOAD_PRESENCE_FIELDS = `
  fragment UploadPresenceFields on UploadPresence {
    available
    enabled
    jobs
    running
    torrentJobs
    torrentRunning
    revision
  }
`;

export const LIVE_METRICS_QUERY = gql`
  query LiveMetrics {
    metrics: systemMetrics {
      currentDownloadSpeed
    }
    globalState: globalQueueState {
      isPaused
      pausedClasses
      speedLimitBytesPerSec
      resumeAtEpochMs
      classResumes {
        class
        resumeAtEpochMs
      }
      downloadBlock {
        ...DownloadBlockFields
        diskVolumes {
          label
          slow
          writeRateBytesPerSec
          waitingBytes
        }
      }
    }
    torrents: torrentPresence {
      ...TorrentPresenceFields
    }
    torrentRates {
      downloadBps
      uploadBps
    }
    uploads: uploadPresence {
      ...UploadPresenceFields
    }
  }
  ${DOWNLOAD_BLOCK_FIELDS}
  ${TORRENT_PRESENCE_FIELDS}
  ${UPLOAD_PRESENCE_FIELDS}
`;

export const SYSTEM_INFO_QUERY = gql`
  query SystemInfo {
    systemInfo {
      version
      uptimeSeconds
      deployment
      operatingSystem
      architecture
      databaseEngine
      compute {
        physicalCores
        logicalCores
        cgroupLimit
        decoderTier
        simdFeatures
        kernels {
          component
          library
          ladder
          kernel
          pinnedBy
        }
      }
      memory {
        totalBytes
        availableAtStartupBytes
        cgroupLimitBytes
        effectiveLimitBytes
      }
      primaryStorage {
        storageClass
        filesystem
        startupRandomReadIops
      }
      volumes {
        label
        storageKind
        writeRateBytesPerSecond
        throughputBytesPerSecond
        bufferedBytes
        bufferLimitBytes
      }
      configuredStorage {
        labels
        path
        error
        drive
        capacityCaveat
        capacity {
          totalBytes
          usedBytes
          freeBytes
        }
      }
    }
  }
`;

/** The volumes Weaver writes to and how full each is, and nothing else of the system. */
export const STORAGE_VOLUMES_QUERY = gql`
  query StorageVolumes {
    systemInfo {
      configuredStorage {
        labels
        path
        error
        drive
        capacityCaveat
        capacity {
          totalBytes
          usedBytes
          freeBytes
        }
      }
    }
  }
`;

/** The decoder tier and worker count Monitoring's engine strip shows. */
export const MONITORING_COMPUTE_QUERY = gql`
  query MonitoringCompute {
    systemInfo {
      compute {
        logicalCores
        decoderTier
      }
    }
  }
`;

export const PATH_STORAGE_QUERY = gql`
  query PathStorage($path: String!) {
    pathStorage(path: $path) {
      labels
      path
      error
      drive
      capacityCaveat
      capacity {
        totalBytes
        usedBytes
        freeBytes
      }
    }
  }
`;

export const SERVER_HEALTH_QUERY = gql`
  query ServerHealth {
    serverHealth {
      host
      port
      label
      tier
      state
      activity
      activityUntilEpochMs
      connectionsOpen
      connectionsBusy
      connectionsActive
      connectionsMax
      connectionsConfigured
      capacityPenaltyUntilEpochMs
      runtimeGeneration
      measuredLatencyMs
      bodyLatencyMs
      bodyTransferMs
      bodyLatencyBand
      bodyPipelineDepth
      bodyPipeliningPinnedSequential
      successCount
      failureCount
      consecutiveFailures
      prematureDeaths
      pinnedAddress
      down
      serverId
      stateSinceEpochMs
    }
  }
`;

const USAGE_TOTALS_FIELDS = `
  bytes
  articlesTried
  articlesSucceeded
  downSeconds
  bytesUploaded
  events
  durationMs
`;

// Each dashboard selects the periods it draws, and of each day the figures
// its chart plots; the ledger answers every one.

/** Overview: the servers' total today, this week, month and ever, and by day. */
export const OVERVIEW_USAGE_QUERY = gql`
  query OverviewUsage($range: UsageRange!, $kind: UsageConsumerKind) {
    usageHistory(range: $range, kind: $kind) {
      today
      todayStartEpochSec
      total {
        kind
        id
        today { ${USAGE_TOTALS_FIELDS} }
        week { ${USAGE_TOTALS_FIELDS} }
        month { ${USAGE_TOTALS_FIELDS} }
        allTime { ${USAGE_TOTALS_FIELDS} }
        days { day ${USAGE_TOTALS_FIELDS} }
      }
      finishedToday { complete partial failed }
    }
  }
`;

/** Providers: each server's periods, the range, and its days. */
export const PROVIDERS_USAGE_QUERY = gql`
  query ProvidersUsage($range: UsageRange!, $kind: UsageConsumerKind) {
    usageHistory(range: $range, kind: $kind) {
      today
      rangeStart
      rangeEnd
      consumers {
        kind
        id
        today { ${USAGE_TOTALS_FIELDS} }
        week { ${USAGE_TOTALS_FIELDS} }
        month { ${USAGE_TOTALS_FIELDS} }
        allTime { ${USAGE_TOTALS_FIELDS} }
        range { ${USAGE_TOTALS_FIELDS} }
        days { day bytes }
        removedHost
      }
    }
  }
`;

export const INTEGRITY_HISTORY_QUERY = gql`
  query IntegrityHistory($range: UsageRange!) {
    integrityHistory(range: $range) {
      today
      rangeStart
      rangeEnd
      finished { kind id range { ${USAGE_TOTALS_FIELDS} } days { day events } }
      repaired { kind id range { ${USAGE_TOTALS_FIELDS} } days { day events } }
      stages { kind id range { ${USAGE_TOTALS_FIELDS} } }
      recovery { availableBytes fetchedBytes }
      failures { cause count }
    }
  }
`;

export const TORRENT_HISTORY_QUERY = gql`
  query TorrentHistory($range: UsageRange!) {
    torrentHistory(range: $range) {
      today
      rangeStart
      rangeEnd
      total {
        kind
        id
        allTime { ${USAGE_TOTALS_FIELDS} }
        range { ${USAGE_TOTALS_FIELDS} }
        days { day bytes bytesUploaded }
      }
      trackers { kind id range { ${USAGE_TOTALS_FIELDS} } }
      live { torrents connectedPeers connectedSeeds }
    }
  }
`;

export const METRICS_HISTORY_QUERY = gql`
  query MetricsHistory($range: MetricsHistoryRangeGql!) {
    metricsHistory(range: $range) {
      timestamps
      resolutionSec
      series {
        metric
        variant
        labels {
          key
          value
        }
        values
      }
    }
  }
`;

export const PAUSE_JOB_MUTATION = gql`
  mutation PauseJob($id: Int!) {
    pauseJob(id: $id)
  }
`;

export const RESUME_JOB_MUTATION = gql`
  mutation ResumeJob($id: Int!) {
    resumeJob(id: $id)
  }
`;

export const CANCEL_JOB_MUTATION = gql`
  mutation CancelJob($id: Int!) {
    cancelJob(id: $id)
  }
`;

export const REPROCESS_JOB_MUTATION = gql`
  mutation ReprocessJob($id: Int!, $password: String, $noMemoryLimit: Boolean) {
    reprocessJob(id: $id, password: $password, noMemoryLimit: $noMemoryLimit)
  }
`;

export const REDOWNLOAD_JOB_MUTATION = gql`
  mutation RedownloadJob($id: Int!, $password: String) {
    redownloadJob(id: $id, password: $password)
  }
`;

export const DELETE_HISTORY_MUTATION = gql`
  mutation DeleteHistory($id: Int!, $deleteFiles: Boolean) {
    deleteHistory(id: $id, deleteFiles: $deleteFiles) {
      ...FacadeHistoryItemFields
    }
  }
  ${FACADE_HISTORY_ITEM_FIELDS}
`;

export const DELETE_HISTORY_BATCH_MUTATION = gql`
  mutation DeleteHistoryBatch($ids: [Int!]!, $deleteFiles: Boolean) {
    deleteHistoryBatch(ids: $ids, deleteFiles: $deleteFiles) {
      ...FacadeHistoryItemFields
    }
  }
  ${FACADE_HISTORY_ITEM_FIELDS}
`;

export const DELETE_ALL_HISTORY_MUTATION = gql`
  mutation DeleteAllHistory($deleteFiles: Boolean) {
    deleteAllHistory(deleteFiles: $deleteFiles) {
      ...FacadeHistoryItemFields
    }
  }
  ${FACADE_HISTORY_ITEM_FIELDS}
`;

export const ACCEPT_HISTORY_DELETE_MUTATION = gql`
  mutation AcceptHistoryDelete($input: AcceptHistoryDeleteInput!) {
    acceptHistoryDelete(input: $input) {
      operationId
      totalTargets
    }
  }
`;

export const ARCHIVE_HISTORY_MUTATION = gql`
  mutation ArchiveHistory($ids: [Int!]!) {
    archiveHistory(ids: $ids) {
      results {
        id
        outcome
      }
    }
  }
`;

export const PAUSE_ALL_MUTATION = gql`
  mutation PauseAll($resumeAfterSecs: Int) {
    pauseAll(resumeAfterSecs: $resumeAfterSecs)
  }
`;

export const RESUME_ALL_MUTATION = gql`
  mutation ResumeAll {
    resumeAll
  }
`;

export const PAUSE_CLASS_MUTATION = gql`
  mutation PauseClass($class: Protocol!, $resumeAfterSecs: Int) {
    pauseClass(class: $class, resumeAfterSecs: $resumeAfterSecs)
  }
`;

export const RESUME_CLASS_MUTATION = gql`
  mutation ResumeClass($class: Protocol!) {
    resumeClass(class: $class)
  }
`;

export const MOVE_JOB_TO_TOP_MUTATION = gql`
  mutation MoveJobToTop($id: Int!) {
    reorderQueueItem(id: $id, kind: TOP)
  }
`;

export const UPDATE_JOBS_MUTATION = gql`
  mutation UpdateJobs($ids: [Int!]!, $category: String, $priority: String) {
    updateJobs(ids: $ids, category: $category, priority: $priority)
  }
`;

export const EVENTS_SUBSCRIPTION = gql`
  subscription Events {
    events {
      kind
      jobId
      fileId
      message
    }
  }
`;

export const QUEUE_EVENTS_SUBSCRIPTION = gql`
  subscription QueueEvents($after: String) {
    queueEvents(after: $after) {
      cursor
      kind
      itemId
      state
      previousState
      item {
        ...FacadeQueueItemFields
      }
      globalState {
        isPaused
        downloadBlock {
          ...DownloadBlockFields
        }
      }
    }
  }
  ${FACADE_QUEUE_ITEM_FIELDS}
  ${DOWNLOAD_BLOCK_FIELDS}
`;

export const LIVE_METRICS_SUBSCRIPTION = gql`
  subscription LiveMetricsUpdates {
    systemMetricsUpdates {
      metrics {
        currentDownloadSpeed
      }
      globalState {
        isPaused
        pausedClasses
        speedLimitBytesPerSec
        resumeAtEpochMs
        classResumes {
          class
          resumeAtEpochMs
        }
        downloadBlock {
          ...DownloadBlockFields
          diskVolumes {
            label
            slow
            writeRateBytesPerSec
            waitingBytes
          }
        }
      }
      providerHoldoffs {
        label
        untilEpochMs
      }
      jobDownloadRates {
        jobId
        rateBps
      }
      providerConnections {
        label
        active
        open
        busy
        max
      }
      torrents {
        ...TorrentPresenceFields
      }
      torrentRates {
        downloadBps
        uploadBps
      }
      uploads {
        ...UploadPresenceFields
      }
    }
  }
  ${DOWNLOAD_BLOCK_FIELDS}
  ${TORRENT_PRESENCE_FIELDS}
  ${UPLOAD_PRESENCE_FIELDS}
`;

export const METRICS_PAGE_SUBSCRIPTION = gql`
  subscription MetricsPageUpdates {
    systemMetricsUpdates {
      metrics {
        ...MetricsFields
      }
      globalState {
        isPaused
        downloadBlock {
          ...DownloadBlockFields
        }
      }
    }
  }
  ${METRICS_FIELDS}
  ${DOWNLOAD_BLOCK_FIELDS}
`;

export const HISTORY_FACADE_EVENTS_SUBSCRIPTION = gql`
  subscription HistoryFacadeEvents {
    queueEvents {
      kind
      itemId
      state
    }
  }
`;

export const SERVICE_LOGS_QUERY = gql`
  query ServiceLogs($limit: Int) {
    serviceLogs(limit: $limit) {
      records
      count
    }
  }
`;

export const LOG_FILTER_QUERY = gql`
  query LogFilter {
    logFilter {
      directives
      defaultDirectives
    }
  }
`;

export const SET_LOG_FILTER_MUTATION = gql`
  mutation SetLogFilter($directives: String!) {
    setLogFilter(directives: $directives) {
      directives
      defaultDirectives
    }
  }
`;

export const SERVICE_LOG_LINES_SUBSCRIPTION = gql`
  subscription ServiceLogLines {
    serviceLogLines
  }
`;

export const HISTORY_PAGE_QUERY = gql`
  query HistoryPage($input: HistoryPageInput!) {
    historyPage(input: $input) {
      items {
        ...HistoryTableItemFields
      }
      totalCount
      counts {
        all
        success
        failure
      }
    }
  }
  ${HISTORY_TABLE_ITEM_FIELDS}
`;

export const HISTORY_DELETE_OPERATIONS_QUERY = gql`
  query HistoryDeleteOperations($activeOnly: Boolean) {
    historyDeleteOperations(activeOnly: $activeOnly) {
      id
      state
      deleteFiles
      totalTargets
      queuedTargets
      runningTargets
      completedTargets
      failedTargets
      requestedAt
    }
  }
`;

export const HISTORY_JOBS_COUNT_QUERY = gql`
  query HistoryJobsCount {
    all: historyItemsCount
  }
`;

// --- Server management ---

export const HAS_CONFIGURED_SERVERS_QUERY = gql`
  query HasConfiguredServers {
    hasConfiguredServers
  }
`;

export const SERVERS_QUERY = gql`
  query Servers {
    servers {
      ...ServerFields
    }
  }
  ${SERVER_FIELDS}
`;

export const SERVER_QUERY = gql`
  query Server($id: Int!) {
    server(id: $id) {
      ...ServerDetailsFields
    }
  }
  ${SERVER_DETAILS_FIELDS}
`;

export const ADD_SERVER_MUTATION = gql`
  mutation AddServer($input: ServerInput!) {
    addServer(input: $input) {
      ...ServerFields
    }
  }
  ${SERVER_FIELDS}
`;

export const UPDATE_SERVER_MUTATION = gql`
  mutation UpdateServer($id: Int!, $input: ServerInput!) {
    updateServer(id: $id, input: $input) {
      ...ServerFields
    }
  }
  ${SERVER_FIELDS}
`;

export const RESET_SERVER_DOWNLOAD_QUOTA_USAGE_MUTATION = gql`
  mutation ResetServerDownloadQuotaUsage($id: Int!) {
    resetServerDownloadQuotaUsage(id: $id) {
      ...ServerFields
    }
  }
  ${SERVER_FIELDS}
`;

export const REMOVE_SERVER_MUTATION = gql`
  mutation RemoveServer($id: Int!) {
    removeServer(id: $id) {
      ...ServerFields
    }
  }
  ${SERVER_FIELDS}
`;

export const TEST_CONNECTION_MUTATION = gql`
  mutation TestConnection($input: ServerInput!) {
    testConnection(input: $input) {
      success
      message
      latencyMs
      supportsPipelining
      tlsCipherSuite
      tlsHonorsClientCipherOrder
      adoptableTlsNameMismatchCertificate {
        derBase64
        sha256Fingerprint
        names
      }
    }
  }
`;

// --- Categories ---

export const CATEGORIES_QUERY = gql`
  query Categories {
    categories {
      ...CategoryFields
    }
  }
  ${CATEGORY_FIELDS}
`;

// The category editor's list: every category with where its torrents are placed.
export const CATEGORY_EDITOR_QUERY = gql`
  query CategoryEditor {
    categories {
      ...CategoryFields
      contentLayout
      incompleteDir
      incompleteOff
      shareDest {
        shareId
        folder
      }
    }
  }
  ${CATEGORY_FIELDS}
`;

export const ADD_CATEGORY_MUTATION = gql`
  mutation AddCategory($input: CategoryInput!) {
    addCategory(input: $input) {
      ...CategoryFields
    }
  }
  ${CATEGORY_FIELDS}
`;

export const UPDATE_CATEGORY_MUTATION = gql`
  mutation UpdateCategory($id: Int!, $input: CategoryInput!) {
    updateCategory(id: $id, input: $input) {
      ...CategoryFields
    }
  }
  ${CATEGORY_FIELDS}
`;

export const REMOVE_CATEGORY_MUTATION = gql`
  mutation RemoveCategory($id: Int!) {
    removeCategory(id: $id) {
      ...CategoryFields
    }
  }
  ${CATEGORY_FIELDS}
`;

// --- General settings ---

export const SETTINGS_QUERY = gql`
  query Settings {
    settings {
      ...GeneralSettingsFields
    }
    globalState: globalQueueState {
      downloadBlock {
        ...DownloadBlockFields
      }
    }
  }
  ${GENERAL_SETTINGS_FIELDS}
  ${DOWNLOAD_BLOCK_FIELDS}
`;

export const DISMISS_CONFIRMATION_MUTATION = gql`
  mutation DismissConfirmation($id: String!) {
    dismissConfirmation(id: $id)
  }
`;

export const UPDATE_WEB_APPEARANCE_MUTATION = gql`
  mutation UpdateWebAppearance($input: WebAppearanceInput!) {
    updateWebAppearance(input: $input) {
      palette
      mode
      accent
      progressColors {
        palette
        stage
        color
      }
    }
  }
`;

export const UPDATE_SETTINGS_MUTATION = gql`
  mutation UpdateSettings($input: GeneralSettingsInput!) {
    updateSettings(input: $input) {
      ...GeneralSettingsFields
    }
  }
  ${GENERAL_SETTINGS_FIELDS}
`;

const TORRENT_SETTINGS_FIELDS = `
  fragment TorrentSettingsFields on GeneralSettings {
    seeding {
      ...SeedingPolicyFields
    }
    uploadCap
    torrent {
      enabled
      basePort
      basePortPinned
      announcePort
      upnp
      encryption
      maxActiveDownloads
      maxPeersTotal
      unpack
      connectionsLimit
      unchokeSlotsLimit
      connectionSpeed
      tcpSendBufferBytes
      allowMultipleConnectionsPerIp
      peerTcp
      peerUtp
      webrtc
      stunServer
      preferDownloading
      preferSeeding
      dhtBootstrapNodes
      dht
      pex
      lsd
      blocklistEnabled
      blocklist
      stopTrackerTimeoutSecs
      bannedIps
      blockPrivilegedPorts
      filterTrackers
      sslEnabled
      sslPort
      contentLayout
      incompleteDir
      dontCountSlowTorrents
      slowDownloadRateKib
      slowInactiveSecs
    }
  }
  ${SEEDING_POLICY_FIELDS}
`;

export const TORRENT_SETTINGS_QUERY = gql`
  query TorrentSettings {
    settings {
      ...TorrentSettingsFields
    }
  }
  ${TORRENT_SETTINGS_FIELDS}
`;

export const UPDATE_TORRENT_SETTINGS_MUTATION = gql`
  mutation UpdateTorrentSettings($input: GeneralSettingsInput!) {
    updateSettings(input: $input) {
      ...TorrentSettingsFields
    }
  }
  ${TORRENT_SETTINGS_FIELDS}
`;

const TRACKER_RULE_FIELDS = `
  fragment TrackerRuleFields on TrackerRule {
    id
    name
    hostPatterns
    seeding {
      ...SeedingPolicyFields
    }
    neverPause
    unpack
    client
    torrentRoute
    dht
    pex
    lsd
    encryption
    peerTcp
    peerUtp
    webrtc
    preferDownloading
    preferSeeding
    uploadCap {
      state
      value
    }
    forced
    hasSsl
    sslSubject
    sslNotAfter
    archivePasswordCount
    bound {
      name
      revision
      importedAt
      locked
      hostPatterns
    }
  }
  ${SEEDING_POLICY_FIELDS}
`;

export const TRACKER_RULES_QUERY = gql`
  query TrackerRules {
    trackerRules {
      ...TrackerRuleFields
    }
  }
  ${TRACKER_RULE_FIELDS}
`;

/** Every host a torrent has announced to. */
export const TRACKER_HOSTS_QUERY = gql`
  query TrackerHosts {
    trackerHosts
  }
`;

/** Every torrent route, and whether peers can reach its session. */
export const TORRENT_ROUTES_QUERY = gql`
  query TorrentRoutes {
    torrentRoutes {
      key
      scopes {
        scope
        name
      }
      open
      listenAddress
      utp
      mappings {
        mapper
        protocol
        localPort
        externalPort
        gatewayAddress
        error
      }
      externalAddresses
      reason
      resolvedBy
      exposure {
        resolvedBy
        address
        announcedPort
        inbound
        udpTrackers
        dht
        utp
      }
    }
  }
`;

/** Every torrent route's key and the scopes that name it. */
export const TORRENT_ROUTE_NAMES_QUERY = gql`
  query TorrentRouteNames {
    torrentRoutes {
      key
      scopes {
        scope
        name
      }
    }
  }
`;

export const SAVE_TRACKER_RULE_MUTATION = gql`
  mutation SaveTrackerRule($id: Int, $input: TrackerRuleInput!) {
    saveTrackerRule(id: $id, input: $input) {
      ...TrackerRuleFields
    }
  }
  ${TRACKER_RULE_FIELDS}
`;

export const DELETE_TRACKER_RULE_MUTATION = gql`
  mutation DeleteTrackerRule($id: Int!) {
    deleteTrackerRule(id: $id) {
      ...TrackerRuleFields
    }
  }
  ${TRACKER_RULE_FIELDS}
`;

const TRACKER_FILE_VALUE_FIELDS = gql`
  fragment TrackerFileValueFields on TrackerFileValue {
    state
    enabled
    encryption
    transport
    ratio
    minutes
    goalMode
    action
    counting
  }
`;

/** What importing a tracker file would do; nothing is kept. */
export const PREVIEW_TRACKER_FILE_MUTATION = gql`
  mutation PreviewTrackerFile($file: String!, $password: String) {
    previewTrackerFile(file: $file, password: $password) {
      name
      revision
      hostPatterns
      ruleId
      ruleName
      changes {
        setting
        locked
        oldValue {
          ...TrackerFileValueFields
        }
        newValue {
          ...TrackerFileValueFields
        }
      }
      hasSsl
      sslSubject
      sslNotAfter
      archivePasswordCount
      fingerprint
    }
  }
  ${TRACKER_FILE_VALUE_FIELDS}
`;

export const APPLY_TRACKER_FILE_MUTATION = gql`
  mutation ApplyTrackerFile(
    $file: String!
    $password: String
    $fingerprint: String!
  ) {
    applyTrackerFile(
      file: $file
      password: $password
      fingerprint: $fingerprint
    ) {
      ...TrackerRuleFields
    }
  }
  ${TRACKER_RULE_FIELDS}
`;

export const UNBIND_TRACKER_RULE_MUTATION = gql`
  mutation UnbindTrackerRule($id: Int!) {
    unbindTrackerRule(id: $id) {
      ...TrackerRuleFields
    }
  }
  ${TRACKER_RULE_FIELDS}
`;

/** The torrents the schedule's pause leaves seeding, by tracker rule. */
export const SCHEDULE_SEEDING_QUERY = gql`
  query TorrentScheduleSeeding {
    torrentScheduleSeeding {
      ruleId
      name
      torrents
    }
  }
`;

// --- Torrents ---

/**
 * What the queue reads of each torrent beside its job, pushed as it moves:
 * every torrent first, then the changed ones and the ids of the gone.
 */
export const TORRENT_SUMMARY_UPDATES_SUBSCRIPTION = gql`
  subscription TorrentSummaryUpdates($ids: [Int!]!) {
    torrentRowUpdates(ids: $ids) {
      fullUpdate
      removedIds
      torrents {
        id
        state
        forced
        ratio
        uploadBps
        seedingGoalLeft
        seedingSeconds
        consecutiveSeedingSeconds
        seedingPolicy {
          ratioGoal
          seedTimeGoalMinutes
          seedTimeCounting
        }
        superSeeding
        completedAt
      }
    }
  }
`;

/** Why a torrent is in its state, and nothing else of it. */
export const TORRENT_REASON_SUBSCRIPTION = gql`
  subscription TorrentReason($id: Int!) {
    torrentUpdates(id: $id) {
      id
      stateReason
      stateDetail
      routeReason
    }
  }
`;

/** A torrent, pushed as it is and again each time it moves; null once it is gone. */
export const TORRENT_UPDATES_SUBSCRIPTION = gql`
  subscription TorrentUpdates($id: Int!) {
    torrentUpdates(id: $id) {
      id
      name
      originalName
      infohashV1
      infohashV2
      state
      stateReason
      stateDetail
      routeReason
      category
      private
      forced
      progress
      totalBytes
      haveBytes
      uploadedBytes
      downloadedBytes
      ratio
      downloadBps
      uploadBps
      uploadLimitBps
      downloadLimitBps
      etaSeconds
      connectedPeers
      connectedSeeds
      connectedLeechers
      maxPeers
      swarmSeeds
      swarmLeechers
      reannounceSeconds
      activeSeconds
      seedingSeconds
      consecutiveSeedingSeconds
      downloadAvgBps
      uploadAvgBps
      wastedBytes
      lastSeenCompleteAt
      pieceCount
      pieceSize
      piecesHave
      createdBy
      metainfoCreatedAt
      comment
      addedAt
      completedAt
      rootFolder
      savePath
      seedingGoalLeft
      seedingOverride {
        ...SeedingPolicyFields
      }
      seedingPolicy {
        ratioGoal
        seedTimeGoalMinutes
        inactiveGoalMinutes
        mode
        action
        seedTimeCounting
        uploadCap
        levels {
          ratioGoal
          seedTimeGoalMinutes
          inactiveGoalMinutes
          mode
          action
          seedTimeCounting
          uploadCap
        }
      }
      trackerRuleName
      unpack
      unpackOverride
      unpacking {
        result
        reason
      }
      routeKey
      routeConsumerKind
      routeConsumerId
      sequential
      firstLastPieceFirst
      crossSeedOf
      crossSeedUsenetJobId
      crossSeedOrigin
      crossSeedSourceKind
      crossSeedLink
      trackers {
        tier
        url
        source
        resolvedBy
        status
        updating
        message
        i2pCause
        seeders
        leechers
        announcedPeers
        lastAnnounceAt
        nextAnnounceAt
      }
    }
  }
  ${SEEDING_POLICY_FIELDS}
`;

/** The name of the torrent a cross-seed was made from. */
export const CROSS_SEED_SOURCE_QUERY = gql`
  query CrossSeedSource($id: Int!) {
    torrent(id: $id) {
      id
      name
    }
  }
`;

/** The cross-seeds made from a torrent, a page of them. */
export const TORRENT_CROSS_SEEDS_QUERY = gql`
  query TorrentCrossSeeds($id: Int!, $first: Int, $after: String) {
    torrent(id: $id) {
      id
      crossSeeds(first: $first, after: $after) {
        items {
          id
          name
          state
          trackers {
            url
          }
        }
        nextCursor
        totalCount
      }
    }
  }
`;

/** The items cross-seeds were asked for, the newest first. */
export const CROSS_SEED_SNATCHES_QUERY = gql`
  query CrossSeedSnatches($first: Int, $after: String) {
    crossSeedSnatches(first: $first, after: $after) {
      items {
        state
        decision
        at
        origin
        attempts
        nextAttemptAt
        madeJobId
        sourceKind
        sourceJobId
      }
      nextCursor
    }
  }
`;

/** The sources searched for cross-seeds. */
export const CROSS_SEED_SEARCH_SOURCES_QUERY = gql`
  query CrossSeedSearchSources {
    crossSeedSearchSources {
      id
      name
      enabled
      method
      url
      hasSecret
      snoozedUntil
      lastSweepAt
      lastFault {
        status
        httpStatus
        at
      }
    }
  }
`;

/** What of a source's request only its editor reads. */
export const CROSS_SEED_SEARCH_PARTS_QUERY = gql`
  query CrossSeedSearchParts($id: Int!) {
    crossSeedSearchSource(id: $id) {
      id
      headers {
        name
        value
      }
      body
    }
  }
`;

export const ADD_CROSS_SEED_SEARCH_SOURCE_MUTATION = gql`
  mutation AddCrossSeedSearchSource($input: CrossSeedSearchSourceInput!) {
    addCrossSeedSearchSource(input: $input) {
      id
    }
  }
`;

export const UPDATE_CROSS_SEED_SEARCH_SOURCE_MUTATION = gql`
  mutation UpdateCrossSeedSearchSource(
    $id: Int!
    $input: CrossSeedSearchSourceInput!
  ) {
    updateCrossSeedSearchSource(id: $id, input: $input) {
      id
    }
  }
`;

export const DELETE_CROSS_SEED_SEARCH_SOURCE_MUTATION = gql`
  mutation DeleteCrossSeedSearchSource($id: Int!) {
    deleteCrossSeedSearchSource(id: $id)
  }
`;

/** Searches a source for one fixed word, on the route its searches take. */
export const TEST_CROSS_SEED_SEARCH_SOURCE_MUTATION = gql`
  mutation TestCrossSeedSearchSource($id: Int!) {
    testCrossSeedSearchSource(id: $id) {
      status
      items
      httpStatus
      snoozedUntil
    }
  }
`;

/** Starts a sweep of the search sources, one job of it first when it is named. */
export const SEARCH_CROSS_SEEDS_NOW_MUTATION = gql`
  mutation SearchCrossSeedsNow($jobId: Int) {
    searchCrossSeedsNow(jobId: $jobId)
  }
`;

/** Sets what is no source of a cross-seed and is not searched for, whole. */
export const SET_CROSS_SEED_EXCLUSIONS_MUTATION = gql`
  mutation SetCrossSeedExclusions($input: CrossSeedExclusionsInput!) {
    setCrossSeedExclusions(input: $input) {
      categoryIds
      tags
    }
  }
`;

/** How closely a cross-seed is matched unless its add says otherwise. */
export const CROSS_SEED_MATCH_QUERY = gql`
  query CrossSeedMatch {
    settings {
      torrent {
        crossSeedMatch
      }
    }
  }
`;

/** The cross-seed settings their own panel shows, and what may be left out. */
export const CROSS_SEED_SETTINGS_QUERY = gql`
  query CrossSeedSettings {
    crossSeedExclusions {
      categoryIds
      tags
    }
    categories {
      id
      name
    }
    jobTags {
      name
    }
    settings {
      torrent {
        crossSeedEnabled
        crossSeedMatch
        crossSeedPartialMaxMissingPercent
        crossSeedPartialMaxMissingBytes
        crossSeedDryRun
        crossSeedFullCheck
        crossSeedUsenetJobs
        crossSeedSearch
        crossSeedSearchRoute
        crossSeedSearchTimings {
          spacingSeconds
          sweepSearchCount
          sweepPeriodSeconds
          searchAgainAfterDays
          searchedForDays
        }
      }
    }
  }
`;

export const UPDATE_CROSS_SEED_SETTINGS_MUTATION = gql`
  mutation UpdateCrossSeedSettings($input: GeneralSettingsInput!) {
    updateSettings(input: $input) {
      torrent {
        crossSeedEnabled
        crossSeedMatch
        crossSeedPartialMaxMissingPercent
        crossSeedPartialMaxMissingBytes
        crossSeedDryRun
        crossSeedFullCheck
        crossSeedUsenetJobs
        crossSeedSearch
      }
    }
  }
`;

/** The files a torrent's detail shows: one page of them, sent at once and again when they move. */
export const TORRENT_FILE_UPDATES_SUBSCRIPTION = gql`
  subscription TorrentFileUpdates($id: Int!, $first: Int, $after: String) {
    torrentFileUpdates(id: $id, first: $first, after: $after) {
      items {
        index
        path
        originalPath
        length
        selected
        priority
        progress
      }
      totalCount
      nextCursor
    }
  }
`;

export const REMOVE_TORRENT_MUTATION = gql`
  mutation RemoveTorrent($id: Int!, $deleteFiles: Boolean!) {
    removeTorrent(id: $id, deleteFiles: $deleteFiles)
  }
`;

export const SET_TORRENT_FORCED_MUTATION = gql`
  mutation SetTorrentForced($id: Int!, $forced: Boolean!) {
    setTorrentForced(id: $id, forced: $forced) {
      id
      forced
    }
  }
`;

/** Super-seed a torrent, or not. */
export const SET_TORRENT_SUPER_SEEDING_MUTATION = gql`
  mutation SetTorrentSuperSeeding($id: Int!, $superSeeding: Boolean!) {
    setTorrentSuperSeeding(id: $id, superSeeding: $superSeeding) {
      id
      superSeeding
    }
  }
`;

/** A page of the files a torrent's unpacking placed beside its own, read once its unpacking is over. */
export const TORRENT_UNPACKED_FILES_QUERY = gql`
  query TorrentUnpackedFiles($id: Int!, $first: Int, $after: String) {
    torrent(id: $id) {
      id
      unpacking {
        files(first: $first, after: $after) {
          items {
            path
            length
          }
          nextCursor
        }
      }
    }
  }
`;

/** The magnet links of the queue items `ids`, read when the operator copies them; a usenet job has no torrent. */
export const QUEUE_MAGNET_LINKS_QUERY = gql`
  query QueueMagnetLinks($ids: [Int!]!) {
    queueItems(filter: { itemIds: $ids }) {
      torrent {
        magnetLink
      }
    }
  }
`;

/** A torrent's state alone, read once after an action that may change it. */
export const TORRENT_STATE_QUERY = gql`
  query TorrentState($id: Int!) {
    torrent(id: $id) {
      id
      state
    }
  }
`;

/** A torrent's live peer connections, by address. */
export const TORRENT_PEERS_QUERY = gql`
  query TorrentPeers($id: Int!) {
    torrent(id: $id) {
      id
      peerConnections {
        address
        client
        connection
        progress
        downloadBps
        uploadBps
      }
    }
  }
`;

export const BAN_TORRENT_PEER_MUTATION = gql`
  mutation BanTorrentPeer($id: Int!, $address: String!) {
    banTorrentPeer(id: $id, address: $address) {
      id
    }
  }
`;

/** Peers the operator names, each an IP address and port, handed to a running torrent. */
export const ADD_TORRENT_PEERS_MUTATION = gql`
  mutation AddTorrentPeers($id: Int!, $peers: [String!]!) {
    addTorrentPeers(id: $id, peers: $peers)
  }
`;

/** A torrent's own upload and download limits in bytes per second, both at once; null is unlimited. */
export const SET_TORRENT_RATE_LIMITS_MUTATION = gql`
  mutation SetTorrentRateLimits($id: Int!, $uploadBps: Int, $downloadBps: Int) {
    setTorrentRateLimits(
      id: $id
      uploadBps: $uploadBps
      downloadBps: $downloadBps
    ) {
      id
      uploadLimitBps
      downloadLimitBps
    }
  }
`;

/** Add trackers as one tier after the torrent's last. */
export const ADD_TORRENT_TRACKERS_MUTATION = gql`
  mutation AddTorrentTrackers($id: Int!, $urls: [String!]!) {
    addTorrentTrackers(id: $id, urls: $urls) {
      id
    }
  }
`;

export const REPLACE_TORRENT_TRACKERS_MUTATION = gql`
  mutation ReplaceTorrentTrackers(
    $id: Int!
    $trackers: [TorrentTrackerInput!]!
  ) {
    replaceTorrentTrackers(id: $id, trackers: $trackers) {
      id
    }
  }
`;

export const REMOVE_TORRENT_TRACKERS_MUTATION = gql`
  mutation RemoveTorrentTrackers($id: Int!, $urls: [String!]!) {
    removeTorrentTrackers(id: $id, urls: $urls) {
      id
    }
  }
`;

/** Announce now, to every tracker or to the one named. */
export const REANNOUNCE_TORRENT_MUTATION = gql`
  mutation ReannounceTorrent($id: Int!, $tracker: String) {
    reannounceTorrent(id: $id, tracker: $tracker) {
      id
    }
  }
`;

export const SET_TORRENT_SEEDING_MUTATION = gql`
  mutation SetTorrentSeeding($id: Int!, $seeding: SeedingPolicyInput) {
    setTorrentSeeding(id: $id, seeding: $seeding) {
      id
    }
  }
`;

/** Set each named file's level; the torrent's other files keep theirs. */
export const SET_TORRENT_FILE_PRIORITIES_MUTATION = gql`
  mutation SetTorrentFilePriorities(
    $id: Int!
    $priorities: [TorrentFilePriorityInput!]!
  ) {
    setTorrentFilePriorities(id: $id, priorities: $priorities) {
      id
    }
  }
`;

export const SET_TORRENT_SEQUENTIAL_MUTATION = gql`
  mutation SetTorrentSequential($id: Int!, $sequential: Boolean!) {
    setTorrentSequential(id: $id, sequential: $sequential) {
      id
      sequential
    }
  }
`;

export const SET_TORRENT_FIRST_LAST_PIECE_FIRST_MUTATION = gql`
  mutation SetTorrentFirstLastPieceFirst(
    $id: Int!
    $firstLastPieceFirst: Boolean!
  ) {
    setTorrentFirstLastPieceFirst(
      id: $id
      firstLastPieceFirst: $firstLastPieceFirst
    ) {
      id
      firstLastPieceFirst
    }
  }
`;

/** Check every piece of the torrent again. */
export const RECHECK_TORRENT_MUTATION = gql`
  mutation RecheckTorrent($id: Int!) {
    recheckTorrent(id: $id) {
      id
      state
    }
  }
`;

/** Move the torrent's directory under `path`. */
export const SET_TORRENT_LOCATION_MUTATION = gql`
  mutation SetTorrentLocation($id: Int!, $path: String!) {
    setTorrentLocation(id: $id, path: $path) {
      id
      savePath
    }
  }
`;

/** Show the torrent by `name`; its metainfo's name shows it by that again. */
export const RENAME_TORRENT_MUTATION = gql`
  mutation RenameTorrent($id: Int!, $name: String!) {
    renameTorrent(id: $id, name: $name) {
      id
      name
    }
  }
`;

/** Rename the file at `index` to `path` under the torrent's folder; the file page pushes the change. */
export const RENAME_TORRENT_FILE_MUTATION = gql`
  mutation RenameTorrentFile($id: Int!, $index: Int!, $path: String!) {
    renameTorrentFile(id: $id, index: $index, path: $path) {
      id
    }
  }
`;

/** Move every file under the folder `from` under `to`; the file page pushes the change. */
export const RENAME_TORRENT_FOLDER_MUTATION = gql`
  mutation RenameTorrentFolder($id: Int!, $from: String!, $to: String!) {
    renameTorrentFolder(id: $id, from: $from, to: $to) {
      id
    }
  }
`;

/** Rename the torrent's own folder to `name` where it is. */
export const RENAME_TORRENT_ROOT_FOLDER_MUTATION = gql`
  mutation RenameTorrentRootFolder($id: Int!, $name: String!) {
    renameTorrentRootFolder(id: $id, name: $name) {
      id
      rootFolder
      savePath
    }
  }
`;

/** Look the torrent up on the DHT now. */
export const DHT_ANNOUNCE_TORRENT_MUTATION = gql`
  mutation DhtAnnounceTorrent($id: Int!) {
    dhtAnnounceTorrent(id: $id) {
      id
    }
  }
`;

// --- Hardware profile ---

const HARDWARE_PROFILE_FIELDS = gql`
  fragment HardwareProfileFields on HardwareProfileSettings {
    selected
    active
    scheduled
    recommended
    available
    options {
      profile
      sevenzDecodeMemoryBytes
      decodeThreads
      extractThreads
      maxConcurrentDownloads
    }
    detected {
      memoryBytes
      cores
    }
  }
`;

export const HARDWARE_PROFILE_QUERY = gql`
  query HardwareProfile {
    hardwareProfile {
      ...HardwareProfileFields
    }
  }
  ${HARDWARE_PROFILE_FIELDS}
`;

export const SET_HARDWARE_PROFILE_MUTATION = gql`
  mutation SetHardwareProfile($profile: HardwareProfileGql!) {
    setHardwareProfile(profile: $profile) {
      ...HardwareProfileFields
    }
  }
  ${HARDWARE_PROFILE_FIELDS}
`;

// --- First-run setup ---

export const FIRST_RUN_SETUP_QUERY = gql`
  query FirstRunSetup {
    firstRunSetup {
      pending
    }
  }
`;

export const BEGIN_FIRST_RUN_SETUP_MUTATION = gql`
  mutation BeginFirstRunSetup {
    beginFirstRunSetup {
      pending
    }
  }
`;

export const FINISH_FIRST_RUN_SETUP_MUTATION = gql`
  mutation FinishFirstRunSetup {
    finishFirstRunSetup {
      pending
    }
  }
`;

/** Turns torrents on or off as the setup's interests say. */
export const SAVE_FIRST_RUN_TORRENTS_MUTATION = gql`
  mutation SaveFirstRunTorrents($enabled: Boolean!) {
    updateSettings(input: { torrent: { enabled: $enabled } }) {
      torrent {
        enabled
      }
    }
  }
`;

/** The tracker rules there are, and what the setup offers for a new one. */
export const FIRST_RUN_TRACKERS_QUERY = gql`
  query FirstRunTrackers {
    trackerRules {
      id
      name
      hostPatterns
    }
    trackerHosts
    proxyProfiles {
      id
      name
      kind
      i2pMode
      enabled
    }
  }
`;

// --- Access-model notice ---

export const SECURITY_UPGRADE_NOTICE_QUERY = gql`
  query SecurityUpgradeNotice {
    securityUpgradeNotice {
      pending
      deployment
      operatingSystem
      loginEnabled
    }
  }
`;

export const DISMISS_SECURITY_UPGRADE_NOTICE_MUTATION = gql`
  mutation DismissSecurityUpgradeNotice {
    dismissSecurityUpgradeNotice {
      pending
    }
  }
`;

// --- API Keys ---

export const API_KEYS_QUERY = gql`
  query ApiKeys {
    apiKeys {
      ...ApiKeyFields
    }
  }
  ${API_KEY_FIELDS}
`;

export const CREATE_API_KEY_MUTATION = gql`
  mutation CreateApiKey($name: String!, $scope: ApiKeyScope!) {
    createApiKey(name: $name, scope: $scope) {
      key {
        ...ApiKeyFields
      }
      rawKey
    }
  }
  ${API_KEY_FIELDS}
`;

export const DELETE_API_KEY_MUTATION = gql`
  mutation DeleteApiKey($id: Int!) {
    deleteApiKey(id: $id) {
      ...ApiKeyFields
    }
  }
  ${API_KEY_FIELDS}
`;

// --- Login Protection ---

export const LOGIN_STATUS_QUERY = gql`
  query LoginStatus {
    adminLoginStatus {
      enabled
      username
    }
  }
`;

export const HTTP_BIND_ADDRESS_QUERY = gql`
  query HttpBindAddress {
    httpBindAddress {
      address
      storedAddress
      source
      editable
      exposedWithoutLogin
      restartRequired
      bindFallback
    }
  }
`;

export const SET_HTTP_BIND_ADDRESS_MUTATION = gql`
  mutation SetHttpBindAddress($address: String!) {
    setHttpBindAddress(address: $address)
  }
`;

export const ACCESS_POLICY_QUERY = gql`
  query AccessPolicy {
    accessPolicy {
      mode
      trustedNetworks
      editable
      envPinned
    }
  }
`;

export const SET_ACCESS_POLICY_MUTATION = gql`
  mutation SetAccessPolicy($mode: AccessMode!, $trustedNetworks: [String!]) {
    setAccessPolicy(mode: $mode, trustedNetworks: $trustedNetworks)
  }
`;

export const MCP_SERVER_QUERY = gql`
  query McpServer {
    mcpServer {
      enabled
      storedEnabled
      editable
    }
  }
`;

export const SET_MCP_ENABLED_MUTATION = gql`
  mutation SetMcpEnabled($enabled: Boolean!) {
    setMcpEnabled(enabled: $enabled) {
      enabled
      storedEnabled
      editable
    }
  }
`;

export const OIDC_SETTINGS_QUERY = gql`
  query OidcSettings {
    oidcSettings {
      provider {
        displayName
        issuer
        clientId
        hasClientSecret
        extraScopes
        groupsClaim
        requiredGroup
        allowedSubject
        hasCaCertificate
        enabled
        passwordLoginDisabled
      }
    }
  }
`;

export const SAVE_OIDC_PROVIDER_MUTATION = gql`
  mutation SaveOidcProvider($input: OidcProviderInput!) {
    saveOidcProvider(input: $input) {
      provider {
        displayName
        issuer
        clientId
        hasClientSecret
        extraScopes
        groupsClaim
        requiredGroup
        allowedSubject
        hasCaCertificate
        enabled
        passwordLoginDisabled
      }
    }
  }
`;

export const TEST_OIDC_PROVIDER_MUTATION = gql`
  mutation TestOidcProvider($input: OidcProviderInput!) {
    testOidcProvider(input: $input) {
      ok
      reason
    }
  }
`;

export const DELETE_OIDC_PROVIDER_MUTATION = gql`
  mutation DeleteOidcProvider {
    deleteOidcProvider
  }
`;

export const START_OIDC_SUBJECT_LINK_MUTATION = gql`
  mutation StartOidcSubjectLink {
    startOidcSubjectLink
  }
`;

export const ONE_TIME_CODE_STATUS_QUERY = gql`
  query OneTimeCodeStatus {
    oneTimeCodeStatus {
      enabledAt
      recoveryCodesLeft
    }
  }
`;

export const START_ONE_TIME_CODES_MUTATION = gql`
  mutation StartOneTimeCodes {
    startOneTimeCodes {
      authenticatorUrl
      secret
    }
  }
`;

export const CONFIRM_ONE_TIME_CODES_MUTATION = gql`
  mutation ConfirmOneTimeCodes($code: String!) {
    confirmOneTimeCodes(code: $code)
  }
`;

export const REGENERATE_RECOVERY_CODES_MUTATION = gql`
  mutation RegenerateRecoveryCodes {
    regenerateRecoveryCodes
  }
`;

export const TURN_OFF_ONE_TIME_CODES_MUTATION = gql`
  mutation TurnOffOneTimeCodes {
    turnOffOneTimeCodes
  }
`;

export const PASSKEYS_QUERY = gql`
  query Passkeys($limit: Int!, $offset: Int!) {
    passkeysAvailable
    passkeys(limit: $limit, offset: $offset) {
      id
      name
      host
      addedAt
      lastUsedAt
    }
  }
`;

export const START_PASSKEY_REGISTRATION_MUTATION = gql`
  mutation StartPasskeyRegistration {
    startPasskeyRegistration {
      ceremony
      options
    }
  }
`;

export const FINISH_PASSKEY_REGISTRATION_MUTATION = gql`
  mutation FinishPasskeyRegistration(
    $ceremony: String!
    $credential: JSON!
    $name: String!
  ) {
    finishPasskeyRegistration(
      ceremony: $ceremony
      credential: $credential
      name: $name
    ) {
      id
    }
  }
`;

export const RENAME_PASSKEY_MUTATION = gql`
  mutation RenamePasskey($id: Int!, $name: String!) {
    renamePasskey(id: $id, name: $name) {
      id
    }
  }
`;

export const REMOVE_PASSKEY_MUTATION = gql`
  mutation RemovePasskey($id: Int!) {
    removePasskey(id: $id)
  }
`;

export const OAUTH_CONNECTED_APPS_QUERY = gql`
  query OauthConnectedApps($limit: Int!, $offset: Int!) {
    oauthConnectedApps(limit: $limit, offset: $offset) {
      grantId
      clientName
      redirectHost
      scope
      linkedAt
      lastUsedAt
    }
  }
`;

export const REVOKE_OAUTH_APP_MUTATION = gql`
  mutation RevokeOauthApp($grantId: Int!) {
    revokeOauthApp(grantId: $grantId)
  }
`;

export const OTHER_DEVICES_QUERY = gql`
  query OtherDevices {
    otherDevices {
      enabled
      devices {
        id
        platform
        lastSeenAt
      }
    }
  }
`;

export const SET_OTHER_DEVICES_MUTATION = gql`
  mutation SetOtherDevices($enabled: Boolean!) {
    setOtherDevices(enabled: $enabled) {
      enabled
    }
  }
`;

export const REMOVE_PAIRED_DEVICE_MUTATION = gql`
  mutation RemovePairedDevice($id: Int!) {
    removePairedDevice(id: $id)
  }
`;

export const OPEN_PAIRING_MUTATION = gql`
  mutation OpenPairing {
    openPairing {
      code
      expiresAt
      pausedUntil
    }
  }
`;

export const CLOSE_PAIRING_MUTATION = gql`
  mutation ClosePairing {
    closePairing
  }
`;

export const OAUTH_CLIENT_QUERY = gql`
  query OauthClient($clientId: String!, $redirectUri: String!) {
    oauthClient(clientId: $clientId, redirectUri: $redirectUri) {
      name
    }
  }
`;

export const NETWORK_ACCESS_QUERY = gql`
  query NetworkAccess {
    networkAccess {
      authenticatedAccess
      legacyCompatibility
      trustedNetworks
      trustedProxies
      trustedNetworksSource
      proxiesSource
      editable
      envPinned
      proxiesEditable
      proxiesEnvPinned
      rememberedPolicyValid
      currentClient {
        available
        peer
        resolvedClient
        forwardingHeadersIgnored
        rememberedClientAllowed
      }
      bindAddress {
        address
        storedAddress
        source
        editable
        exposedWithoutLogin
        restartRequired
        bindFallback
      }
    }
  }
`;

export const UPDATE_NETWORK_ACCESS_MUTATION = gql`
  mutation UpdateNetworkAccess($input: NetworkAccessInput!) {
    updateNetworkAccess(input: $input) {
      authenticatedAccess
      trustedNetworks
      trustedProxies
      envPinned
      bindAddress {
        address
        storedAddress
        restartRequired
      }
    }
  }
`;

export const PREVIEW_NETWORK_ACCESS_QUERY = gql`
  query PreviewNetworkAccess($input: NetworkAccessInput!) {
    previewNetworkAccess(input: $input) {
      trustedNetworks
      trustedProxies
      bindAddress
      restartRequired
      currentClientAllowed
    }
  }
`;

// One probe for the upgrade wizard: whether an access mode was ever stored,
// whether this deployment allows changing it, and what the bind question
// should default to. Combined so an already-configured install pays a single
// round trip before the app renders.
export const SECURITY_SETUP_STATE_QUERY = gql`
  query SecuritySetupState {
    adminLoginStatus {
      enabled
    }
    accessPolicy {
      editable
      configured
      strictSecurity
    }
    httpBindAddress {
      address
      storedAddress
      editable
    }
    serverRestart {
      supported
      refusal
      deployment
    }
  }
`;

export const ENABLE_LOGIN_MUTATION = gql`
  mutation EnableLogin($username: String!, $password: String!) {
    enableLogin(username: $username, password: $password)
  }
`;

export const DISABLE_LOGIN_MUTATION = gql`
  mutation DisableLogin {
    disableLogin
  }
`;

export const CHANGE_PASSWORD_MUTATION = gql`
  mutation ChangePassword($currentPassword: String!, $newPassword: String!) {
    changePassword(currentPassword: $currentPassword, newPassword: $newPassword)
  }
`;

// --- RSS ---

export const RSS_SETTINGS_QUERY = gql`
  query RssSettings {
    rssFeeds {
      ...RssFeedFields
    }
    rssSeenItems(limit: 200) {
      ...RssSeenItemFields
    }
    categories {
      ...CategoryFields
    }
    scriptInstances {
      id
      name
      script
      trigger
      enabled
    }
  }
  ${RSS_RULE_FIELDS}
  ${RSS_FEED_FIELDS}
  ${RSS_SEEN_ITEM_FIELDS}
  ${CATEGORY_FIELDS}
`;

export const WATCH_FOLDER_SETTINGS_QUERY = gql`
  query WatchFolderSettings {
    settings {
      watchFolder {
        mode
        path
        pollIntervalSecs
        stabilitySecs
        categoryFromSubfolders
        scanningPaused
      }
    }
  }
`;

export const ADD_RSS_FEED_MUTATION = gql`
  mutation AddRssFeed($input: RssFeedInput!) {
    addRssFeed(input: $input) {
      ...RssFeedFields
    }
  }
  ${RSS_RULE_FIELDS}
  ${RSS_FEED_FIELDS}
`;

export const UPDATE_RSS_FEED_MUTATION = gql`
  mutation UpdateRssFeed($id: Int!, $input: RssFeedInput!) {
    updateRssFeed(id: $id, input: $input) {
      ...RssFeedFields
    }
  }
  ${RSS_RULE_FIELDS}
  ${RSS_FEED_FIELDS}
`;

export const DELETE_RSS_FEED_MUTATION = gql`
  mutation DeleteRssFeed($id: Int!) {
    deleteRssFeed(id: $id)
  }
`;

export const ADD_RSS_RULE_MUTATION = gql`
  mutation AddRssRule($feedId: Int!, $input: RssRuleInput!) {
    addRssRule(feedId: $feedId, input: $input) {
      ...RssRuleFields
    }
  }
  ${RSS_RULE_FIELDS}
`;

export const UPDATE_RSS_RULE_MUTATION = gql`
  mutation UpdateRssRule($id: Int!, $input: RssRuleInput!) {
    updateRssRule(id: $id, input: $input) {
      ...RssRuleFields
    }
  }
  ${RSS_RULE_FIELDS}
`;

export const DELETE_RSS_RULE_MUTATION = gql`
  mutation DeleteRssRule($id: Int!) {
    deleteRssRule(id: $id)
  }
`;

export const RUN_RSS_SYNC_MUTATION = gql`
  mutation RunRssSync($feedId: Int) {
    runRssSync(feedId: $feedId) {
      feedsPolled
      itemsFetched
      itemsNew
      itemsAccepted
      itemsSubmitted
      itemsIgnored
      errors
      feedResults {
        feedId
        feedName
        itemsFetched
        itemsNew
        itemsAccepted
        itemsSubmitted
        itemsIgnored
        errors
      }
    }
  }
`;

export const DELETE_RSS_SEEN_ITEM_MUTATION = gql`
  mutation DeleteRssSeenItem($feedId: Int!, $itemId: String!) {
    deleteRssSeenItem(feedId: $feedId, itemId: $itemId)
  }
`;

export const CLEAR_RSS_SEEN_ITEMS_MUTATION = gql`
  mutation ClearRssSeenItems($feedId: Int) {
    clearRssSeenItems(feedId: $feedId)
  }
`;

export const SCAN_WATCH_FOLDER_MUTATION = gql`
  mutation ScanWatchFolder {
    scanWatchFolder {
      discoveredFiles
      queuedNzbs
      skippedInputs {
        path
        reason
        detail
      }
      permanentErrors {
        path
        reason
        detail
      }
      transientErrors {
        path
        reason
        detail
      }
      markerRenamedSources {
        from
        to
        marker
      }
    }
  }
`;

// ── Schedules ───────────────────────────────────────────────────────────────

export const SCHEDULES_QUERY = gql`
  query Schedules {
    schedules {
      id
      enabled
      label
      days
      time
      actionType
      class
      track
      times
      everyHourAtMinute
      serverId
      serverActive
      quotaMeteringEnabled
      quotaEgressId
      pruneFailed {
        deleteFiles
      }
      pruneCompleted {
        deleteFiles
      }
      pruneCancelled {
        deleteFiles
      }
      speedLimits {
        kind
        id
        download
        upload
      }
      hardwareProfile
      splitUsenetPct
    }
  }
`;

export const CREATE_SCHEDULE_MUTATION = gql`
  mutation CreateSchedule($input: ScheduleInput!) {
    createSchedule(input: $input) {
      id
      enabled
      label
      days
      time
      actionType
      class
      track
      times
      everyHourAtMinute
      serverId
      serverActive
      quotaMeteringEnabled
      quotaEgressId
      pruneFailed {
        deleteFiles
      }
      pruneCompleted {
        deleteFiles
      }
      pruneCancelled {
        deleteFiles
      }
      speedLimits {
        kind
        id
        download
        upload
      }
      hardwareProfile
      splitUsenetPct
    }
  }
`;

export const UPDATE_SCHEDULE_MUTATION = gql`
  mutation UpdateSchedule($id: String!, $input: ScheduleInput!) {
    updateSchedule(id: $id, input: $input) {
      id
      enabled
      label
      days
      time
      actionType
      class
      track
      times
      everyHourAtMinute
      serverId
      serverActive
      quotaMeteringEnabled
      quotaEgressId
      pruneFailed {
        deleteFiles
      }
      pruneCompleted {
        deleteFiles
      }
      pruneCancelled {
        deleteFiles
      }
      speedLimits {
        kind
        id
        download
        upload
      }
      hardwareProfile
      splitUsenetPct
    }
  }
`;

export const DELETE_SCHEDULE_MUTATION = gql`
  mutation DeleteSchedule($id: String!) {
    deleteSchedule(id: $id) {
      id
      enabled
      label
      days
      time
      actionType
      class
      track
      times
      everyHourAtMinute
      serverId
      serverActive
      quotaMeteringEnabled
      quotaEgressId
      pruneFailed {
        deleteFiles
      }
      pruneCompleted {
        deleteFiles
      }
      pruneCancelled {
        deleteFiles
      }
      speedLimits {
        kind
        id
        download
        upload
      }
      hardwareProfile
      splitUsenetPct
    }
  }
`;

export const TOGGLE_SCHEDULE_MUTATION = gql`
  mutation ToggleSchedule($id: String!, $enabled: Boolean!) {
    toggleSchedule(id: $id, enabled: $enabled) {
      id
      enabled
      label
      days
      time
      actionType
      class
      track
      times
      everyHourAtMinute
      serverId
      serverActive
      quotaMeteringEnabled
      quotaEgressId
      pruneFailed {
        deleteFiles
      }
      pruneCompleted {
        deleteFiles
      }
      pruneCancelled {
        deleteFiles
      }
      speedLimits {
        kind
        id
        download
        upload
      }
      hardwareProfile
      splitUsenetPct
    }
  }
`;

const POST_PROCESSING_SETTINGS_FIELDS = gql`
  fragment PostProcessingSettingsFields on PostProcessingSettingsGql {
    scriptDirectory
    executionEnabled
    concurrency
    eventScriptTimeoutSeconds
    fileDownloadedEventInterval
    scriptOutputRunsPerJob
    scriptOutputFailedRunsPerJob
    terminationGraceSeconds
    pythonInterpreter
    powershellInterpreter
    batchInterpreter
    goInterpreter
    unacceptableExtensions
    strictSecurityRefusesExecution
    globalScriptsRun
    confineScripts
    requireConfinement
    confinementPaths
  }
`;

const SCRIPT_INSTANCE_FIELDS = gql`
  fragment ScriptInstanceFields on ScriptInstance {
    id
    name
    script
    trigger
    queueEvent
    inputs {
      name
      value
      sealed
      secret {
        id
        name
      }
    }
    categories
    enabled
    blocking
    timeoutSeconds
    schedule {
      days
      times
      runAtStartup
    }
    runOrder
    scriptProblem
    headerDrift
  }
`;

const SCRIPT_TEST_RUN_FIELDS = gql`
  fragment ScriptTestRunFields on ScriptTestRun {
    id
    instanceId
    instanceName
    script
    event
    kind
    queueEvent
    adapter
    startedAtEpochMs
    timeoutSeconds
    running
    status
    exitCode
    durationMs
    errorMessage
    log
    logTruncated
    inputs {
      name
      value
    }
    arguments
    commands
    commandsTruncated
  }
`;

/** The operating system the server runs on. */
export const SERVER_PLATFORM_QUERY = gql`
  query ServerPlatform {
    platformNetworking {
      operatingSystem
    }
  }
`;

export const POST_PROCESSING_SETTINGS_QUERY = gql`
  query PostProcessingSettings {
    postProcessingSettings {
      ...PostProcessingSettingsFields
    }
  }
  ${POST_PROCESSING_SETTINGS_FIELDS}
`;

const SCRIPT_RUNTIME_FIELDS = gql`
  fragment ScriptRuntimeFields on ScriptRuntime {
    runtime
    state
    version
    lineState
    received
    total
    error {
      code
      message
    }
    autoUpdate
    availableSafe
    availableUnsafe
    offered {
      line {
        major
        minor
      }
      version
    }
    checking
    checkError {
      code
      message
    }
  }
`;

/** What the first-run setup's scripts step shows, and the limits its save has to repeat. */
export const FIRST_RUN_SCRIPTS_QUERY = gql`
  query FirstRunScripts {
    postProcessingSettings {
      scriptDirectory
      executionEnabled
      concurrency
      terminationGraceSeconds
      pythonInterpreter
      powershellInterpreter
      batchInterpreter
      goInterpreter
    }
    scriptRuntimes {
      ...ScriptRuntimeFields
    }
  }
  ${SCRIPT_RUNTIME_FIELDS}
`;

/** The toolchains the daemon installs for scripts. */
export const SCRIPT_RUNTIMES_QUERY = gql`
  query ScriptRuntimes {
    scriptRuntimes {
      ...ScriptRuntimeFields
    }
  }
  ${SCRIPT_RUNTIME_FIELDS}
`;

export const INSTALL_SCRIPT_RUNTIME_MUTATION = gql`
  mutation InstallScriptRuntime(
    $runtime: ScriptRuntimeName!
    $line: ScriptRuntimeLineInput
  ) {
    installScriptRuntime(runtime: $runtime, line: $line) {
      ...ScriptRuntimeFields
    }
  }
  ${SCRIPT_RUNTIME_FIELDS}
`;

export const UPGRADE_SCRIPT_RUNTIME_MUTATION = gql`
  mutation UpgradeScriptRuntime(
    $runtime: ScriptRuntimeName!
    $version: String!
  ) {
    upgradeScriptRuntime(runtime: $runtime, version: $version) {
      ...ScriptRuntimeFields
    }
  }
  ${SCRIPT_RUNTIME_FIELDS}
`;

export const SET_SCRIPT_RUNTIME_AUTO_UPDATE_MUTATION = gql`
  mutation SetScriptRuntimeAutoUpdate(
    $runtime: ScriptRuntimeName!
    $enabled: Boolean!
  ) {
    setScriptRuntimeAutoUpdate(runtime: $runtime, enabled: $enabled) {
      ...ScriptRuntimeFields
    }
  }
  ${SCRIPT_RUNTIME_FIELDS}
`;

export const CHECK_SCRIPT_RUNTIMES_MUTATION = gql`
  mutation CheckScriptRuntimes($runtime: ScriptRuntimeName) {
    checkScriptRuntimes(runtime: $runtime) {
      ...ScriptRuntimeFields
    }
  }
  ${SCRIPT_RUNTIME_FIELDS}
`;

export const REMOVE_SCRIPT_RUNTIME_MUTATION = gql`
  mutation RemoveScriptRuntime($runtime: ScriptRuntimeName!) {
    removeScriptRuntime(runtime: $runtime) {
      ...ScriptRuntimeFields
    }
  }
  ${SCRIPT_RUNTIME_FIELDS}
`;

/** What runs, and the categories an instance can be narrowed to. */
export const SCRIPT_INSTANCES_QUERY = gql`
  query ScriptInstances {
    postProcessingSettings {
      scriptDirectory
      globalScriptsRun
    }
    scriptInstances {
      ...ScriptInstanceFields
    }
    categories {
      id
      name
    }
  }
  ${SCRIPT_INSTANCE_FIELDS}
`;

/**
 * What the scripts directory holds. Asked for on its own: a directory that
 * cannot be listed fails this query and nothing else, so the instances that
 * are saved stay on screen.
 */
export const DISCOVERED_SCRIPTS_QUERY = gql`
  query DiscoveredScripts {
    discoveredScripts {
      scripts {
        name
        displayName
        adapter
        kinds
        queueEvents
        taskTimes
        version
        options {
          name
          section
          optionType
          displayName
          description
          select
          required
          defaultValue
        }
        preset {
          triggers {
            trigger
            queueEvent
          }
          taskTimes
          inputs {
            name
            value
            secret
          }
        }
      }
      problems {
        name
        message
      }
    }
  }
`;

export const SET_POST_PROCESSING_SETTINGS_MUTATION = gql`
  mutation SetPostProcessingSettings($input: PostProcessingSettingsInput!) {
    setPostProcessingSettings(input: $input) {
      ...PostProcessingSettingsFields
    }
  }
  ${POST_PROCESSING_SETTINGS_FIELDS}
`;

export const SET_POST_PROCESSING_SCRIPT_DIRECTORY_MUTATION = gql`
  mutation SetPostProcessingScriptDirectory($directory: String!) {
    setPostProcessingScriptDirectory(directory: $directory) {
      ...PostProcessingSettingsFields
    }
  }
  ${POST_PROCESSING_SETTINGS_FIELDS}
`;

export const CREATE_SCRIPT_INSTANCE_MUTATION = gql`
  mutation CreateScriptInstance($input: ScriptInstanceInput!) {
    createScriptInstance(input: $input) {
      ...ScriptInstanceFields
    }
  }
  ${SCRIPT_INSTANCE_FIELDS}
`;

export const UPDATE_SCRIPT_INSTANCE_MUTATION = gql`
  mutation UpdateScriptInstance($id: String!, $input: ScriptInstanceInput!) {
    updateScriptInstance(id: $id, input: $input) {
      ...ScriptInstanceFields
    }
  }
  ${SCRIPT_INSTANCE_FIELDS}
`;

const SECRET_FIELDS = gql`
  fragment SecretFields on Secret {
    id
    name
    createdAt
    updatedAt
    uses {
      kind
      id
      name
    }
  }
`;

/** Every named secret, with all that links it. Values never come back. */
export const SECRETS_QUERY = gql`
  query Secrets {
    secrets {
      ...SecretFields
    }
  }
  ${SECRET_FIELDS}
`;

/** Every named secret, for a field that links one. */
export const SECRET_NAMES_QUERY = gql`
  query SecretNames {
    secrets {
      id
      name
    }
  }
`;

export const CREATE_SECRET_MUTATION = gql`
  mutation CreateSecret($name: String!, $value: String!) {
    createSecret(name: $name, value: $value) {
      ...SecretFields
    }
  }
  ${SECRET_FIELDS}
`;

export const UPDATE_SECRET_MUTATION = gql`
  mutation UpdateSecret($id: String!, $name: String, $value: String) {
    updateSecret(id: $id, name: $name, value: $value) {
      ...SecretFields
    }
  }
  ${SECRET_FIELDS}
`;

export const DELETE_SECRET_MUTATION = gql`
  mutation DeleteSecret($id: String!) {
    deleteSecret(id: $id)
  }
`;

export const DELETE_SCRIPT_INSTANCE_MUTATION = gql`
  mutation DeleteScriptInstance($id: String!) {
    deleteScriptInstance(id: $id)
  }
`;

export const REORDER_SCRIPT_INSTANCES_MUTATION = gql`
  mutation ReorderScriptInstances($trigger: ScriptKind!, $ids: [String!]!) {
    reorderScriptInstances(trigger: $trigger, ids: $ids) {
      ...ScriptInstanceFields
    }
  }
  ${SCRIPT_INSTANCE_FIELDS}
`;

export const SET_UP_SCRIPT_FROM_HEADER_MUTATION = gql`
  mutation SetUpScriptFromHeader($script: String!) {
    setUpScriptFromHeader(script: $script) {
      ...ScriptInstanceFields
    }
  }
  ${SCRIPT_INSTANCE_FIELDS}
`;

export const REAPPLY_SCRIPT_HEADER_MUTATION = gql`
  mutation ReapplyScriptHeader($id: String!) {
    reapplyScriptHeader(id: $id) {
      ...ScriptInstanceFields
    }
  }
  ${SCRIPT_INSTANCE_FIELDS}
`;

export const TEST_SCRIPT_INSTANCE_MUTATION = gql`
  mutation TestScriptInstance($id: String!) {
    testScriptInstance(id: $id) {
      ...ScriptTestRunFields
    }
  }
  ${SCRIPT_TEST_RUN_FIELDS}
`;

export const SCRIPT_TEST_RUN_QUERY = gql`
  query ScriptTestRun($id: String!) {
    scriptTestRun(id: $id) {
      ...ScriptTestRunFields
    }
  }
  ${SCRIPT_TEST_RUN_FIELDS}
`;

export const CANCEL_SCRIPT_TEST_MUTATION = gql`
  mutation CancelScriptTest($id: String!) {
    cancelScriptTest(id: $id)
  }
`;

export const POST_PROCESSING_RESULTS_QUERY = gql`
  query PostProcessingResults($jobId: Int!) {
    postProcessingResults(jobId: $jobId) {
      script
      instanceId
      instanceName
      event
      adapter
      status
      exitCode
      durationMs
      outputTail
      outputId
      outputRetained
      outputTruncated
      errorMessage
      finishedAtEpochMs
      background
      unconfinedCause
    }
  }
`;

export const SCRIPT_RUNS_QUERY = gql`
  query ScriptRuns(
    $limit: Int
    $before: String
    $kind: ScriptKind
    $script: String
    $jobId: Int
    $status: ScriptStatusGql
  ) {
    scriptRuns(
      limit: $limit
      before: $before
      kind: $kind
      script: $script
      jobId: $jobId
      status: $status
    ) {
      runs {
        id
        jobId
        jobName
        script
        instanceId
        instanceName
        event
        kind
        queueEvent
        background
        adapter
        status
        exitCode
        durationMs
        outputTail
        outputTruncated
        outputRetained
        errorMessage
        finishedAtEpochMs
        unconfinedCause
      }
      nextBefore
      total
      statusCounts {
        status
        count
      }
    }
  }
`;

export const RERUN_POST_PROCESSING_MUTATION = gql`
  mutation RerunPostProcessing($jobId: Int!) {
    rerunPostProcessing(jobId: $jobId)
  }
`;

export const CANCEL_JOB_POST_PROCESSING_MUTATION = gql`
  mutation CancelJobPostProcessing($jobId: Int!) {
    cancelJobPostProcessing(jobId: $jobId)
  }
`;

export const BACKUP_LIBRARY_QUERY = gql`
  query BackupLibrary {
    backups {
      filename
      sizeBytes
      createdTime
      formatVersion
      sourceWeaverVersion
      sourceEngine
      encrypted
      rowCounts
      trigger
      status
      error
    }
    backupSettings {
      customBackupPath
      backupPath
    }
    autoBackupSettings {
      enabled
      dailyTimeLocal
      autoBackupKeyPresent
      nextRunAt
    }
  }
`;
export const UPDATE_BACKUP_SETTINGS_MUTATION = gql`
  mutation UpdateBackupSettings($path: String) {
    updateBackupSettings(customBackupPath: $path) {
      customBackupPath
      backupPath
    }
  }
`;
export const UPDATE_AUTO_BACKUP_SETTINGS_MUTATION = gql`
  mutation UpdateAutoBackupSettings($input: AutoBackupSettingsInput!) {
    updateAutoBackupSettings(input: $input) {
      enabled
      dailyTimeLocal
      autoBackupKeyPresent
      nextRunAt
    }
  }
`;
export const DELETE_BACKUP_MUTATION = gql`
  mutation DeleteBackup($filename: String!) {
    deleteBackup(filename: $filename)
  }
`;
export const BACKUP_DOWNLOAD_TOKEN_MUTATION = gql`
  mutation BackupDownloadToken($filename: String!) {
    createBackupDownloadToken(filename: $filename)
  }
`;

export const JOB_SUPPORT_REPORT_QUERY = gql`
  query JobSupportReport($jobId: Int!) {
    jobSupportReport(jobId: $jobId) {
      text
      json
    }
  }
`;

export const ANALYZE_NZB_MUTATION = gql`
  mutation AnalyzeNzb($input: AnalyzeNzbInput!) {
    analyzeNzb(input: $input) {
      text
      json
    }
  }
`;

export const ANALYZE_TORRENT_MUTATION = gql`
  mutation AnalyzeTorrent($input: AnalyzeTorrentInput!) {
    analyzeTorrent(input: $input) {
      text
      json
    }
  }
`;

export const ARCHIVE_PASSWORD_SETTINGS_QUERY = gql`
  query ArchivePasswordSettings {
    archivePasswordSettings {
      hasPasswords
      passwordFile
    }
  }
`;

// Omit the file argument entirely when changing only the list. An absent
// variable referenced by that argument is resolved as null by the server.
export const UPDATE_ARCHIVE_PASSWORD_LIST_MUTATION = gql`
  mutation UpdateArchivePasswordSettings($passwords: [String!]!) {
    updateArchivePasswordSettings(passwords: $passwords) {
      hasPasswords
      passwordFile
    }
  }
`;

export const UPDATE_ARCHIVE_PASSWORD_SETTINGS_MUTATION = gql`
  mutation UpdateArchivePasswordSettings(
    $passwords: [String!]
    $passwordFile: String
  ) {
    updateArchivePasswordSettings(
      passwords: $passwords
      passwordFile: $passwordFile
    ) {
      hasPasswords
      passwordFile
    }
  }
`;

/**
 * The unwanted extension list and what a download holding one comes to,
 * which General edits apart from the script settings they are stored with.
 */
export const UNACCEPTABLE_EXTENSIONS_QUERY = gql`
  query UnacceptableExtensions {
    postProcessingSettings {
      unacceptableExtensions
      unwantedExtensionAction
    }
  }
`;

export const SET_UNACCEPTABLE_EXTENSIONS_MUTATION = gql`
  mutation SetUnacceptableExtensions($extensions: [String!]!) {
    setUnacceptableExtensions(extensions: $extensions)
  }
`;

export const SET_UNWANTED_EXTENSION_ACTION_MUTATION = gql`
  mutation SetUnwantedExtensionAction($action: UnwantedExtensionAction!) {
    setUnwantedExtensionAction(action: $action)
  }
`;

/** What another client's config file holds. Passwords and script option values are never sent back. */
export const PREVIEW_CLIENT_CONFIG_MUTATION = gql`
  mutation PreviewClientConfig($input: ClientConfigInput!) {
    previewClientConfig(input: $input) {
      client
      servers {
        host
        port
        alreadySaved
      }
      folders {
        kind
        path
        mappedPath
        state
      }
      categories {
        name
        folder
        mappedFolder
        folderState
        alreadySaved
      }
      limits {
        downloadBytesPerSecond
        uploadBytesPerSecond
      }
      schedules {
        days
        time
        enabled
        action
        limitBytesPerSec
        serverName
        scriptName
        state
      }
      scripts {
        fileName
        state
      }
      torrentSettings {
        setting
        value
        mappedPath
      }
      skipped {
        reason
        count
      }
    }
  }
`;

export const APPLY_CLIENT_CONFIG_MUTATION = gql`
  mutation ApplyClientConfig(
    $input: ClientConfigInput!
    $sections: [ImportSection!]!
  ) {
    applyClientConfig(input: $input, sections: $sections) {
      sections {
        section
        applied
        alreadySaved
        refused {
          name
          code
          candidates
        }
      }
    }
  }
`;

/** Every tag made, with how many jobs carry each, queued or in history. */
export const JOB_TAGS_QUERY = gql`
  query JobTags {
    jobTags {
      name
      count
    }
  }
`;

export const ADD_JOB_TAGS_MUTATION = gql`
  mutation AddJobTags($ids: [Int!]!, $tags: [String!]!) {
    addJobTags(ids: $ids, tags: $tags) {
      name
      count
    }
  }
`;

export const REMOVE_JOB_TAGS_MUTATION = gql`
  mutation RemoveJobTags($ids: [Int!]!, $tags: [String!]!) {
    removeJobTags(ids: $ids, tags: $tags) {
      name
      count
    }
  }
`;
