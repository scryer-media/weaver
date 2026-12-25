// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { DocumentNode } from "graphql";
import { gql } from "urql";

const ROUTE_FIELDS =
  "legs { egressId weight path { kind directFallback rungs { kind proxyId poolId chainIds } } } failover dnsProfileId";

/** What an upload job's row shows in the list: no settings, no progress beyond the saved counts. */
const UPLOAD_JOB_ROW_FIELDS = `
  fragment UploadJobRowFields on UploadJob {
    id
    kind
    name
    status
    createdAt
    totalBytes
    totalArticles
    postedArticles
    errorCode
  }
`;

const POSTING_SETTINGS_FIELDS = `
  fragment PostingSettingsLayerFields on PostingJobSettings {
    groups
    from
    domain
    obfuscation
    articleBytes
    lineLength
    check
    checkDelayMs
    recovery
    recoveryPercent
    packaging
    compress
    laneCount
    rejectedRetries
    rejectedReposts
    checkTries
    recheckDelayMs
    missingReposts
    resends
    busyRetryMs
  }
`;

/** One page of upload jobs, newest first, with what the running ones have done. */
export const UPLOAD_JOBS_QUERY = gql`
  query UploadJobs(
    $first: Int
    $after: Int
    $status: UploadJobStatus
    $kind: UploadKind
  ) {
    uploadJobs(first: $first, after: $after, status: $status, kind: $kind) {
      items {
        ...UploadJobRowFields
        progress {
          phase
          postedArticles
          hashedPieces
        }
        torrent {
          totalPieces
        }
      }
      nextAfter
    }
  }
  ${UPLOAD_JOB_ROW_FIELDS}
`;

/** One upload job, as its detail shows it. */
export const UPLOAD_JOB_QUERY = gql`
  query UploadJob($id: Int!) {
    uploadJob(id: $id) {
      ...UploadJobRowFields
      startedAt
      settledAt
      profileName
      baseDir
      acceptedArticles
      failedTries
      reposts
      elapsedMs
      errorText
      errorReason
      failedTry {
        server
        messageId
        stage
        replyCode
        replyText
        sends
        messageIds
      }
      nzbLength
      nzbIncomplete
      tags
      hasArchivePassword
      passwordInNzb
      postingServers {
        serverId
        host
        routeKind
        mayPost
      }
      progress {
        phase
        postedArticles
        sentArticles
        checkedArticles
        bytes
        failedTries
        reposts
        elapsedMs
        hashedPieces
        hold {
          code
          egress
        }
      }
      torrent {
        sourcePath
        format
        pieceLength
        totalPieces
        private
        startSeeding
        comment
        source
        trackers
        webSeeds
        infoHashV1
        infoHashV2
        torrentLength
        seedJobId
      }
    }
  }
  ${UPLOAD_JOB_ROW_FIELDS}
`;

/** What a job would be, before it is made. */
export const POSTING_PLAN_QUERY = gql`
  query PostingPlan($input: PostingJobInput!) {
    postingPlan(input: $input) {
      fileCount
      articleCount
      payloadBytes
      recoveryBytes
      stagingBytes
      archiveName
      emptyFileCount
      emptyDirCount
      packsEmptyEntries
      par3RecordsEmptyEntries
      renamedFiles {
        listed {
          from
          to
          setName
          reasons
        }
        count
      }
      leftOutFiles {
        listed {
          path
        }
        count
      }
      filesInFolders
      foldersNotCarried
      postingServers {
        serverId
        host
        routeKind
        mayPost
      }
      settings {
        values {
          ...PostingSettingsLayerFields
        }
        sources {
          field
          layer
        }
      }
    }
  }
  ${POSTING_SETTINGS_FIELDS}
`;

export const CREATE_POSTING_JOB_MUTATION = gql`
  mutation CreatePostingJob($input: PostingJobInput!) {
    createPostingJob(input: $input) {
      id
      status
    }
  }
`;

export const NEW_ARCHIVE_PASSWORD_QUERY = gql`
  query NewArchivePassword {
    newArchivePassword
  }
`;

export const UPLOAD_JOB_PASSWORD_QUERY = gql`
  query UploadJobPassword($id: Int!) {
    uploadJob(id: $id) {
      id
      archivePassword
    }
  }
`;

export const I2P_TORRENT_AVAILABLE_QUERY = gql`
  query I2pTorrentAvailable {
    i2pTorrentAvailable
  }
`;

export const I2P_TORRENT_NAMES_QUERY = gql`
  query I2pTorrentNames($after: String) {
    i2pNames(after: $after, limit: 16) {
      items {
        name
      }
      more
    }
  }
`;

/** What a torrent job would make: its files listed and its pieces laid out. */
export const TORRENT_CREATE_PLAN_QUERY = gql`
  query TorrentCreatePlan($input: TorrentJobInput!) {
    torrentCreatePlan(input: $input) {
      name
      singleFile
      format
      fileCount
      totalBytes
      pieceLength
      pieceCount
    }
  }
`;

export const CREATE_TORRENT_JOB_MUTATION = gql`
  mutation CreateTorrentJob($input: TorrentJobInput!) {
    createTorrentJob(input: $input) {
      id
      status
    }
  }
`;

/**
 * A tracker's copy of a made torrent, sent as a multipart upload: the
 * `torrent` variable is the file.
 */
export const ADD_TRACKER_TORRENT_OPERATION = `
  mutation AddTrackerTorrent($id: Int!, $torrent: Upload!) {
    addTrackerTorrent(id: $id, torrent: $torrent) {
      outcome
      torrentJobId
    }
  }
`;

export const PAUSE_UPLOAD_JOB_MUTATION = gql`
  mutation PauseUploadJob($id: Int!) {
    pauseUploadJob(id: $id) {
      id
      status
    }
  }
`;

export const RESUME_UPLOAD_JOB_MUTATION = gql`
  mutation ResumeUploadJob($id: Int!) {
    resumeUploadJob(id: $id) {
      id
      status
    }
  }
`;

export const CANCEL_UPLOAD_JOB_MUTATION = gql`
  mutation CancelUploadJob($id: Int!) {
    cancelUploadJob(id: $id) {
      id
      status
    }
  }
`;

export const REMOVE_UPLOAD_JOB_MUTATION = gql`
  mutation RemoveUploadJob($id: Int!) {
    removeUploadJob(id: $id) {
      id
    }
  }
`;

/** Weaver's own posting values, for what a field no layer sets resolves to. */
export const POSTING_BUILT_IN_QUERY = gql`
  query PostingBuiltIn {
    postingBuiltIn {
      ...PostingSettingsLayerFields
    }
  }
  ${POSTING_SETTINGS_FIELDS}
`;

/** The saved defaults and profiles a new job's settings are taken from. */
export const POSTING_LAYERS_QUERY = gql`
  query PostingLayers {
    postingDefaults {
      ...PostingSettingsLayerFields
    }
    postingProfiles {
      name
      servers
      settings {
        ...PostingSettingsLayerFields
      }
    }
  }
  ${POSTING_SETTINGS_FIELDS}
`;

export const SAVE_POSTING_DEFAULTS_MUTATION = gql`
  mutation SavePostingDefaults($settings: PostingJobSettingsInput!) {
    savePostingDefaults(settings: $settings) {
      ...PostingSettingsLayerFields
    }
  }
  ${POSTING_SETTINGS_FIELDS}
`;

export const SAVE_POSTING_PROFILE_MUTATION = gql`
  mutation SavePostingProfile(
    $name: String!
    $settings: PostingJobSettingsInput!
    $servers: [Int!]
  ) {
    savePostingProfile(name: $name, settings: $settings, servers: $servers) {
      name
    }
  }
`;

export const DELETE_POSTING_PROFILE_MUTATION = gql`
  mutation DeletePostingProfile($name: String!) {
    deletePostingProfile(name: $name)
  }
`;

export const UPDATE_POSTING_SWITCH_MUTATION = gql`
  mutation UpdatePostingSwitch($input: GeneralSettingsInput!) {
    updateSettings(input: $input) {
      posting {
        enabled
      }
    }
  }
`;

/** The caller's key scope: what decides whether the saved layers can be changed here. */
export const POSTING_CALLER_SCOPE_QUERY = gql`
  query PostingCallerScope {
    callerScope
  }
`;

/** A server's posting allow and route: read only while posting things show. */
export const SERVER_POSTING_QUERY = gql`
  query ServerPosting($id: Int!) {
    server(id: $id) {
      id
      postingAllowed
      postingRoute { ${ROUTE_FIELDS} }
    }
  }
`;

/** The servers a job or profile may choose to post to: read only by an admin key, while a picker shows. */
export const POSTING_SERVER_CHOICES_QUERY = gql`
  query PostingServerChoices {
    servers {
      id
      host
      active
      postingAllowed
    }
  }
`;

/** Allows posting to one server, leaving the rest of it as it is. */
export const SET_SERVER_POSTING_ALLOWED_MUTATION = gql`
  mutation SetServerPostingAllowed($id: Int!, $allowed: Boolean!) {
    setServerPostingAllowed(id: $id, allowed: $allowed) {
      id
      postingAllowed
    }
  }
`;

/** Which servers may post, for the networking pages: read only while posting things show. */
export const NETWORK_POSTING_SERVERS_QUERY = gql`
  query NetworkPostingServers {
    servers {
      id
      host
      connections
      postingAllowed
    }
  }
`;

/** A connection test over the route the server posts on. */
export const TEST_POSTING_CONNECTION_MUTATION = gql`
  mutation TestPostingConnection($input: ServerInput!) {
    testConnection(input: $input, posting: true) {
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

/**
 * The posting reads a server's editor sends beside the server's own: none
 * while posting things are hidden, its posting allow and route while they
 * show.
 */
export function serverPostingQueries(postingShown: boolean): DocumentNode[] {
  return postingShown ? [SERVER_POSTING_QUERY] : [];
}
