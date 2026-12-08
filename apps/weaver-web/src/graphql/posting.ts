// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import type { DocumentNode } from "graphql";
import { gql } from "urql";

const ROUTE_FIELDS =
  "legs { egressId weight path { kind directFallback rungs { kind proxyId poolId chainIds } } } failover dnsProfileId";

/** What a posting job's row shows in the list: no settings, no progress beyond the saved counts. */
const POSTING_JOB_ROW_FIELDS = `
  fragment PostingJobRowFields on PostingJob {
    id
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
    packaging
    codec
    level
    solid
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

/** One page of posting jobs, newest first, with what the running ones have done. */
export const POSTING_JOBS_QUERY = gql`
  query PostingJobs($first: Int, $after: Int, $status: PostingJobStatus) {
    postingJobs(first: $first, after: $after, status: $status) {
      items {
        ...PostingJobRowFields
        progress {
          phase
          postedArticles
        }
      }
      nextAfter
    }
  }
  ${POSTING_JOB_ROW_FIELDS}
`;

/** One posting job, as its detail shows it. */
export const POSTING_JOB_QUERY = gql`
  query PostingJob($id: Int!) {
    postingJob(id: $id) {
      ...PostingJobRowFields
      startedAt
      settledAt
      profileName
      baseDir
      failedTries
      reposts
      elapsedMs
      errorText
      nzbLength
      tags
      progress {
        phase
        postedArticles
        sentArticles
        checkedArticles
        bytes
        failedTries
        reposts
        elapsedMs
        hold {
          code
          egress
        }
      }
    }
  }
  ${POSTING_JOB_ROW_FIELDS}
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

export const PAUSE_POSTING_JOB_MUTATION = gql`
  mutation PausePostingJob($id: Int!) {
    pausePostingJob(id: $id) {
      id
      status
    }
  }
`;

export const RESUME_POSTING_JOB_MUTATION = gql`
  mutation ResumePostingJob($id: Int!) {
    resumePostingJob(id: $id) {
      id
      status
    }
  }
`;

export const CANCEL_POSTING_JOB_MUTATION = gql`
  mutation CancelPostingJob($id: Int!) {
    cancelPostingJob(id: $id) {
      id
      status
    }
  }
`;

export const REMOVE_POSTING_JOB_MUTATION = gql`
  mutation RemovePostingJob($id: Int!) {
    removePostingJob(id: $id) {
      id
    }
  }
`;

/** The saved defaults and profiles a new job's settings are taken from. */
export const POSTING_LAYERS_QUERY = gql`
  query PostingLayers {
    postingDefaults {
      ...PostingSettingsLayerFields
    }
    postingProfiles {
      name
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
  ) {
    savePostingProfile(name: $name, settings: $settings) {
      name
    }
  }
`;

export const DELETE_POSTING_PROFILE_MUTATION = gql`
  mutation DeletePostingProfile($name: String!) {
    deletePostingProfile(name: $name)
  }
`;

/** The posting switch, as the settings hold it. */
export const POSTING_SWITCH_QUERY = gql`
  query PostingSwitch {
    settings {
      posting {
        enabled
      }
    }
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
