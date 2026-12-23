// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { gql } from "urql";

/**
 * Queries this UI asks for in its own shape.
 *
 * Everything else comes from `@/graphql/queries`. These read fields the shared
 * fragments leave out — history rows carry how long a job took, and a failed
 * one says why. Every field below is one `HistoryItem` already exposes.
 */

export const NEXT_HISTORY_PAGE_QUERY = gql`
  query NextHistoryPage($input: HistoryPageInput!) {
    historyPage(input: $input) {
      items {
        id
        name
        protocol
        displayTitle
        originalTitle
        status: state
        error
        totalBytes
        downloadedBytes
        health
        hasPassword
        category: storedCategory
        tags
        createdAt
        completedAt
        archivedAt
        deleteOperation {
          state
          locked
          action
          errorMessage
          archiveOutcome
        }
      }
      totalCount
      counts {
        all
        success
        failure
      }
      categoryCounts {
        category
        count
      }
      protocolCounts {
        protocol
        count
      }
    }
  }
`;

/** The newest rows the History strip's numbers are taken from, and nothing else. */
export const NEXT_HISTORY_SAMPLE_QUERY = gql`
  query NextHistorySample($input: HistoryPageInput!) {
    historyPage(input: $input) {
      items {
        id
        totalBytes
        downloadedBytes
        createdAt
        completedAt
      }
    }
  }
`;
