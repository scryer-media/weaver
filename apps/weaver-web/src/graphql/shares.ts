// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { gql } from "urql";

const SHARE_FIELDS = `id name host port share username domain hasPassword requireEncryption verifyUploads`;

export const SMB_SHARES_QUERY = gql`query SmbShares { smbShares { ${SHARE_FIELDS} } }`;

/** The routes of the network, whose list changes when a share is added, renamed or removed anywhere. */
export const SMB_SHARE_ROUTES_SUBSCRIPTION = gql`
  subscription SmbShareRoutes {
    networkFlow {
      consumers {
        id
        name
        kind
      }
    }
  }
`;

/** The saved shares as a picker lists them. */
export const SMB_SHARE_NAMES_QUERY = gql`
  query SmbShareNames {
    smbShares {
      id
      name
    }
  }
`;

export const ADD_SMB_SHARE_MUTATION = gql`
  mutation AddSmbShare($input: SmbShareInput!) {
    addSmbShare(input: $input) {
      id
    }
  }
`;

export const UPDATE_SMB_SHARE_MUTATION = gql`
  mutation UpdateSmbShare($id: Int!, $input: SmbShareInput!) {
    updateSmbShare(id: $id, input: $input) {
      id
    }
  }
`;

export const DELETE_SMB_SHARE_MUTATION = gql`
  mutation DeleteSmbShare($id: Int!) {
    deleteSmbShare(id: $id)
  }
`;

export const TEST_SMB_SHARE_MUTATION = gql`
  mutation TestSmbShare($id: Int!) {
    testSmbShare(id: $id) {
      outcome
      freeBytes
      totalBytes
      folder
    }
  }
`;

const SEARCH_FIELDS = `state outcome dropped servers { id addresses port name workgroup domain via }`;

export const FIND_SMB_SERVERS_MUTATION = gql`mutation FindSmbServers { findSmbServers { ${SEARCH_FIELDS} } }`;

export const SMB_SERVER_SEARCH_QUERY = gql`query SmbServerSearch { smbServerSearch { ${SEARCH_FIELDS} } }`;

export const SMB_HOST_SHARES_MUTATION = gql`
  mutation SmbHostShares($input: SmbHostSharesInput!) {
    smbHostShares(input: $input) {
      outcome
      shares
    }
  }
`;
