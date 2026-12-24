// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { gql } from "urql";

export const I2P_SETTINGS_QUERY = gql`
  query I2pSettings {
    i2pRouterSettings {
      inheritInbound
      inheritOutbound
      inboundKib
      outboundKib
      autoMemory
      autoTcp
      autoUdp
      autoAddresses
      maxMemoryMib
      profile {
        memoryMib
        tcpMaxLinks
        udpMaxLinks
        maxAddresses
        workers
      }
      memoryMib
      tcpMaxLinks
      udpMaxLinks
      maxAddresses
      socketCeiling
      ipv4
      ipv6
      listenPort
      publicEndpoint
      reachability
      relay {
        family
        sharePercent
        maxTunnels
        stopAfterMs
      }
      dnsProfileId
    }
  }
`;

export const I2P_STATUS_QUERY = gql`
  query I2pStatus {
    i2pRouterStatus {
      state
      reason
      supported
      changePending
      outboundOnly
      sourceIssues {
        position
        reason
      }
      counters {
        knownRouters
        tcpLinks
        udpLinks
        inboundTunnels
        outboundTunnels
        relayedTunnels
        memoryMib
        memoryUsedBytes
      }
    }
  }
`;

export const I2P_SAVE_MUTATION = gql`
  mutation SaveI2pSettings($input: I2pRouterSettingsInput!) {
    saveI2pRouterSettings(input: $input)
  }
`;

export const I2P_BOOTSTRAP_QUERY = gql`
  query I2pBootstrap {
    i2pBootstrap {
      sources
      su3Sha256
      signers {
        name
      }
    }
  }
`;

export const I2P_PROPOSED_QUERY = gql`
  query ProposedI2pList {
    proposedI2pList
  }
`;

export const I2P_SIGNED_QUERY = gql`
  query I2pSignedList {
    i2pSignedList {
      release
      json
    }
  }
`;

export const I2P_FETCH_MUTATION = gql`
  mutation FetchI2pList {
    fetchI2pList {
      release
      json
    }
  }
`;

export const I2P_PREVIEW_QUERY = gql`
  query PreviewI2pList($json: String!) {
    previewI2pList(json: $json) {
      version
      sha256
      sources
      su3Sha256
      signers {
        name
        fingerprintSha256
      }
      names
      nameChanges {
        name
        change
      }
    }
  }
`;

export const I2P_ACCEPT_MUTATION = gql`
  mutation AcceptI2pList($json: String!, $sha256: String!, $trusted: Boolean!) {
    acceptI2pList(json: $json, sha256: $sha256, trusted: $trusted)
  }
`;

export const I2P_REVOKE_MUTATION = gql`
  mutation RevokeI2pSources {
    replaceI2pBootstrap(input: { sources: [], signers: [] })
  }
`;

export const I2P_CLEAR_HISTORY_MUTATION = gql`
  mutation ClearI2pHistory {
    clearI2pHistory
  }
`;

export const I2P_CLEAR_ROUTERS_MUTATION = gql`
  mutation ClearI2pRouters {
    clearI2pRouters
  }
`;

export const I2P_RESET_MUTATION = gql`
  mutation ResetI2pIdentity {
    resetI2pIdentity
  }
`;

export const I2P_NAMES_QUERY = gql`
  query I2pNames($after: String) {
    i2pNames(after: $after, limit: 32) {
      items {
        name
        addressBase64
      }
      more
    }
  }
`;

export const I2P_SAVE_NAME_MUTATION = gql`
  mutation SaveI2pName($input: I2pNameInput!) {
    setI2pName(input: $input)
  }
`;

export const I2P_REMOVE_NAME_MUTATION = gql`
  mutation RemoveI2pName($name: String!) {
    removeI2pName(name: $name)
  }
`;
