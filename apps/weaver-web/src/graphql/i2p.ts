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

export const I2P_STARTER_LIST_QUERY = gql`
  query I2pStarterList {
    i2pStarterList {
      autoUpdate
      autoUpdateOffered
      builtInDisabled
      builtInRelease
      release
      updateFailure
      ownList
      sources {
        kind
        location
        operator
        origin
      }
      signers {
        name
        fingerprintSha256
        origin
      }
    }
  }
`;

export const I2P_LIST_SETTINGS_MUTATION = gql`
  mutation SaveI2pListSettings($input: I2pListSettingsInput!) {
    saveI2pListSettings(input: $input)
  }
`;

export const I2P_OWN_LIST_MUTATION = gql`
  mutation SetI2pOwnList($json: String!) {
    setI2pOwnList(json: $json)
  }
`;

export const I2P_REMOVE_OWN_LIST_MUTATION = gql`
  mutation RemoveI2pOwnList {
    removeI2pOwnList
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
