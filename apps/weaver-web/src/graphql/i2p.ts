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
      boundPort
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

/** Whether browsing is on: what the navigation reads. */
export const I2P_BROWSING_ENABLED_QUERY = gql`
  query I2pBrowsingEnabled {
    i2pBrowsing {
      enabled
    }
  }
`;

/** The host that tells whether this browser uses the browser proxy. */
export const I2P_BROWSING_CHECK_QUERY = gql`
  query I2pBrowsingCheck {
    i2pBrowsing {
      checkHost
    }
  }
`;

export const I2P_BROWSING_QUERY = gql`
  query I2pBrowsing {
    i2pBrowsing {
      enabled
      port
      bind
      bindChoices
      username
      listener
      bindFault
      unrouted
      checkHost
    }
    i2pAddressBook {
      release
      fetchedAt
      updating
      updateFailure
    }
  }
`;

export const I2P_BROWSING_SETTINGS_QUERY = gql`
  query I2pBrowsingSettings {
    i2pBrowsing {
      enabled
      port
      bind
    }
  }
`;

export const I2P_BROWSING_SAVE_MUTATION = gql`
  mutation SaveI2pBrowsing($input: I2pBrowsingInput!) {
    saveI2pBrowsing(input: $input) {
      login {
        username
        password
      }
    }
  }
`;

export const I2P_BROWSING_NEW_PASSWORD_MUTATION = gql`
  mutation NewI2pBrowsingPassword {
    newI2pBrowsingPassword {
      username
      password
    }
  }
`;

/** One page of the address book's names. */
export const I2P_ADDRESS_BOOK_QUERY = gql`
  query I2pAddressBook($filter: String, $first: Int, $after: String) {
    i2pAddressBook(filter: $filter, first: $first, after: $after) {
      items {
        name
        b32
        favorite
      }
      nextAfter
      updating
    }
  }
`;

/** Leave to show one I2P site in a frame here. */
export const I2P_SITE_OPEN_MUTATION = gql`
  mutation OpenI2pSite($host: String!) {
    openI2pSite(host: $host) {
      host
      pass
      scripts
    }
  }
`;

/** The torrents that a site shown in a frame here led to, not added yet. */
export const I2P_SITE_HELD_QUERY = gql`
  query I2pSiteHeld($host: String!) {
    i2pSiteHeld(host: $host) {
      id
      name
      sizeBytes
    }
  }
`;

export const I2P_SITE_HELD_ADD_MUTATION = gql`
  mutation AddI2pSiteHeld($id: String!, $category: String) {
    addI2pSiteHeld(id: $id, category: $category) {
      status
    }
  }
`;

export const I2P_SITE_HELD_DROP_MUTATION = gql`
  mutation DropI2pSiteHeld($id: String!) {
    dropI2pSiteHeld(id: $id)
  }
`;

export const I2P_SITE_FAVORITE_MUTATION = gql`
  mutation SetI2pSiteFavorite($name: String!, $favorite: Boolean!) {
    setI2pSiteFavorite(name: $name, favorite: $favorite)
  }
`;

export const I2P_SITE_SCRIPTS_MUTATION = gql`
  mutation SetI2pSiteScripts($host: String!, $scripts: Boolean!) {
    setI2pSiteScripts(host: $host, scripts: $scripts)
  }
`;

export const I2P_ADDRESS_BOOK_UPDATE_MUTATION = gql`
  mutation UpdateI2pAddressBook {
    updateI2pAddressBook
  }
`;
