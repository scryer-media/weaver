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
  query I2pAddressBook(
    $filter: String
    $favorites: Boolean! = false
    $first: Int
    $after: String
  ) {
    i2pAddressBook(
      filter: $filter
      favorites: $favorites
      first: $first
      after: $after
    ) {
      items {
        name
        b32
        favorite
        icon
      }
      nextAfter
      updating
    }
  }
`;

/** The first favourites, by name. */
export const I2P_FAVORITE_TILES_QUERY = gql`
  query I2pFavoriteTiles($first: Int!) {
    i2pAddressBook(favorites: true, first: $first) {
      items {
        name
        icon
      }
    }
  }
`;

/** Leave to show one I2P site in a frame here. */
export const I2P_SITE_OPEN_MUTATION = gql`
  mutation OpenI2pSite(
    $host: String!
    $tab: Int!
    $colors: I2pSiteColors!
    $scheme: I2pColorScheme!
  ) {
    openI2pSite(host: $host, tab: $tab, colors: $colors, scheme: $scheme) {
      host
      pass
      scripts
    }
  }
`;

/** The page that a site's frame here is on, and its icon: path and query. */
export const I2P_SITE_PAGE_QUERY = gql`
  query I2pSitePage($host: String!, $tab: Int!) {
    i2pSitePage(host: $host, tab: $tab) {
      at
      icon
      transitions
    }
  }
`;

/** Has a site's frame here be shown the page at `at` as it was, if kept. */
export const I2P_SITE_REVISIT_MUTATION = gql`
  mutation RevisitI2pSitePage($host: String!, $tab: Int!, $at: String!) {
    revisitI2pSitePage(host: $host, tab: $tab, at: $at)
  }
`;

/**
 * Tells each time that a site's frame here sets out for a page, and once that
 * page begins to arrive.
 */
export const I2P_SITE_TRANSITIONS_SUBSCRIPTION = gql`
  subscription I2pSiteTransitions($host: String!, $tab: Int!) {
    i2pSiteTransitions(host: $host, tab: $tab) {
      transitions
      arrived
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

/** Whether a site is a favourite, in the address book or not. */
export const I2P_SITE_FAVORITE_QUERY = gql`
  query I2pSiteFavorite($host: String!) {
    i2pSiteFavorite(host: $host)
  }
`;

export const I2P_SITE_FAVORITE_MUTATION = gql`
  mutation SetI2pSiteFavorite($name: String!, $favorite: Boolean!) {
    setI2pSiteFavorite(name: $name, favorite: $favorite)
  }
`;

export const I2P_SITE_SCRIPTS_CHOICE_QUERY = gql`
  query I2pSiteScriptsChoice($host: String!) {
    i2pSiteScriptsChoice(host: $host)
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
