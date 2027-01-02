// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { gql } from "urql";

/** The providers an account can be linked with, for the link form and the picker's filters. */
export const VPN_PROVIDERS_QUERY = gql`
  query VpnProviders {
    vpnProviders {
      id
      name
      signIn
      tunnelSource
      filters
    }
  }
`;

/** The linked accounts, as the Provider accounts section lists them. */
export const VPN_ACCOUNTS_QUERY = gql`
  query VpnProviderAccounts {
    vpnProviderAccounts {
      id
      provider
      label
      state
      lastRefreshedAtEpochMs
    }
  }
`;

/** The linked accounts, for the proxy editor's "From a linked account" choice. */
export const VPN_LINKED_ACCOUNTS_QUERY = gql`
  query VpnLinkedAccounts {
    vpnProviderAccounts {
      id
      label
      provider
    }
  }
`;

/** The linked accounts and the proxies made from their servers, for the proxy list. */
export const VPN_PROXY_ORIGINS_QUERY = gql`
  query VpnProxyOrigins {
    vpnProviderAccounts {
      id
      label
    }
    vpnProxyLinks {
      proxyId
      accountId
      serverName
      listed
    }
  }
`;

export const VPN_SERVER_COUNTRIES_QUERY = gql`
  query VpnServerCountries($accountId: Int!) {
    vpnServerCountries(accountId: $accountId) {
      name
      servers
    }
  }
`;

export const VPN_SERVER_VALUES_QUERY = gql`
  query VpnServerAttributeValues(
    $accountId: Int!
    $attribute: VpnServerAttribute!
    $country: String
  ) {
    vpnServerAttributeValues(
      accountId: $accountId
      attribute: $attribute
      country: $country
    ) {
      value
      servers
    }
  }
`;

export const VPN_SERVERS_QUERY = gql`
  query VpnProviderServers(
    $accountId: Int!
    $filter: VpnServerFilterInput
    $limit: Int
    $offset: Int
  ) {
    vpnProviderServers(
      accountId: $accountId
      filter: $filter
      limit: $limit
      offset: $offset
    ) {
      total
      items {
        endpoint
        name
        country
        city
        portForward
        free
        secureCore
        tor
        stream
        owned
        dedicated
      }
    }
  }
`;

const SIGN_IN_RESULT = `
  status
  account {
    id
  }
  verificationUrl
  verificationToken
  verificationOptions {
    method
    kind
  }
`;

export const LINK_VPN_ACCOUNT_MUTATION = gql`
  mutation LinkVpnProviderAccount($input: LinkVpnProviderAccountInput!) {
    linkVpnProviderAccount(input: $input) {
      ${SIGN_IN_RESULT}
    }
  }
`;

export const SIGN_IN_VPN_ACCOUNT_MUTATION = gql`
  mutation SignInVpnProviderAccount(
    $accountId: Int!
    $signIn: VpnSignInInput!
  ) {
    signInVpnProviderAccount(accountId: $accountId, signIn: $signIn) {
      ${SIGN_IN_RESULT}
    }
  }
`;

export const REFRESH_VPN_ACCOUNT_MUTATION = gql`
  mutation RefreshVpnProviderAccount($accountId: Int!) {
    refreshVpnProviderAccount(accountId: $accountId) {
      updatedProxyIds
    }
  }
`;

export const UNLINK_VPN_ACCOUNT_MUTATION = gql`
  mutation UnlinkVpnProviderAccount($accountId: Int!) {
    unlinkVpnProviderAccount(accountId: $accountId)
  }
`;

export const CREATE_PROXIES_FROM_VPN_SERVERS_MUTATION = gql`
  mutation CreateProxiesFromVpnServers(
    $accountId: Int!
    $endpoints: [String!]!
  ) {
    createProxiesFromVpnServers(accountId: $accountId, endpoints: $endpoints) {
      id
    }
  }
`;
