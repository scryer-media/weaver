// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { gql } from "urql";
export const I2P_SUPPORT_QUERY = gql`
  query I2pSupport {
    i2pRouterStatus {
      supported
    }
  }
`;

export const PROXY_PROFILES_QUERY = gql`
  query ProxyProfiles {
    proxyProfiles {
      id
      name
      kind
      enabled
      host
      port
      dnsServers
      dnsProfileId
      tunnelAddresses
      peerPublicKey
      tunnelPublicKey
      mtu
      keepaliveSeconds
      timeoutSeconds
      hostKeyFingerprint
      natpmp
      forwardedPort
      i2p {
        inboundQuantity
        outboundQuantity
        inboundLength
        outboundLength
        inboundLengthVariance
        outboundLengthVariance
      }
      i2pMode
      hasUsername
      hasPassword
      hasPrivateKey
      hasPassphrase
      hasPresharedKey
    }
  }
`;
export const SAVE_PROXY_MUTATION = gql`
  mutation SaveProxyProfile($id: Int, $input: ProxyProfileInput!) {
    saveProxyProfile(id: $id, input: $input) {
      id
    }
  }
`;
export const DELETE_PROXY_MUTATION = gql`
  mutation DeleteProxyProfile($id: Int!) {
    deleteProxyProfile(id: $id)
  }
`;
export const RESET_PROXY_TRUST_MUTATION = gql`
  mutation ResetProxyHostKey($id: Int!) {
    resetProxyHostKey(id: $id) {
      id
      hostKeyFingerprint
    }
  }
`;
