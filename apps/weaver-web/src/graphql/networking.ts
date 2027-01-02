// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

import { gql } from "urql";

/** Why a leg or an egress reads as it does, as `reasonText` words it. */
const REASON_FIELDS = `code message proxyId member fault { code params message } router { state blockedReason outboundOnly }`;
const QUOTA_FIELDS = `quota { downloadBytes uploadSoftBytes uploadTrickleBps uploadHardBytes period resetTimeMinutesLocal weeklyResetWeekday monthlyResetDay }
  quotaUsage { down { usedBytes remainingBytes state } up { usedBytes remainingBytes state } state periodStartEpochMs periodEndEpochMs timezone { name offsetSeconds } }`;
/** An egress as every page reads it: its limits, its quota settings, and how much of each cap is spent. */
const EGRESS_FIELDS = `id name bindingKind interfaceName sourceAddress addresses enabled downloadBps uploadBps health reasons { ${REASON_FIELDS} }
  ${QUOTA_FIELDS}`;

/** Every egress's caps and how much of them the current period has spent. */
export const EGRESS_QUOTAS_QUERY = gql`
  query EgressQuotas {
    egressInterfaces {
      id name
      ${QUOTA_FIELDS}
    }
  }
`;
/** Every egress's own limits and caps, and what each update of it sends back. */
export const EGRESS_LIMITS_QUERY = gql`
  query EgressLimits {
    egressInterfaces {
      id name bindingKind interfaceName sourceAddress enabled downloadBps uploadBps
      ${QUOTA_FIELDS}
    }
  }
`;
/** The limits over every egress together. */
export const BANDWIDTH_QUERY = gql`
  query Bandwidth {
    networking {
      bandwidth {
        downloadBps
        uploadBps
        split {
          usenetPct
        }
      }
    }
  }
`;
export const SET_BANDWIDTH = gql`
  mutation SetBandwidth($input: BandwidthInput!) {
    setBandwidth(input: $input) {
      downloadBps
      uploadBps
      split {
        usenetPct
      }
    }
  }
`;
export const BANDWIDTH_SPLIT_QUERY = gql`
  query BandwidthSplit {
    networking {
      bandwidthSplit {
        inForce {
          usenetPct
        }
        needsDownloadLimit
        usenetBps
        torrentBps
      }
    }
  }
`;
export const NETWORKING_QUERY = gql`
  query Networking {
    egressInterfaces { ${EGRESS_FIELDS} }
    discoverNetworkInterfaces { name index up addresses }
    platformNetworking { operatingSystem egressBindingKinds sourceAddressHint container bridgeNetworkSuspected notes }
    proxyProfiles { id name kind enabled host port dnsServers }
    proxyPools { id name kind memberIds enabled }
    servers { id host connections active routing: route { legs { egressId weight path { kind directFallback rungs { kind proxyId poolId chainIds } } } failover dnsProfileId } }
    rssFeeds { id name enabled routing: route { legs { egressId weight path { kind directFallback rungs { kind proxyId poolId chainIds } } } failover dnsProfileId } }
  }
`;
/** The saved proxies, as the first-run setup lists them. */
export const FIRST_RUN_CONNECTIONS_QUERY = gql`
  query FirstRunConnections {
    proxyProfiles {
      id
      name
      kind
      i2pMode
      enabled
    }
  }
`;
/** The saved proxies and what could be routed through them, which decide whether the setup asks for routes. */
export const FIRST_RUN_ROUTING_QUERY = gql`
  query FirstRunRouting {
    networkFlow {
      consumers {
        kind
      }
    }
    proxyProfiles {
      id
      name
      kind
      i2pMode
      enabled
    }
  }
`;
/** The routes the first-run setup offers a saved proxy for. */
export const FIRST_RUN_ROUTES_QUERY = gql`
  query FirstRunRoutes {
    networkFlow {
      consumers {
        key
        id
        name
        kind
        cap
        route {
          legs {
            egressId
            weight
            path {
              kind
              directFallback
              rungs {
                kind
                proxyId
                poolId
                chainIds
              }
            }
          }
          failover
          dnsProfileId
        }
      }
    }
    proxyProfiles {
      id
      name
      kind
      i2pMode
      enabled
      dnsServers
    }
    proxyPools {
      id
      kind
      memberIds
    }
  }
`;
/** What a route drafted for a test is made of: the egresses, proxies and pools it may use, as the route editor reads them. */
export const DRAFT_ROUTE_QUERY = gql`
  query DraftRoute {
    egressInterfaces {
      id
      name
      enabled
    }
    proxyProfiles {
      id
      name
      kind
      enabled
      dnsServers
    }
    proxyPools {
      id
      name
      kind
      memberIds
      enabled
    }
  }
`;
const FLOW_FIELDS = `sampledAt consumers { key id name kind cap route { legs { egressId weight path { kind directFallback rungs { kind proxyId poolId chainIds } } } failover dnsProfileId } } proxies { id name kind enabled host port dnsServers } proxyPools { id name kind memberIds enabled } egresses { ${EGRESS_FIELDS} } legs { consumer consumerKind position egressId weight target open opening state reasons { ${REASON_FIELDS} } pinnedAddress sourceAddress publicAddress bytesPerSecond selectedRung selectedProxyId rungStates failingHops { rung proxyId reason code params } path { kind directFallback rungs { kind proxyId poolId chainIds } } }
  pools { poolId egressId pinnedMember members { id state open opening warmed blocked connectMs bytesPerSecond liveBytesPerSecond samples failures } }`;
export const NETWORK_FLOW_QUERY = gql`query NetworkFlow { networkFlow { ${FLOW_FIELDS} } }`;
export const NETWORK_FLOW_SUBSCRIPTION = gql`subscription NetworkFlowUpdates { networkFlow { ${FLOW_FIELDS} } }`;
export const CREATE_EGRESS = gql`
  mutation CreateEgress($input: EgressInterfaceInput!) {
    createEgressInterface(input: $input) {
      id
    }
  }
`;
export const UPDATE_EGRESS = gql`
  mutation UpdateEgress($id: Int!, $input: EgressInterfaceInput!) {
    updateEgressInterface(id: $id, input: $input) {
      id
    }
  }
`;
export const DELETE_EGRESS = gql`
  mutation DeleteEgress($id: Int!) {
    deleteEgressInterface(id: $id)
  }
`;
export const SET_EGRESS_QUOTA = gql`
  mutation SetEgressQuota($id: Int!, $input: EgressQuotaInput!) {
    setEgressQuota(id: $id, input: $input) {
      id
    }
  }
`;
export const RESET_EGRESS_USAGE = gql`
  mutation ResetEgressUsage($id: Int!) {
    resetEgressDownloadQuotaUsage(id: $id) {
      id
    }
  }
`;
export const CREATE_POOL = gql`
  mutation CreatePool($input: ProxyPoolInput!) {
    createProxyPool(input: $input) {
      id
    }
  }
`;
export const UPDATE_POOL = gql`
  mutation UpdatePool($id: Int!, $input: ProxyPoolInput!) {
    updateProxyPool(id: $id, input: $input) {
      id
    }
  }
`;
export const DELETE_POOL = gql`
  mutation DeletePool($id: Int!) {
    deleteProxyPool(id: $id)
  }
`;
export const SAVE_ROUTE = gql`
  mutation SaveNetworkRoute(
    $kind: NetworkConsumerKind!
    $id: Int!
    $input: RouteInput!
  ) {
    saveNetworkRoute(kind: $kind, id: $id, input: $input) {
      consumer
    }
  }
`;
/** Asks once, through one running leg, which address the internet sees it at. */
export const LEG_PUBLIC_ADDRESS = gql`
  mutation LegPublicAddress($consumer: String!, $position: Int!) {
    legPublicAddress(consumer: $consumer, position: $position) {
      address
      proxyId
    }
  }
`;
/** Every path through a drafted route, with a proxy or a pool on top. Nothing is saved. */
export const TEST_VIA = gql`
  mutation TestVia(
    $route: RouteInput!
    $subject: TestSubjectInput
    $target: TestTargetInput
    $torrent: Boolean
  ) {
    testVia(
      route: $route
      subject: $subject
      target: $target
      torrent: $torrent
    ) {
      leg
      egressId
      carrierIds
      proxyId
      poolId
      success
      code
      message
      params
      failingProxyId
      sourceAddress
      connectMillis
      resolution {
        host
        resolvedBy
        proxyId
        dnsServers
        wire
        answeredBy
        trust
        addresses
        cached
        connectedAddress
        error {
          code
          detail
        }
      }
      p2p {
        rungs {
          step
          outcome
          message
        }
        mappedPort
        exposure {
          resolvedBy
          address
          announcedPort
          inbound
          udpTrackers
          dht
          utp
        }
      }
    }
  }
`;
const PATH_FIELDS =
  "kind directFallback rungs { kind proxyId poolId chainIds }";
/** A speed test run as every speed test screen reads it: the route it took and what it measured. */
const SPEED_TEST_RUN_FIELDS = `id consumer consumerKind consumerName kind status phase drainingArticles startedAt finishedAt failure { code message params }
  request { bandwidth { providerId server customUrl uploadMib } usenet { sabSize nzbUrl nzbFilename nzbRunId connections maxDurationSeconds } torrent { maxDurationSeconds } }
  tested { legs { position egressId weight down downReasons { ${REASON_FIELDS} } target path { ${PATH_FIELDS} } } failover
    overrides { downLegs downRungs { leg rung } downProxies downEgresses } names { kind id name } }
  result { bytes elapsedMs averageBps peakBps
    legs { position bytes averageBps peakBps connections sourceAddresses }
    connections { leg connectMs path { egressId rung poolId memberId proxyIds } sourceAddress bytes bytesPerSecond error }
    usenet { articlesRequested delivered missing failed declaredBytes decodedBytes pipelining tls tlsCipherSuite }
    bandwidth { providerId server url connections }
    upload { http { outcome provider url bytes elapsedMs bps failure { code message params } } peers { outcome bytes elapsedMs bps error } }
    samples { atMs leg bytes decodedBytes } }`;
export const SPEED_TEST_QUERY = gql`query SpeedTest { bandwidthProviders { id name host needsServer } speedTestRuns { ${SPEED_TEST_RUN_FIELDS} } }`;
export const SPEED_TEST_RUN_QUERY = gql`query SpeedTestRun($id:Int!) { speedTestRun(id:$id) { ${SPEED_TEST_RUN_FIELDS} } }`;
export const BANDWIDTH_PROVIDER_SERVERS_QUERY = gql`
  query BandwidthProviderServers(
    $providerId: String!
    $kind: NetworkConsumerKind!
    $id: Int!
  ) {
    bandwidthProviderServers(providerId: $providerId, kind: $kind, id: $id) {
      id
      name
      location
      host
    }
  }
`;
export const START_SPEED_TEST = gql`mutation StartSpeedTest($input:SpeedTestInput!) { startSpeedTest(input:$input) { ${SPEED_TEST_RUN_FIELDS} } }`;
export const CANCEL_SPEED_TEST = gql`
  mutation CancelSpeedTest($id: Int!) {
    cancelSpeedTest(id: $id)
  }
`;
