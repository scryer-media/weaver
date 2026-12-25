// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::collections::HashMap;

use super::model::PathOverride;
use crate::proxies::weighted::AllocationError;
use crate::proxies::{LegDown, LegPath, ProxyPool, Route, RouteLeg, Rung};

// Why a run's overrides do not apply to its route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverrideFault {
    NoLeg {
        leg: usize,
        legs: usize,
    },
    DirectLeg {
        leg: usize,
        rung: usize,
    },
    NoRung {
        leg: usize,
        rung: usize,
        rungs: usize,
    },
}

impl std::fmt::Display for OverrideFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoLeg { leg, legs } => {
                write!(f, "leg {leg} does not exist; the route has {legs} legs")
            }
            Self::DirectLeg { leg, rung } => {
                write!(f, "leg {leg} is direct and has no rung {rung}")
            }
            Self::NoRung { leg, rung, rungs } => {
                write!(f, "leg {leg} has no rung {rung}; it has {rungs} rungs")
            }
        }
    }
}

impl std::error::Error for OverrideFault {}

// One leg of the route as a run tests it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TestedLeg {
    Up {
        // The leg with its downed rungs removed.
        leg: RouteLeg,
        // For each rung the trimmed ladder dials, its position in the leg as
        // the route has it; the direct fallback, when kept, is last.
        rung_map: Vec<usize>,
    },
    Down {
        reason: LegDown,
    },
}

impl TestedLeg {
    pub fn is_up(&self) -> bool {
        matches!(self, Self::Up { .. })
    }
}

// The route a run tests: every leg of the original, each either up with its
// trimmed path or down with its reason.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TestedRoute {
    pub original: Route,
    pub legs: Vec<TestedLeg>,
}

impl PathOverride {
    // Derive the tested route. Positions that do not exist in the route are
    // refused with the leg and rung named; nothing is normalised silently.
    pub fn apply(
        &self,
        route: &Route,
        pools: &HashMap<u32, ProxyPool>,
    ) -> Result<TestedRoute, OverrideFault> {
        let no_leg = |leg| OverrideFault::NoLeg {
            leg,
            legs: route.legs.len(),
        };
        for &position in &self.down_legs {
            if position >= route.legs.len() {
                return Err(no_leg(position));
            }
        }
        for &(position, rung) in &self.down_rungs {
            let leg = route.legs.get(position).ok_or_else(|| no_leg(position))?;
            match &leg.path {
                LegPath::Direct => {
                    return Err(OverrideFault::DirectLeg {
                        leg: position,
                        rung,
                    });
                }
                LegPath::Ladder { rungs, .. } if rung >= rungs.len() => {
                    return Err(OverrideFault::NoRung {
                        leg: position,
                        rung,
                        rungs: rungs.len(),
                    });
                }
                LegPath::Ladder { .. } => {}
            }
        }
        let legs = route
            .legs
            .iter()
            .enumerate()
            .map(|(position, leg)| self.tested_leg(position, leg, pools))
            .collect();
        Ok(TestedRoute {
            original: route.clone(),
            legs,
        })
    }

    fn tested_leg(
        &self,
        position: usize,
        leg: &RouteLeg,
        pools: &HashMap<u32, ProxyPool>,
    ) -> TestedLeg {
        if self.down_legs.contains(&position) {
            return TestedLeg::Down {
                reason: LegDown::TakenDown,
            };
        }
        if self.down_egresses.contains(&leg.egress_id) {
            return TestedLeg::Down {
                reason: LegDown::EgressTakenDown(leg.egress_id),
            };
        }
        let (rungs, direct_fallback) = match &leg.path {
            LegPath::Direct => {
                return TestedLeg::Up {
                    leg: leg.clone(),
                    rung_map: Vec::new(),
                };
            }
            LegPath::Ladder {
                rungs,
                direct_fallback,
            } => (rungs, *direct_fallback),
        };
        let mut kept = Vec::new();
        let mut rung_map = Vec::new();
        for (index, rung) in rungs.iter().enumerate() {
            if self.rung_is_down(position, index, rung, pools) {
                continue;
            }
            kept.push(rung.clone());
            rung_map.push(index);
        }
        if kept.is_empty() {
            if !direct_fallback {
                return TestedLeg::Down {
                    reason: LegDown::RungsTakenDown,
                };
            }
            return TestedLeg::Up {
                leg: RouteLeg {
                    path: LegPath::Direct,
                    ..leg.clone()
                },
                rung_map: Vec::new(),
            };
        }
        if direct_fallback {
            rung_map.push(rungs.len());
        }
        TestedLeg::Up {
            leg: RouteLeg {
                path: LegPath::Ladder {
                    rungs: kept,
                    direct_fallback,
                },
                ..leg.clone()
            },
            rung_map,
        }
    }

    fn rung_is_down(
        &self,
        position: usize,
        index: usize,
        rung: &Rung,
        pools: &HashMap<u32, ProxyPool>,
    ) -> bool {
        if self.down_rungs.contains(&(position, index)) {
            return true;
        }
        match rung {
            Rung::Proxy { id } => self.down_proxies.contains(id),
            Rung::Chain { ids } => ids.iter().any(|id| self.down_proxies.contains(id)),
            // A pool keeps the members still up; with none left it is down.
            Rung::Pool { id } => pools.get(id).is_some_and(|pool| {
                !pool.member_ids.is_empty()
                    && pool
                        .member_ids
                        .iter()
                        .all(|member| self.down_proxies.contains(member))
            }),
        }
    }
}

impl TestedRoute {
    pub fn healthy(&self) -> Vec<bool> {
        self.legs.iter().map(TestedLeg::is_up).collect()
    }

    pub fn any_up(&self) -> bool {
        self.legs.iter().any(TestedLeg::is_up)
    }

    // The route the draft is built from. Weights are kept as they are, so
    // the healthy mask and `Route::targets` give exactly the split the live
    // runtime would under the route's failover. A down leg is never dialed;
    // it drafts as a direct leg so nothing it referenced has to be built.
    pub fn drafted(&self) -> Route {
        Route {
            legs: self
                .original
                .legs
                .iter()
                .zip(&self.legs)
                .map(|(original, tested)| match tested {
                    TestedLeg::Up { leg, .. } => leg.clone(),
                    TestedLeg::Down { .. } => RouteLeg {
                        path: LegPath::Direct,
                        ..original.clone()
                    },
                })
                .collect(),
            failover: self.original.failover,
        }
    }

    // Connections per leg, as the live runtime would split `connections`
    // with these legs down.
    pub fn connection_targets(&self, connections: u16) -> Result<Vec<u16>, AllocationError> {
        self.original.targets(connections, &self.healthy())
    }

    pub fn weights(&self) -> Vec<u8> {
        self.original.legs.iter().map(|leg| leg.weight).collect()
    }
}
