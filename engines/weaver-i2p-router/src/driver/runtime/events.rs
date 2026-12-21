// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

//! Event selection for one generation. Retain pending binds across turns.
use super::*;

pub(super) struct Inputs {
    pub requests: Requests,
    pub status: watch::Sender<Diagnostics>,
    pub caps: watch::Receiver<Capabilities>,
    pub stop: watch::Receiver<bool>,
    pub changes: tokio::sync::mpsc::Receiver<Update>,
    pub hubs: Hubs,
    pub stopping: bool,
    pub rebinding: Option<crate::BoxFuture<'static, Arc<dyn crate::Listener>>>,
}

impl Active<'_> {
    /// A failed arrival keeps the listener and changes nothing: the next
    /// one is accepted at once. A transient failure keeps the listener and
    /// pauses accepting, as does a route that is full. A final one, or any
    /// other route cause, drops the listener; true when another must be
    /// bound.
    pub(super) fn accept_failed(&mut self, error: crate::AcceptError, now: Instant) -> bool {
        use crate::{AcceptError, RouteFault};
        match error {
            AcceptError::Again(_) => false,
            AcceptError::Transient(_)
            | AcceptError::Route(RouteFault::Ledger | RouteFault::Capacity) => {
                self.tcp.accept_failed(now);
                false
            }
            AcceptError::Final(_)
            | AcceptError::Route(
                RouteFault::Down
                | RouteFault::Refused
                | RouteFault::NoPath
                | RouteFault::Egress
                | RouteFault::Proxy
                | RouteFault::ProxyRefused
                | RouteFault::PeerRefused
                | RouteFault::PeerUnreachable
                | RouteFault::TimedOut
                | RouteFault::InUse
                | RouteFault::Inbound
                | RouteFault::Unbound,
            ) => {
                self.listener = None;
                true
            }
        }
    }

    pub(super) async fn idle_request<E: Env + Clone + Sync>(
        &mut self,
        env: &mut E,
        input: &mut Inputs,
        save: &mut Option<recovery::Save>,
    ) -> Result<Option<Address>> {
        loop {
            let deadline = self.run.idle_save_deadline(&self.directory)?;
            tokio::select! {
                _=wait(env.now(), deadline), if deadline.is_some() => {
                    self.timer_woke();
                    *save = self.run.start_save(&mut self.directory, env).unwrap_or_default();
                }
                _=input.caps.changed()=>check(&self.caps, self.generation)?,
                Some(update)=input.changes.recv()=>self.apply_limits(update, env.now(), None, &input.status),
                _=input.stop.changed()=>return Ok(None),
                _=async {save.as_mut().unwrap().finish(&mut self.run, &mut self.directory).await},if save.is_some()=>*save=None,
                open=input.requests.next(env.clone())=>match open {
                    Ok(addr)=>return Ok(Some(addr)),
                    Err(address::Error::Down)=>return Err(Error::Route),
                    // One refused open leaves the others queued.
                    Err(address::Error::Closed | address::Error::Settings | address::Error::Busy | address::Error::Sessions | address::Error::Records | address::Error::Unreachable | address::Error::Open(_) | address::Error::Listener(_) | address::Error::Random | address::Error::Name(_))=>{}
                },
            }
        }
    }

    pub(super) async fn next_event<E: Env + Clone + Sync>(
        &mut self,
        env: &mut E,
        input: &mut Inputs,
        state: &mut StateLoop,
        save: &mut Option<recovery::Save>,
        retry: Option<Instant>,
    ) -> Result<()> {
        let stopping = input.stopping;
        let now = env.now();
        let mut deadline = self.maintenance_deadline(save.is_none() && !stopping);
        if !stopping {
            deadline = deadline
                .into_iter()
                .chain(state.path_deadline(self.known(), now))
                .chain(state.bind_at.into_iter().flatten())
                .chain(
                    input
                        .hubs
                        .iter()
                        .flatten()
                        .filter_map(network::Network::deadline),
                )
                .min();
        }
        if !stopping {
            deadline = state.timer(deadline);
        }
        let deadline = deadline.into_iter().chain(retry).min();
        let [v4, v6] = &mut input.hubs;
        let listener = self.listener.clone();
        let accept_at = listener.as_ref().map(|_| self.tcp.next_accept(now));
        tokio::select! {
            bound=async { input.rebinding.as_mut().unwrap().await },if input.rebinding.is_some() && !stopping=>{
                input.rebinding = None;
                self.listener = Some(bound);
            }
            Some(update)=input.changes.recv(),if !stopping=>self.apply_limits(update, env.now(), Some(state), &input.status),
            Some((family,net))=state.opening.next(),if !state.opening.is_empty() && !stopping=>{
                let i=usize::from(family==Family::V6);
                if net.is_none(){state.bind_at[i]=Some(env.now()+Duration::from_secs(5));}
                input.hubs[i]=net;
            }
            Some(loaded)=state.loads.next(),if !state.loads.is_empty() && !stopping=>{
                if let Some((slot,record))=loaded{self.directory.loaded(slot,record);}
            }
            result = async {state.publication.as_mut().unwrap().await}, if state.publication.is_some() && !stopping => {
                state.publication = None;
                state.signed = result.ok();
            }
            _=async {save.as_mut().unwrap().finish(&mut self.run, &mut self.directory).await},if save.is_some()=>*save=None,
            _=input.caps.changed()=>{check(&self.caps,self.generation)?;}
            _=input.stop.changed(),if !stopping=>{
                input.stopping = true;
                state.owners.clear();
                self.retry.at=None;
                self.begin_stop(env);
                for net in input.hubs.iter_mut().flatten() {
                    // A hub whose route or socket is gone has no peer to tell.
                    let _ = net.hub.shutdown(env).await;
                }
            }
            result=async{
                if accept_at.is_some_and(|at| at > now) {wait(now, accept_at).await;}
                let result = listener.unwrap().accept().await;
                // A failed arrival is retried at once, after a yield.
                if matches!(result, Err(crate::AcceptError::Again(_))) {tokio::task::yield_now().await;}
                result
            },if self.listener.is_some()&&!stopping&&state.links.inbound<self.tcp.opening_limit=>{
                match result {
                    Ok((stream,addr))=>{
                        self.tcp.accept_succeeded();
                        state.links.accept(self.tcp.clone(),stream,addr,env.clone())
                    }
                    Err(error)=>if self.accept_failed(error, env.now()) {
                        input.rebinding = Some(rebind_listener(self.tcp.clone(), tokio::time::sleep));
                    }
                }
            }
            open=input.requests.next(env.clone()),if !stopping=>match open {
                Ok(addr)=>state.owners.open(addr,env.now(),&mut self.progress.addresses),
                Err(address::Error::Down)=>return Err(Error::Route),
                // One refused open leaves the others queued.
                Err(address::Error::Closed | address::Error::Settings | address::Error::Busy | address::Error::Sessions | address::Error::Records | address::Error::Unreachable | address::Error::Open(_) | address::Error::Listener(_) | address::Error::Random | address::Error::Name(_))=>{}
            },
            _=poll_fn(|cx|state.owners.poll(cx)),if !stopping && !state.parked(self.known())=>{}
            Some(event)=state.links.jobs.next(),if !state.links.jobs.is_empty()=>state.event(self,env,event).await?,
            event=network::next(v4,env.clone())=>network::Network::handle(v4,self,state,env,event).await,
            event=network::next(v6,env.clone())=>network::Network::handle(v6,self,state,env,event).await,
            _=wait(now,deadline)=>{
                state.last_timer = Some(env.now());
                self.timer_woke();
            }
        }
        Ok(())
    }
}
