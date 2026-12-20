// SPDX-License-Identifier: GPL-3.0-or-later
//! Lightweight tracker fixtures exercise the real offer registry without a driver.
use super::*;

pub(crate) trait Fixture: PeerAcceptor {
    fn signal(&self) -> &Signalling;
    fn room(&self) -> Option<usize>;
    fn check_offer(&self, _: Id20) -> anyhow::Result<()> {
        Ok(())
    }
    fn wait(&self) -> BoxFuture<'_, ()> {
        Box::pin(std::future::pending())
    }
    fn offered(&self, _: Id20, _: &Url, _: Remote) -> Option<Description> {
        None
    }
    fn watch(&self, mappings: crate::tracker::ListenPort);
    fn finished(&self, hash: Id20) {
        self.ended(hash);
    }
    fn ended(&self, hash: Id20) {
        self.signal().end(hash, None);
    }
}

impl<T: Fixture> RtcEndpoint for T {
    fn prepare(&self, _: Id20, _: Id20) -> BoxFuture<'_, Result<(), Unavailable>> {
        Box::pin(async { Ok(()) })
    }
    fn permits(&self, _: Id20, _: Id20) -> bool {
        true
    }
    fn capacity(&self) -> Option<usize> {
        self.room()
    }
    fn wait_for_udp(&self) -> BoxFuture<'_, ()> {
        self.wait()
    }
    fn signalling(&self) -> &Signalling {
        self.signal()
    }
    fn trackers(&self) -> TrackerAccess<'_> {
        self.signal().trackers()
    }
    fn metrics(&self) -> Vec<(crate::session_stats::webrtc::WebRtcMetric, u64)> {
        Vec::new()
    }
    fn offers(&self, hash: Id20, tracker: &Url, count: usize) -> anyhow::Result<Vec<LocalOffer>> {
        self.check_offer(hash)?;
        let cert = weaver_webrtc::dtls::Identity::generate(1_800_000_000).unwrap();
        self.signal().offers(hash, tracker, &cert, count)
    }
    fn receive_offer<'a>(
        &'a self,
        hash: Id20,
        tracker: &'a Url,
        offer: Remote,
    ) -> BoxFuture<'a, Option<Description>> {
        Box::pin(async move { self.offered(hash, tracker, offer) })
    }
    fn answered(&self, hash: Id20, tracker: &Url, answer: Remote) -> bool {
        self.signal().take(hash, tracker, answer.id).is_some()
    }
    fn watch_udp(&self, mappings: crate::tracker::ListenPort) {
        self.watch(mappings)
    }
    fn finish(&self, hash: Id20) {
        self.finished(hash)
    }
    fn end(&self, hash: Id20) {
        self.ended(hash)
    }
}
