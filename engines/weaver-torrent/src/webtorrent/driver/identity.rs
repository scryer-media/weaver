// SPDX-License-Identifier: GPL-3.0-or-later
//! One key across both directions and both hashes of a torrent on this route.
use parking_lot::Mutex;
use std::time::SystemTime;
use weaver_webrtc::dtls::Identity;

#[derive(Default)]
pub(super) struct Certificate {
    cached: Mutex<Option<Identity>>,
    rotating: tokio::sync::Mutex<()>,
}

impl Certificate {
    // Synchronous offer encoding follows preparation. Clones held by pending
    // offers continue to authenticate their original fingerprint after rotation.
    pub(super) fn prepared(&self) -> Option<Identity> {
        self.cached.lock().clone()
    }

    pub(super) async fn current(&self) -> Option<Identity> {
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .ok()?;
        self.at(now.as_secs() as i64).await
    }

    async fn at(&self, now: i64) -> Option<Identity> {
        let _guard = self.rotating.lock().await;
        if let Some(cert) = self.prepared().filter(|cert| !cert.needs_rotation(now)) {
            return Some(cert);
        }
        let cert = tokio::task::spawn_blocking(move || Identity::generate(now))
            .await
            .ok()?
            .ok()?;
        *self.cached.lock() = Some(cert.clone());
        Some(cert)
    }
}

#[tokio::test]
async fn rotation_preserves_the_outstanding_key_and_publishes_one_replacement() {
    let cache = Certificate::default();
    let start = 1_800_000_000;
    let next = start + 15 * 86_400;
    let old = cache.at(start).await.unwrap();
    let pinned = old.fingerprint();
    assert_eq!(cache.at(next - 1).await.unwrap().fingerprint(), pinned);
    let (a, b) = tokio::join!(cache.at(next), cache.at(next));
    let new = a.unwrap().fingerprint();
    assert_ne!(new, pinned);
    assert_eq!(b.unwrap().fingerprint(), new);
    assert_eq!(cache.prepared().unwrap().fingerprint(), new);
    assert_eq!(old.fingerprint(), pinned);
}
