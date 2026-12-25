// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

// The folders an operator names, judged when they are set. One that is
// already saved keeps the meaning it has: it is not asked about again, so a
// share that is away holds up no other setting.

use std::io;

use weaver_server_disk::store::{Cause, Disk, DiskError, Location, LocationRefused};

// Why a folder an operator named is not taken.
#[derive(Debug, thiserror::Error)]
pub enum FolderRefused {
    #[error("{text} names no folder on a share: {why}")]
    Named { text: String, why: LocationRefused },
    #[error("{0} is on a share, and this folder has to be on this machine")]
    OnAShare(Location),
    #[error("{at} cannot be used: {why}")]
    Unusable { at: Location, why: DiskError },
}

fn named(text: &str) -> Result<Location, FolderRefused> {
    Location::parse(text).map_err(|why| FolderRefused::Named {
        text: text.to_owned(),
        why,
    })
}

// `text` as a folder jobs work in or are delivered to, which may be on a
// share, in place of the one `saved`. A share has to answer now; the folder
// on it need not be there yet. One on this machine is asked nothing.
pub async fn take_job_folder(text: &str, saved: Option<&str>) -> Result<(), FolderRefused> {
    if saved == Some(text) {
        return Ok(());
    }
    let at = named(text)?;
    if at.share_key().is_none() {
        return Ok(());
    }
    let why = match Disk::local().stat(at.clone()).await {
        Ok(found) if found.is_folder() => return Ok(()),
        Ok(_) => io::Error::from(io::ErrorKind::NotADirectory).into(),
        Err(error) if error.cause() == Cause::NotFound => return Ok(()),
        Err(error) => error,
    };
    Err(FolderRefused::Unusable { at, why })
}

// `text` as any other folder, which has to be on this machine, in place of
// the one `saved`.
pub fn take_folder_here(text: &str, saved: Option<&str>) -> Result<(), FolderRefused> {
    if saved == Some(text) {
        return Ok(());
    }
    let at = named(text)?;
    match at.share_key() {
        None => Ok(()),
        Some(_) => Err(FolderRefused::OnAShare(at)),
    }
}

#[cfg(test)]
mod tests {
    use weaver_server_disk::store::test_shares::TestShare;

    use super::*;

    #[tokio::test]
    async fn a_job_folder_may_be_here_or_on_a_share_that_answers() {
        let share = TestShare::installed(1 << 20);
        let root = share.root().to_string();
        Disk::local()
            .run({
                let at = share.root().join("a.bin");
                move |disk| disk.write_blocking(&at, b"x")
            })
            .await
            .unwrap();
        for text in ["/srv/complete", "complete", &root, &format!("{root}/new")] {
            take_job_folder(text, None).await.unwrap();
        }
        assert!(matches!(
            take_job_folder("/smb/nas", None).await,
            Err(FolderRefused::Named {
                text: _,
                why: LocationRefused::ShareMissing
            })
        ));
        // A file, and a share nobody set up.
        for (text, cause) in [
            (
                format!("{root}/a.bin"),
                Cause::Other(io::ErrorKind::NotADirectory),
            ),
            ("/smb/other/Media".to_owned(), Cause::Unsupported),
        ] {
            match take_job_folder(&text, None).await {
                Err(FolderRefused::Unusable { at, why }) => {
                    assert_eq!((at.to_string(), why.cause()), (text, cause));
                }
                answer => panic!("{text}: {answer:?}"),
            }
        }
        // Nothing is asked of a share about the folder already saved.
        take_job_folder("/smb/other/Media", Some("/smb/other/Media"))
            .await
            .unwrap();
    }

    #[test]
    fn every_other_folder_is_here() {
        for text in ["/srv/watch", "watch", "/smbs/nas/Media"] {
            take_folder_here(text, None).unwrap();
        }
        assert!(matches!(
            take_folder_here("/smb/nas/Media/watch", None),
            Err(FolderRefused::OnAShare(_))
        ));
        assert!(matches!(
            take_folder_here("/smb/nas/Media/../watch", None),
            Err(FolderRefused::Named { text: _, why: _ })
        ));
        take_folder_here("/smb/watch", Some("/smb/watch")).unwrap();
    }
}
