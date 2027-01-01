// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

pub const DEFAULT_SMB_PORT: u16 = 445;

// One saved SMB share.
#[derive(Clone, PartialEq, Eq)]
pub struct ShareConfig {
    pub id: u32,
    pub name: String,
    pub host: String,
    pub port: u16,
    pub share: String,
    pub username: String,
    // Empty for a local account on the server.
    pub domain: String,
    pub password: Option<String>,
    // Refuse a connection the server does not encrypt.
    pub require_encryption: bool,
    // Read every file sent to the share back and compare it before its local
    // copy goes; otherwise only its size is compared.
    pub verify_uploads: bool,
}

impl Default for ShareConfig {
    fn default() -> Self {
        Self {
            id: 0,
            name: String::new(),
            host: String::new(),
            port: DEFAULT_SMB_PORT,
            share: String::new(),
            username: String::new(),
            domain: String::new(),
            password: None,
            require_encryption: false,
            verify_uploads: true,
        }
    }
}

// Never prints the password, only whether there is one.
impl std::fmt::Debug for ShareConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            id,
            name,
            host,
            port,
            share,
            username,
            domain,
            password,
            require_encryption,
            verify_uploads,
        } = self;
        f.debug_struct("ShareConfig")
            .field("id", id)
            .field("name", name)
            .field("host", host)
            .field("port", port)
            .field("share", share)
            .field("username", username)
            .field("domain", domain)
            .field("password", &password.as_ref().map(|_| "[REDACTED]"))
            .field("require_encryption", require_encryption)
            .field("verify_uploads", verify_uploads)
            .finish()
    }
}

// Why a share cannot be saved.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ShareInvalid {
    NameEmpty,
    NameTaken,
    HostEmpty,
    HostHasScheme,
    HostHasPath,
    HostHasWhitespace,
    PortZero,
    ShareEmpty,
    ShareHasSeparator,
    UsernameEmpty,
}

impl std::fmt::Display for ShareInvalid {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NameEmpty => "the share needs a name",
            Self::NameTaken => "another share already has this name",
            Self::HostEmpty => "the share needs a host",
            Self::HostHasScheme => "the host must not contain a scheme",
            Self::HostHasPath => "the host must not contain a path",
            Self::HostHasWhitespace => "the host must not contain spaces or control characters",
            Self::PortZero => "the port must not be 0",
            Self::ShareEmpty => "the name of the share on the server is missing",
            Self::ShareHasSeparator => {
                "the name of the share on the server must not contain / or \\"
            }
            Self::UsernameEmpty => "the share needs a user name",
        })
    }
}

impl std::error::Error for ShareInvalid {}

impl ShareConfig {
    // Everything the share says of itself. Whether its name is free is the
    // store's to answer, in the transaction that saves it.
    pub fn validate(&self) -> Result<(), ShareInvalid> {
        if self.name.trim().is_empty() {
            return Err(ShareInvalid::NameEmpty);
        }
        validate_host(&self.host)?;
        if self.port == 0 {
            return Err(ShareInvalid::PortZero);
        }
        if self.share.trim().is_empty() {
            return Err(ShareInvalid::ShareEmpty);
        }
        if self.share.contains(['/', '\\']) {
            return Err(ShareInvalid::ShareHasSeparator);
        }
        if self.username.trim().is_empty() {
            return Err(ShareInvalid::UsernameEmpty);
        }
        Ok(())
    }
}

pub fn validate_host(host: &str) -> Result<(), ShareInvalid> {
    if host.trim().is_empty() {
        return Err(ShareInvalid::HostEmpty);
    }
    if host.contains("://") {
        return Err(ShareInvalid::HostHasScheme);
    }
    if host.contains(['/', '\\']) {
        return Err(ShareInvalid::HostHasPath);
    }
    if host.contains(|c: char| c.is_whitespace() || c.is_control()) {
        return Err(ShareInvalid::HostHasWhitespace);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn share() -> ShareConfig {
        ShareConfig {
            id: 1,
            name: "Media".into(),
            host: "nas.example".into(),
            share: "media".into(),
            username: "olaf".into(),
            password: Some("very-private".into()),
            ..ShareConfig::default()
        }
    }

    fn refused(change: impl FnOnce(&mut ShareConfig)) -> ShareInvalid {
        let mut share = share();
        change(&mut share);
        share.validate().expect_err("the share is refused")
    }

    #[test]
    fn a_whole_share_is_taken_on_the_default_port() {
        let share = share();
        assert_eq!(share.port, 445);
        assert_eq!(share.validate(), Ok(()));
        for host in ["192.0.2.4", "2001:db8::4", "nas"] {
            let share = ShareConfig {
                host: host.into(),
                ..share.clone()
            };
            assert_eq!(share.validate(), Ok(()), "{host}");
        }
    }

    #[test]
    fn a_share_without_a_name_is_refused() {
        assert_eq!(refused(|s| s.name = " ".into()), ShareInvalid::NameEmpty);
    }

    #[test]
    fn a_share_without_a_host_is_refused() {
        assert_eq!(refused(|s| s.host.clear()), ShareInvalid::HostEmpty);
    }

    #[test]
    fn a_host_with_a_scheme_is_refused() {
        assert_eq!(
            refused(|s| s.host = "smb://nas.example".into()),
            ShareInvalid::HostHasScheme
        );
    }

    #[test]
    fn a_host_with_a_path_is_refused() {
        for host in ["nas.example/media", "\\\\nas"] {
            assert_eq!(
                refused(|s| s.host = host.into()),
                ShareInvalid::HostHasPath,
                "{host}"
            );
        }
    }

    #[test]
    fn a_host_with_whitespace_is_refused() {
        for host in ["nas example", "nas.example\n", "nas\u{0}"] {
            assert_eq!(
                refused(|s| s.host = host.into()),
                ShareInvalid::HostHasWhitespace,
                "{host:?}"
            );
        }
    }

    #[test]
    fn port_zero_is_refused() {
        assert_eq!(refused(|s| s.port = 0), ShareInvalid::PortZero);
    }

    #[test]
    fn a_share_without_its_name_on_the_server_is_refused() {
        assert_eq!(refused(|s| s.share.clear()), ShareInvalid::ShareEmpty);
    }

    #[test]
    fn a_name_on_the_server_with_a_separator_is_refused() {
        for name in ["media/films", "media\\films"] {
            assert_eq!(
                refused(|s| s.share = name.into()),
                ShareInvalid::ShareHasSeparator,
                "{name}"
            );
        }
    }

    #[test]
    fn a_share_without_a_user_name_is_refused() {
        assert_eq!(refused(|s| s.username.clear()), ShareInvalid::UsernameEmpty);
    }

    #[test]
    fn debug_never_prints_the_password() {
        let printed = format!("{:?}", share());
        assert!(!printed.contains("very-private"), "{printed}");
        assert!(printed.contains("[REDACTED]"), "{printed}");
        let without = ShareConfig {
            password: None,
            ..share()
        };
        assert!(!format!("{without:?}").contains("[REDACTED]"));
    }
}
