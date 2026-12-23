//! Resolve redirect `Location` values with exactly the rules of `platform/Url.roc`.
//!
//! `tests/redirect-urls.txt` holds cases that both this module and `Url.roc` are checked against,
//! which is what keeps the two in step. Change them together.
use crate::roc_platform_abi::*;
use core::mem::ManuallyDrop;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Scheme {
    Http,
    Https,
}
/// `Url.ParseErr`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ParseErr {
    CredentialsNotAllowed,
    EmptyHost,
    InternationalHostUnsupported,
    InvalidCharacter(u8),
    InvalidHost(String),
    InvalidIpv4(String),
    InvalidIpv6(String),
    InvalidPercentEncoding(u64),
    InvalidPort(String),
    MissingAuthority,
    MissingScheme,
    PortOutOfRange(u64),
    UnsupportedScheme(String),
}
use ParseErr::*;

/// A URL without its fragment, which HTTP never sends. `host` keeps IPv6 brackets.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Url {
    pub scheme: Scheme,
    pub host: String,
    pub port: Option<u16>,
    path: String,
    query: Option<String>,
}

impl ParseErr {
    pub(crate) fn to_roc(&self, roc_host: &RocHost) -> HttpErrInvalidRedirectUrl {
        type Payload = HttpErrInvalidRedirectUrlPayload;
        type Tag = HttpErrInvalidRedirectUrlTag;
        let str = |text: &str| ManuallyDrop::new(RocStr::from_str(text, roc_host));
        let (tag, payload) = match self {
            CredentialsNotAllowed => (
                Tag::CredentialsNotAllowed,
                Payload {
                    credentials_not_allowed: [],
                },
            ),
            EmptyHost => (Tag::EmptyHost, Payload { empty_host: [] }),
            InternationalHostUnsupported => (
                Tag::InternationalHostUnsupported,
                Payload {
                    international_host_unsupported: [],
                },
            ),
            InvalidCharacter(byte) => (
                Tag::InvalidCharacter,
                Payload {
                    invalid_character: ManuallyDrop::new(*byte),
                },
            ),
            InvalidHost(host) => (
                Tag::InvalidHost,
                Payload {
                    invalid_host: str(host),
                },
            ),
            InvalidIpv4(host) => (
                Tag::InvalidIpv4,
                Payload {
                    invalid_ipv4: str(host),
                },
            ),
            InvalidIpv6(host) => (
                Tag::InvalidIpv6,
                Payload {
                    invalid_ipv6: str(host),
                },
            ),
            InvalidPercentEncoding(index) => (
                Tag::InvalidPercentEncoding,
                Payload {
                    invalid_percent_encoding: ManuallyDrop::new(*index),
                },
            ),
            InvalidPort(port) => (
                Tag::InvalidPort,
                Payload {
                    invalid_port: str(port),
                },
            ),
            MissingAuthority => (
                Tag::MissingAuthority,
                Payload {
                    missing_authority: [],
                },
            ),
            MissingScheme => (Tag::MissingScheme, Payload { missing_scheme: [] }),
            PortOutOfRange(port) => (
                Tag::PortOutOfRange,
                Payload {
                    port_out_of_range: ManuallyDrop::new(*port),
                },
            ),
            UnsupportedScheme(scheme) => (
                Tag::UnsupportedScheme,
                Payload {
                    unsupported_scheme: str(scheme),
                },
            ),
        };
        HttpErrInvalidRedirectUrl { payload, tag }
    }
}

impl std::fmt::Display for Url {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self.scheme {
            Scheme::Http => "http://",
            Scheme::Https => "https://",
        })?;
        f.write_str(&self.host)?;
        if let Some(port) = self.port {
            write!(f, ":{port}")?;
        }
        f.write_str(&self.path)?;
        if let Some(query) = &self.query {
            write!(f, "?{query}")?;
        }
        Ok(())
    }
}
impl Url {
    pub(crate) fn parse(input: &str) -> Result<Self, ParseErr> {
        let (scheme, rest) = split_scheme(input).ok_or(MissingScheme)?;
        let rest = rest.strip_prefix("//").ok_or(MissingAuthority)?;
        let scheme = match scheme.to_ascii_lowercase().as_str() {
            "http" => Scheme::Http,
            "https" => Scheme::Https,
            other => return Err(UnsupportedScheme(other.into())),
        };
        let (authority, suffix) = rest.split_at(rest.find(['/', '?', '#']).unwrap_or(rest.len()));
        if authority.is_empty() {
            return Err(EmptyHost);
        }
        if authority.contains('@') {
            return Err(CredentialsNotAllowed);
        }
        let (host, port) = parse_authority(authority, scheme)?;
        let (raw_path, query) = split_suffix(suffix);
        let path = component(if raw_path.is_empty() { "/" } else { raw_path }, true)?;
        let query = query.map(|q| component(q, false)).transpose()?;
        check_fragment(suffix)?;
        Ok(Self {
            scheme,
            host,
            port,
            path: normalize(&path),
            query,
        })
    }
    /// The target of a redirect from `self`.
    pub(crate) fn redirect(&self, location: &str) -> Result<Self, ParseErr> {
        if location.starts_with("//") {
            return Self::parse(&format!(
                "{}{location}",
                match self.scheme {
                    Scheme::Http => "http:",
                    Scheme::Https => "https:",
                }
            ));
        }
        // Including a scheme that we reject.
        if split_scheme(location).is_some() {
            return Self::parse(location);
        }
        let (raw_path, query) = split_suffix(location);
        let path = component(raw_path, true)?;
        let query = query.map(|q| component(q, false)).transpose()?;
        check_fragment(location)?;
        let directory = &self.path[..=self.path.rfind('/').unwrap_or(0)];
        Ok(Self {
            scheme: self.scheme,
            host: self.host.clone(),
            port: self.port,
            query: if path.is_empty() {
                query.or_else(|| self.query.clone())
            } else {
                query
            },
            path: if path.is_empty() {
                self.path.clone()
            } else if path.starts_with('/') {
                normalize(&path)
            } else {
                normalize(&format!("{directory}{path}"))
            },
        })
    }
    pub(crate) fn same_origin(&self, other: &Self) -> bool {
        self.scheme == other.scheme && self.host == other.host && self.port == other.port
    }
}
/// The scheme of `reference` and what follows its colon. A colon in the path, the query or the
/// fragment ends no scheme.
fn split_scheme(reference: &str) -> Option<(&str, &str)> {
    reference
        .split_once(':')
        .filter(|(before, _)| !before.contains(['/', '?', '#']))
}
/// The path and query of `suffix`, leaving out its fragment.
fn split_suffix(suffix: &str) -> (&str, Option<&str>) {
    let before = suffix.split_once('#').map_or(suffix, |(before, _)| before);
    before
        .split_once('?')
        .map_or((before, None), |(path, query)| (path, Some(query)))
}
/// A fragment is dropped, but an invalid one still makes the reference invalid.
fn check_fragment(suffix: &str) -> Result<(), ParseErr> {
    suffix
        .split_once('#')
        .map_or(Ok(()), |(_, f)| encode(f, "").map(drop))
}
fn component(raw: &str, path: bool) -> Result<String, ParseErr> {
    encode(raw, if path { "#?" } else { "#" })
}
fn encode(raw: &str, forbidden: &str) -> Result<String, ParseErr> {
    let bytes = raw.as_bytes();
    let mut out = String::with_capacity(raw.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'%' => {
                match bytes.get(index + 1..index + 3) {
                    Some(hex) if hex.iter().all(u8::is_ascii_hexdigit) => {
                        out.push('%');
                        out.extend(hex.iter().map(|b| b.to_ascii_uppercase() as char));
                    }
                    _ => return Err(InvalidPercentEncoding(index as u64)),
                }
                index += 2;
            }
            byte @ 128.. => out += &format!("%{byte:02X}"),
            byte if byte <= b' '
                || matches!(byte, 127 | b'"' | b'<' | b'>' | b'\\')
                || forbidden.as_bytes().contains(&byte) =>
            {
                return Err(InvalidCharacter(byte))
            }
            byte => out.push(byte as char),
        }
        index += 1;
    }
    Ok(out)
}
fn normalize(path: &str) -> String {
    let mut out: Vec<&str> = Vec::new();
    for segment in path.split('/') {
        match segment {
            "" | "." => {}
            ".." => {
                out.pop();
            }
            other => out.push(other),
        }
    }
    let trailing = path.ends_with('/') || path.ends_with("/.") || path.ends_with("/..");
    format!(
        "/{}{}",
        out.join("/"),
        if trailing && !out.is_empty() { "/" } else { "" }
    )
}
fn parse_authority(authority: &str, scheme: Scheme) -> Result<(String, Option<u16>), ParseErr> {
    if let Some(rest) = authority.strip_prefix('[') {
        let (inner, after) = rest
            .split_once(']')
            .ok_or_else(|| InvalidIpv6(authority.into()))?;
        let host = format!("[{}]", ipv6(inner)?);
        let port = match after.strip_prefix(':') {
            Some(port) => parse_port(port, scheme)?,
            None if after.is_empty() => None,
            None => return Err(InvalidIpv6(authority.into())),
        };
        return Ok((host, port));
    }
    let (host, port) = authority
        .rsplit_once(':')
        .map_or((authority, None), |(h, p)| (h, Some(p)));
    let host = parse_host(host)?;
    Ok((
        host,
        port.map(|p| parse_port(p, scheme)).transpose()?.flatten(),
    ))
}
fn decimal(raw: &str) -> Option<u64> {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some(raw.bytes().fold(0u64, |acc, b| {
        acc.saturating_mul(10).saturating_add(u64::from(b - b'0'))
    }))
}
fn parse_port(raw: &str, scheme: Scheme) -> Result<Option<u16>, ParseErr> {
    let value = decimal(raw).ok_or_else(|| InvalidPort(raw.into()))?;
    let port = u16::try_from(value).map_err(|_| PortOutOfRange(value))?;
    Ok((port
        != match scheme {
            Scheme::Http => 80,
            Scheme::Https => 443,
        })
    .then_some(port))
}
fn parse_host(raw: &str) -> Result<String, ParseErr> {
    if raw.is_empty() {
        return Err(EmptyHost);
    }
    if !raw.is_ascii() {
        return Err(InternationalHostUnsupported);
    }
    if raw.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
        let parts: Option<Vec<String>> = raw
            .split('.')
            .map(|p| decimal(p).filter(|v| *v <= 255).map(|v| v.to_string()))
            .collect();
        return parts
            .filter(|p| p.len() == 4)
            .map(|p| p.join("."))
            .ok_or_else(|| InvalidIpv4(raw.into()));
    }
    let valid = raw.len() <= 253
        && raw.split('.').all(|label| {
            let b = label.as_bytes();
            (1..=63).contains(&b.len())
                && b[0].is_ascii_alphanumeric()
                && b[b.len() - 1].is_ascii_alphanumeric()
                && b.iter().all(|b| b.is_ascii_alphanumeric() || *b == b'-')
        });
    if valid {
        Ok(raw.to_ascii_lowercase())
    } else {
        Err(InvalidHost(raw.into()))
    }
}
fn ipv6(raw: &str) -> Result<String, ParseErr> {
    let side = |s: &str| -> Result<Vec<u16>, ParseErr> {
        if s.is_empty() {
            return Ok(vec![]);
        }
        s.split(':')
            .map(|g| {
                if g.is_empty() || g.len() > 4 || !g.bytes().all(|b| b.is_ascii_hexdigit()) {
                    Err(InvalidIpv6(g.into()))
                } else {
                    Ok(u16::from_str_radix(g, 16).unwrap())
                }
            })
            .collect()
    };
    let pieces: Vec<&str> = raw.split("::").collect();
    let groups = match pieces[..] {
        [all] => side(all)?,
        [left, right] => {
            let (mut left, right) = (side(left)?, side(right)?);
            if left.len() + right.len() >= 8 {
                return Err(InvalidIpv6(raw.into()));
            }
            left.resize(8 - right.len(), 0);
            left.extend(right);
            left
        }
        _ => return Err(InvalidIpv6(raw.into())),
    };
    if groups.len() != 8 {
        return Err(InvalidIpv6(raw.into()));
    }
    Ok(groups
        .iter()
        .map(|g| format!("{g:x}"))
        .collect::<Vec<_>>()
        .join(":"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `tests/redirect-urls.roc` checks the same file against `Url.roc`.
    #[test]
    fn redirects_resolve_as_in_url_roc() {
        let mut cases = 0;
        for line in include_str!("../tests/redirect-urls.txt").lines() {
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let fields: Vec<&str> = line.split(" -> ").collect();
            let [base, location, expected] = fields[..] else {
                panic!("not three fields: {line}");
            };
            let resolved = Url::parse(base).unwrap().redirect(location);
            let actual = match resolved {
                Ok(url) => url.to_string(),
                Err(error) => format!("{error:?}"),
            };
            assert_eq!(actual, expected, "{location:?} from {base}");
            cases += 1;
        }
        assert!(cases > 60, "only {cases} cases were read");
    }

    #[test]
    fn origins_are_scheme_host_and_port() {
        let same = |a, b| Url::parse(a).unwrap().same_origin(&Url::parse(b).unwrap());
        assert!(same("https://EXAMPLE.com:443/a", "https://example.com/b?c"));
        assert!(!same("http://example.com/", "https://example.com/"));
        assert!(!same("http://example.com/", "http://example.com:81/"));
        assert!(!same("http://example.com/", "http://www.example.com/"));
    }

    #[test]
    fn errors_cross_with_their_payloads() {
        type Tag = HttpErrInvalidRedirectUrlTag;
        let host = crate::resources::make_host();
        let text = |error: ParseErr, tag: Tag| {
            let error = error.to_roc(&host);
            assert_eq!(error.tag, tag);
            // Every variant with a string keeps it at the start of the payload.
            let text = unsafe { error.payload.invalid_host.as_str().to_string() };
            unsafe { error.decref(&host) };
            text
        };
        assert_eq!(text(InvalidHost("a_b".into()), Tag::InvalidHost), "a_b");
        assert_eq!(text(InvalidIpv4("1.2.3".into()), Tag::InvalidIpv4), "1.2.3");
        assert_eq!(text(InvalidIpv6("::x".into()), Tag::InvalidIpv6), "::x");
        assert_eq!(text(InvalidPort("x".into()), Tag::InvalidPort), "x");
        assert_eq!(
            text(UnsupportedScheme("ftp".into()), Tag::UnsupportedScheme),
            "ftp"
        );
        for (error, tag) in [
            (CredentialsNotAllowed, Tag::CredentialsNotAllowed),
            (EmptyHost, Tag::EmptyHost),
            (
                InternationalHostUnsupported,
                Tag::InternationalHostUnsupported,
            ),
            (MissingAuthority, Tag::MissingAuthority),
            (MissingScheme, Tag::MissingScheme),
        ] {
            assert_eq!(error.to_roc(&host).tag, tag);
        }
        let byte = InvalidCharacter(255).to_roc(&host);
        assert_eq!(byte.tag, Tag::InvalidCharacter);
        assert_eq!(unsafe { *byte.payload.invalid_character }, 255);
        let index = InvalidPercentEncoding(7).to_roc(&host);
        assert_eq!(index.tag, Tag::InvalidPercentEncoding);
        assert_eq!(unsafe { *index.payload.invalid_percent_encoding }, 7);
        let port = PortOutOfRange(u64::MAX).to_roc(&host);
        assert_eq!(port.tag, Tag::PortOutOfRange);
        assert_eq!(unsafe { *port.payload.port_out_of_range }, u64::MAX);
    }
}
