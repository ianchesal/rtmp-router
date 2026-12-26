//! Destination URL rule: a configured URL to the host, port, `app` and `tcUrl`.

/// Where to publish. The stream name is the key, which is never part of the URL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RtmpTarget {
    pub tls: bool,
    /// Host name or IP address, without IPv6 brackets.
    pub host: String,
    pub port: u16,
    /// URL path without leading or trailing `/`, plus the query string.
    pub app: String,
    /// The URL exactly as configured.
    pub tc_url: String,
}

/// Why a destination URL was rejected. No variant carries the URL, so none can leak it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum UrlError {
    #[error("URL scheme must be rtmp:// or rtmps://")]
    BadScheme,
    #[error("URL has no host")]
    MissingHost,
    #[error("URL port is not a number from 1 to 65535")]
    BadPort,
    #[error("URL has no application path")]
    MissingApp,
}

impl RtmpTarget {
    pub fn parse(url: &str) -> Result<RtmpTarget, UrlError> {
        let (tls, rest) = if let Some(rest) = url.strip_prefix("rtmp://") {
            (false, rest)
        } else if let Some(rest) = url.strip_prefix("rtmps://") {
            (true, rest)
        } else {
            return Err(UrlError::BadScheme);
        };

        let authority_len = rest.find(['/', '?']).unwrap_or(rest.len());
        let (authority, path_and_query) = rest.split_at(authority_len);
        let (host, port) = split_authority(authority)?;
        if host.is_empty() {
            return Err(UrlError::MissingHost);
        }
        let port = match port {
            None if tls => 443,
            None => 1935,
            Some(digits) => parse_port(digits)?,
        };

        let (path, query) = match path_and_query.find('?') {
            Some(at) => path_and_query.split_at(at),
            None => (path_and_query, ""),
        };
        let path = path.trim_matches('/');
        if path.is_empty() {
            return Err(UrlError::MissingApp);
        }

        Ok(RtmpTarget {
            tls,
            host: host.to_owned(),
            port,
            app: format!("{path}{query}"),
            tc_url: url.to_owned(),
        })
    }
}

/// Splits `host[:port]` or `[ipv6][:port]`.
fn split_authority(authority: &str) -> Result<(&str, Option<&str>), UrlError> {
    let Some(bracketed) = authority.strip_prefix('[') else {
        return Ok(match authority.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (authority, None),
        });
    };
    let (host, after) = bracketed.split_once(']').ok_or(UrlError::MissingHost)?;
    if after.is_empty() {
        return Ok((host, None));
    }
    let port = after.strip_prefix(':').ok_or(UrlError::BadPort)?;
    Ok((host, Some(port)))
}

fn parse_port(digits: &str) -> Result<u16, UrlError> {
    // `u16::from_str` alone would accept a leading `+`.
    if !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(UrlError::BadPort);
    }
    match digits.parse() {
        Ok(0) | Err(_) => Err(UrlError::BadPort),
        Ok(port) => Ok(port),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(url: &str) -> RtmpTarget {
        RtmpTarget::parse(url).unwrap()
    }

    #[test]
    fn soop_default() {
        assert_eq!(
            parse("rtmp://stream.soop.live/app/"),
            RtmpTarget {
                tls: false,
                host: "stream.soop.live".into(),
                port: 1935,
                app: "app".into(),
                tc_url: "rtmp://stream.soop.live/app/".into(),
            }
        );
    }

    #[test]
    fn youtube_primary() {
        let t = parse("rtmps://a.rtmps.youtube.com:443/live2");
        assert!(t.tls);
        assert_eq!(t.host, "a.rtmps.youtube.com");
        assert_eq!(t.port, 443);
        assert_eq!(t.app, "live2");
    }

    #[test]
    fn youtube_backup_query_kept_in_app() {
        let url = "rtmps://b.rtmps.youtube.com:443/live2?backup=1";
        let t = parse(url);
        assert_eq!(t.app, "live2?backup=1");
        assert_eq!(t.tc_url, url);
    }

    #[test]
    fn youtube_legacy_rtmp() {
        let t = parse("rtmp://a.rtmp.youtube.com/live2");
        assert_eq!((t.tls, t.port, t.app.as_str()), (false, 1935, "live2"));
        let t = parse("rtmp://b.rtmp.youtube.com/live2");
        assert_eq!(t.host, "b.rtmp.youtube.com");
        assert_eq!(t.app, "live2");
    }

    #[test]
    fn twitch_regional() {
        let t = parse("rtmp://apn20.contribute.live-video.net/app/");
        assert_eq!(t.host, "apn20.contribute.live-video.net");
        assert_eq!(t.app, "app");
    }

    #[test]
    fn rtmps_default_port_443() {
        assert_eq!(parse("rtmps://example.com/live").port, 443);
    }

    #[test]
    fn bracketed_ipv6_host() {
        let t = parse("rtmp://[::1]:19350/live");
        assert_eq!((t.host.as_str(), t.port), ("::1", 19350));
        assert_eq!(parse("rtmp://[::1]/live").port, 1935);
    }

    #[test]
    fn http_scheme_rejected() {
        assert_eq!(
            RtmpTarget::parse("http://example.com/live"),
            Err(UrlError::BadScheme)
        );
    }

    #[test]
    fn missing_host_rejected() {
        for url in ["rtmp:///live", "rtmp://:1935/live", "rtmp://[]/live"] {
            assert_eq!(RtmpTarget::parse(url), Err(UrlError::MissingHost), "{url}");
        }
    }

    #[test]
    fn bad_port_rejected() {
        for url in [
            "rtmp://h:/live",
            "rtmp://h:0/live",
            "rtmp://h:65536/live",
            "rtmp://h:+1/live",
            "rtmp://fe80::1/live",
            "rtmp://[::1]1935/live",
        ] {
            assert_eq!(RtmpTarget::parse(url), Err(UrlError::BadPort), "{url}");
        }
    }

    #[test]
    fn no_path_rejected() {
        for url in [
            "rtmp://example.com",
            "rtmp://example.com/",
            "rtmp://example.com?backup=1",
        ] {
            assert_eq!(RtmpTarget::parse(url), Err(UrlError::MissingApp), "{url}");
        }
    }
}
