//! Find the file a request path names inside a served directory.
//!
//! Everything here is blocking filesystem work on untrusted paths; the rules
//! are documented on `HttpServer.Reply` in `platform/HttpServer.roc`.
use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

pub(crate) struct Found {
    pub file: File,
    pub len: u64,
    /// `None` when the filesystem has no modification time to derive it from.
    pub etag: Option<String>,
    pub content_type: &'static str,
}

pub(crate) enum Lookup {
    File(Found),
    /// The path names a directory but lacks the final `/`, without which
    /// relative links in its index page would resolve one level too high.
    MissingSlash,
    NotFound,
}

/// Look up a request path such as `/css/site.css`, still percent-encoded and
/// without its query. `Err` means the directory or the file could not be read
/// for a reason that is the server's rather than the client's.
pub(crate) fn lookup(directory: &Path, request_path: &str) -> io::Result<Lookup> {
    let root = directory.canonicalize()?;
    if !root.is_dir() {
        return Err(io::ErrorKind::NotADirectory.into());
    }
    let Some(names) = decode_names(request_path, cfg!(windows)) else {
        return Ok(Lookup::NotFound);
    };
    let wants_directory = request_path.ends_with('/');

    let relative: PathBuf = names.iter().collect();
    let Some(mut path) = contained(&root, &relative) else {
        return Ok(Lookup::NotFound);
    };
    if path.is_dir() {
        if !wants_directory {
            return Ok(Lookup::MissingSlash);
        }
        match contained(&root, &relative.join("index.html")) {
            Some(index) => path = index,
            None => return Ok(Lookup::NotFound),
        }
    } else if wants_directory {
        return Ok(Lookup::NotFound);
    }
    // Checked before opening, since opening a device can have side effects.
    if !path.is_file() {
        return Ok(Lookup::NotFound);
    }
    match open(&path) {
        Ok(found) => Ok(found.map_or(Lookup::NotFound, Lookup::File)),
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied
            ) =>
        {
            Ok(Lookup::NotFound)
        }
        Err(error) => Err(error),
    }
}

/// Split a path into decoded names, or `None` if any could mean something
/// other than one plain, visible directory entry.
fn decode_names(request_path: &str, windows: bool) -> Option<Vec<String>> {
    let path = request_path.strip_prefix('/')?;
    let path = path.strip_suffix('/').unwrap_or(path);
    if path.is_empty() {
        // `/` is the root, but `//` holds an empty name.
        return (request_path == "/").then(Vec::new);
    }
    path.split('/')
        .map(|name| {
            let name = String::from_utf8(percent_decode(name)?).ok()?;
            let plain = !name.is_empty()
                && !is_hidden(&name)
                && !name
                    .chars()
                    .any(|c| matches!(c, '/' | '\\') || c.is_control())
                && !(windows && is_special_on_windows(&name));
            plain.then_some(name)
        })
        .collect()
}

/// Also covers `.` and `..`.
fn is_hidden(name: &str) -> bool {
    name.starts_with('.') && name != ".well-known"
}

/// Names Win32 does not take literally: drive prefixes and alternate streams
/// (`c:`, `a.txt:stream`), wildcards, dropped trailing dots and spaces, short
/// names (`PROGRA~1`), and devices with or without an extension (`nul.txt`).
fn is_special_on_windows(name: &str) -> bool {
    let device = name
        .split('.')
        .next()
        .unwrap_or_default()
        .trim_end()
        .to_ascii_uppercase();
    let numbered = device
        .strip_prefix("COM")
        .or_else(|| device.strip_prefix("LPT"));
    name.contains([':', '*', '?', '"', '<', '>', '|'])
        || name.ends_with(['.', ' '])
        || name
            .as_bytes()
            .windows(2)
            .any(|pair| pair[0] == b'~' && pair[1].is_ascii_digit())
        || matches!(
            device.as_str(),
            "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$"
        )
        || numbered.is_some_and(|n| {
            matches!(
                n,
                "0" | "1" | "2" | "3" | "4" | "5" | "6" | "7" | "8" | "9" | "¹" | "²" | "³"
            )
        })
}

pub(crate) fn percent_decode(text: &str) -> Option<Vec<u8>> {
    let mut decoded = Vec::with_capacity(text.len());
    let mut bytes = text.bytes();
    while let Some(byte) = bytes.next() {
        decoded.push(if byte == b'%' {
            let high = char::from(bytes.next()?).to_digit(16)?;
            let low = char::from(bytes.next()?).to_digit(16)?;
            (high * 16 + low) as u8
        } else {
            byte
        });
    }
    Some(decoded)
}

/// The real path of `relative` inside `root`, with every link resolved, or
/// `None` if it does not exist or a link leads to something not served.
fn contained(root: &Path, relative: &Path) -> Option<PathBuf> {
    let real = root.join(relative).canonicalize().ok()?;
    let inside = real.strip_prefix(root).ok()?;
    if inside.iter().any(|name| is_hidden(&name.to_string_lossy())) {
        return None;
    }
    // On a case-insensitive filesystem `/Admin` would open `admin`, slipping
    // past a handler that guards `/admin`.
    let (asked, actual) = (relative.to_string_lossy(), inside.to_string_lossy());
    if asked != actual && asked.to_lowercase() == actual.to_lowercase() {
        return None;
    }
    Some(real)
}

fn open(path: &Path) -> io::Result<Option<Found>> {
    let mut options = OpenOptions::new();
    options.read(true);
    // The path has no links left and names a regular file. If it was replaced
    // since, do not follow a new link, nor wait for a pipe's writer.
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::custom_flags(
        &mut options,
        libc::O_NOFOLLOW | libc::O_NONBLOCK,
    );
    let file = options.open(path)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() {
        return Ok(None);
    }
    let modified = metadata
        .modified()
        .ok()
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok());
    Ok(Some(Found {
        len: metadata.len(),
        etag: modified.map(|time| format!("\"{:x}-{:x}\"", time.as_nanos(), metadata.len())),
        content_type: content_type(path),
        file,
    }))
}

fn content_type(path: &Path) -> &'static str {
    let extension = path
        .extension()
        .and_then(|extension| extension.to_str())
        .unwrap_or_default()
        .to_ascii_lowercase();
    match extension.as_str() {
        "html" | "htm" => "text/html; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "js" | "mjs" => "text/javascript; charset=utf-8",
        "txt" | "log" => "text/plain; charset=utf-8",
        "md" => "text/markdown; charset=utf-8",
        "csv" => "text/csv; charset=utf-8",
        "xml" => "text/xml; charset=utf-8",
        "vtt" => "text/vtt; charset=utf-8",
        "json" | "map" => "application/json",
        "webmanifest" => "application/manifest+json",
        "wasm" => "application/wasm",
        "pdf" => "application/pdf",
        "zip" => "application/zip",
        "gz" => "application/gzip",
        "svg" => "image/svg+xml",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "avif" => "image/avif",
        "bmp" => "image/bmp",
        "ico" => "image/x-icon",
        "woff" => "font/woff",
        "woff2" => "font/woff2",
        "ttf" => "font/ttf",
        "otf" => "font/otf",
        "mp3" => "audio/mpeg",
        "m4a" => "audio/mp4",
        "ogg" | "oga" | "opus" => "audio/ogg",
        "wav" => "audio/wav",
        "flac" => "audio/flac",
        "mp4" | "m4v" => "video/mp4",
        "webm" => "video/webm",
        "mov" => "video/quicktime",
        "ogv" => "video/ogg",
        _ => "application/octet-stream",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::io::Read;

    fn read(directory: &Path, path: &str) -> Option<String> {
        match lookup(directory, path).unwrap() {
            Lookup::File(mut found) => {
                let mut text = String::new();
                found.file.read_to_string(&mut text).unwrap();
                assert_eq!(found.len, text.len() as u64);
                Some(text)
            }
            Lookup::MissingSlash => Some("missing slash".into()),
            Lookup::NotFound => None,
        }
    }

    /// `<temp>/public` is served; `<temp>/secret.txt` and
    /// `<temp>/public-other/x` are its neighbours.
    fn tree() -> (tempfile::TempDir, PathBuf) {
        let temp = tempfile::tempdir().unwrap();
        let public = temp.path().join("public");
        for directory in ["public/docs", "public/empty", "public/.git", "public-other"] {
            fs::create_dir_all(temp.path().join(directory)).unwrap();
        }
        fs::create_dir(public.join(".well-known")).unwrap();
        for (path, text) in [
            ("secret.txt", "secret"),
            ("public-other/x", "secret"),
            ("public/index.html", "home"),
            ("public/docs/index.html", "docs"),
            ("public/a b.txt", "space"),
            ("public/caf\u{e9}.txt", "accent"),
            ("public/.env", "secret"),
            ("public/.git/config", "secret"),
            ("public/.well-known/ok.txt", "well-known"),
        ] {
            fs::write(temp.path().join(path), text).unwrap();
        }
        (temp, public)
    }

    #[test]
    fn serves_files_and_directory_indexes() {
        let (_temp, public) = tree();
        for (path, expected) in [
            ("/", Some("home")),
            ("/index.html", Some("home")),
            ("/docs", Some("missing slash")),
            ("/docs/", Some("docs")),
            ("/a%20b.txt", Some("space")),
            ("/caf%C3%A9.txt", Some("accent")),
            ("/.well-known/ok.txt", Some("well-known")),
            ("/empty/", None),
            ("/index.html/", None),
            ("/missing.txt", None),
        ] {
            assert_eq!(read(&public, path).as_deref(), expected, "{path}");
        }
        assert!(lookup(&public.join("missing"), "/").is_err());
        assert!(lookup(&public.join("index.html"), "/").is_err());
    }

    #[test]
    fn rejects_every_way_out_of_the_directory() {
        let (temp, public) = tree();
        let absolute = temp.path().join("secret.txt");
        for path in [
            "/../secret.txt",
            "/docs/../../secret.txt",
            "/%2e%2e/secret.txt",
            "/.%2E/secret.txt",
            "/..%2fsecret.txt",
            "/docs%2f..%2f..%2fsecret.txt",
            "/..%5csecret.txt",
            "/..\\secret.txt",
            "/../public-other/x",
            "/./index.html",
            "/docs/../index.html",
            "//index.html",
            "//",
            "/docs//index.html",
            "/index.html%00.txt",
            "/index.html%0a",
            "/index.html%",
            "/index.html%zz",
            "/%ff",
            "/.env",
            "/%2eenv",
            "/.git/config",
            "",
            "index.html",
            absolute.to_str().unwrap(),
            &format!("/{}", absolute.display()),
        ] {
            assert_eq!(read(&public, path), None, "{path}");
        }
    }

    // The name rules alone, so that the containment check behind them cannot
    // hide a gap.
    #[test]
    fn names_are_single_plain_entries() {
        assert_eq!(decode_names("/", false), Some(vec![]));
        assert_eq!(
            decode_names("/a/b%21/", false),
            Some(vec!["a".into(), "b!".into()])
        );
        for path in [
            "/..",
            "/a/%2e%2e/b",
            "/a%2fb",
            "/a%5cb",
            "/a%00",
            "//a",
            "//",
        ] {
            assert_eq!(decode_names(path, false), None, "{path}");
        }
        for name in [
            "c:",
            "c:%5cwindows",
            "a.txt:stream",
            "a.txt::$DATA",
            "a.txt.",
            "a.txt%20",
            "PROGRA~1",
            "nul",
            "NUL.txt",
            "con%20.txt",
            "com1",
            "LPT9.log",
        ] {
            assert_eq!(decode_names(&format!("/{name}"), true), None, "{name}");
        }
        for name in ["a.txt", "console", "com10", "backup~old", "null.txt"] {
            assert!(decode_names(&format!("/{name}"), true).is_some(), "{name}");
        }
    }

    // Independent of the name rules: this is what a case-insensitive
    // filesystem or a link can still get past them.
    #[test]
    fn containment_compares_whole_real_names() {
        let (temp, public) = tree();
        let root = public.canonicalize().unwrap();
        assert!(contained(&root, Path::new("docs")).is_some());
        assert!(contained(&root, Path::new("../secret.txt")).is_none());
        assert!(contained(&root, Path::new("../public-other/x")).is_none());
        assert!(contained(&root, &temp.path().join("secret.txt")).is_none());
        // `None` either way: no such file, or another case of an existing one.
        assert!(contained(&root, Path::new("DOCS")).is_none());
    }

    #[cfg(unix)]
    #[test]
    fn follows_links_only_to_served_files() {
        use std::os::unix::fs::symlink;
        let (temp, public) = tree();
        symlink("docs", public.join("latest")).unwrap();
        symlink("a b.txt", public.join("inside.txt")).unwrap();
        symlink("../secret.txt", public.join("outside.txt")).unwrap();
        symlink("..", public.join("up")).unwrap();
        symlink(".env", public.join("hidden.txt")).unwrap();
        symlink("loop", public.join("loop")).unwrap();
        symlink("../../secret.txt", public.join("empty/index.html")).unwrap();
        symlink(&public, temp.path().join("root-link")).unwrap();

        assert_eq!(read(&public, "/latest/").as_deref(), Some("docs"));
        assert_eq!(read(&public, "/inside.txt").as_deref(), Some("space"));
        for path in [
            "/outside.txt",
            "/up/secret.txt",
            "/hidden.txt",
            "/loop",
            "/empty/",
        ] {
            assert_eq!(read(&public, path), None, "{path}");
        }
        let link = temp.path().join("root-link");
        assert_eq!(read(&link, "/").as_deref(), Some("home"));
    }

    #[cfg(unix)]
    #[test]
    fn a_pipe_is_not_served_and_does_not_block() {
        let (_temp, public) = tree();
        let pipe = public.join("pipe");
        let name = std::ffi::CString::new(pipe.to_str().unwrap()).unwrap();
        assert_eq!(unsafe { libc::mkfifo(name.as_ptr(), 0o600) }, 0);
        assert_eq!(read(&public, "/pipe"), None);
        assert!(open(&pipe).unwrap().is_none());
    }

    #[test]
    fn etag_follows_the_contents() {
        let (_temp, public) = tree();
        let etag = || match lookup(&public, "/index.html").unwrap() {
            Lookup::File(found) => found.etag.unwrap(),
            _ => panic!("no file"),
        };
        let first = etag();
        assert_eq!(first, etag());
        fs::write(public.join("index.html"), "longer than before").unwrap();
        assert_ne!(first, etag());
    }
}
