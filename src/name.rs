//! The names files are saved under. Each carries the file's `file_unique_id` in
//! brackets, so the download directory itself records which files it holds.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use jiff::Timestamp;
use jiff::tz::TimeZone;

/// The longest name of a file on Linux, in bytes.
const LONGEST: usize = 255;
const LONGEST_ID: usize = 64;
/// A longer suffix after the last dot is part of the name.
const LONGEST_EXTENSION: usize = 16;

/// Whether `id` is a `file_unique_id` as Telegram writes one, in URL-safe Base64, and so
/// can stand in a file name.
pub fn is_unique_id(id: &str) -> bool {
    (1..=LONGEST_ID).contains(&id.len())
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

/// The name a sender gave a file, as one path component without control characters.
pub fn clean(name: &str) -> Option<String> {
    let name = Path::new(name).file_name()?.to_str()?;
    Some(
        name.chars()
            .map(|char| {
                if char.is_control() || is_bidi_control(char) {
                    '_'
                } else {
                    char
                }
            })
            .collect(),
    )
}

/// Whether `char` reorders how the text around it shows, which can make a name show
/// another extension last.
fn is_bidi_control(char: char) -> bool {
    matches!(char, '\u{061C}' | '\u{200E}' | '\u{200F}')
        || ('\u{202A}'..='\u{202E}').contains(&char)
        || ('\u{2066}'..='\u{2069}').contains(&char)
}

/// What a file without a name is called: the time its message was sent.
pub fn moment(date: i64, zone: &TimeZone) -> Result<String, jiff::Error> {
    Ok(Timestamp::from_second(date)?
        .to_zoned_datetime(zone.clone())
        .strftime("%Y-%m-%d %H-%M-%S")
        .to_string())
}

/// The name the file `id` is saved under. A file its sender named keeps that name and
/// its extension, and any other takes the extension of `served`, the name the Bot API
/// server stored it under, which is unknown before the download.
pub fn tagged(label: &str, named: bool, id: &str, served: Option<&str>) -> String {
    let (stem, extension) = if named {
        split(label)
    } else {
        (label, served.and_then(|served| split(served).1))
    };
    let suffix = extension.map_or_else(
        || format!(" [{id}]"),
        |extension| format!(" [{id}].{extension}"),
    );
    let stem = &stem[..stem.floor_char_boundary(LONGEST - suffix.len())];
    format!("{stem}{suffix}")
}

fn split(name: &str) -> (&str, Option<&str>) {
    match name.rsplit_once('.') {
        Some((stem, extension))
            if !stem.is_empty() && (1..=LONGEST_EXTENSION).contains(&extension.len()) =>
        {
            (stem, Some(extension))
        }
        _ => (name, None),
    }
}

/// The file of `directory` that holds the file `id`, which is the one named with the id
/// where `tagged` writes it. A name its sender gave a file can hold brackets as well.
pub fn saved(directory: &Path, id: &str) -> io::Result<Option<PathBuf>> {
    let tag = format!(" [{id}]");
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        if split(&entry.file_name().to_string_lossy())
            .0
            .ends_with(&tag)
        {
            return Ok(Some(entry.path()));
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_unique_id_is_url_safe_base64_of_bounded_length() {
        assert!(is_unique_id("AgADBAADb-_x1"));
        assert!(!is_unique_id(""));
        assert!(!is_unique_id("../etc"));
        assert!(!is_unique_id("a b"));
        assert!(!is_unique_id(&"a".repeat(LONGEST_ID + 1)));
    }

    #[test]
    fn a_given_name_loses_its_directories_and_control_characters() {
        assert_eq!(clean("../../etc/passwd").as_deref(), Some("passwd"));
        assert_eq!(clean("a\nb\0.mp4").as_deref(), Some("a_b_.mp4"));
        assert_eq!(
            clean("invoice\u{202E}gpj.exe\u{2066}\u{200F}").as_deref(),
            Some("invoice_gpj.exe__")
        );
        assert_eq!(clean(".."), None);
        assert_eq!(clean(""), None);
    }

    #[test]
    fn a_named_file_keeps_its_own_extension_before_the_tag() {
        assert_eq!(
            tagged("clip.final.mkv", true, "U1", Some("file_0.mp4")),
            "clip.final [U1].mkv"
        );
        assert_eq!(
            tagged("README", true, "U1", Some("file_0.txt")),
            "README [U1]"
        );
        assert_eq!(
            tagged(".bashrc", true, "U1", Some("file_0")),
            ".bashrc [U1]"
        );
        assert_eq!(
            tagged("notes.a-very-long-suffix-here", true, "U1", Some("file_0")),
            "notes.a-very-long-suffix-here [U1]"
        );
    }

    #[test]
    fn a_file_without_a_name_takes_the_extension_the_server_stored_it_under() {
        assert_eq!(
            tagged("2026-12-18 01-23-45", false, "U1", Some("file_3.jpg")),
            "2026-12-18 01-23-45 [U1].jpg"
        );
        assert_eq!(tagged("then", false, "U1", Some("file_3")), "then [U1]");
        assert_eq!(tagged("then", false, "U1", None), "then [U1]");
    }

    #[test]
    fn a_long_name_is_cut_at_a_character_to_fit_a_file_name() {
        let name = tagged(
            &format!("{}.mp4", "字".repeat(200)),
            true,
            "U1",
            Some("file_0"),
        );
        assert!(name.len() <= LONGEST, "{}", name.len());
        assert!(name.ends_with("字 [U1].mp4"), "{name}");
    }

    #[test]
    fn a_time_is_written_without_characters_a_file_name_cannot_hold() {
        assert_eq!(
            moment(0, &TimeZone::UTC).expect("a time"),
            "1970-01-01 00-00-00"
        );
    }

    #[test]
    fn a_saved_file_is_found_by_the_tag_that_ends_its_name() {
        let directory = tempfile::tempdir().expect("a directory");
        let found = |id: &str| saved(directory.path(), id).expect("a listing");
        fs::write(directory.path().join("renamed by hand [U1].mp4"), "").expect("a file");
        assert_eq!(
            found("U1"),
            Some(directory.path().join("renamed by hand [U1].mp4"))
        );
        assert_eq!(found("U"), None);

        let named = tagged("movie [U2].mkv", true, "U3", Some("file_0.mkv"));
        fs::write(directory.path().join(&named), "").expect("a file");
        assert_eq!(found("U3"), Some(directory.path().join(&named)));
        assert_eq!(found("U2"), None);

        fs::write(directory.path().join("no extension [U4]"), "").expect("a file");
        assert_eq!(
            found("U4"),
            Some(directory.path().join("no extension [U4]"))
        );
    }
}
