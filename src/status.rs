//! The text of a batch's status message.

use humansize::{BINARY, format_size};

use crate::db::Tally;

const CELLS: u64 = 10;
/// How many failed files a message lists, and how many characters of each name and
/// reason, so that the text stays inside Telegram's 4096 characters.
const LISTED: usize = 10;
const CLIPPED: usize = 120;

/// The download in progress.
pub struct Progress<'a> {
    pub label: &'a str,
    /// The bytes on disk so far.
    pub got: u64,
    pub size: Option<u64>,
    /// Bytes per second since the last measurement.
    pub speed: Option<u64>,
}

/// Whether the batch has come to rest with failed files, which a press on the button
/// under its message queues again.
pub fn retryable(tally: &Tally) -> bool {
    tally.waiting == 0 && !tally.failed.is_empty()
}

pub fn render(tally: &Tally, progress: Option<&Progress<'_>>) -> String {
    let mut lines = Vec::new();
    if let Some(progress) = progress {
        lines.push(clip(progress.label));
        let mut parts = vec![match progress.size.filter(|size| *size > 0) {
            Some(size) => meter(progress.got.min(size), size),
            None => bytes(progress.got),
        }];
        if let Some(speed) = progress.speed {
            parts.push(format!("{}/s", bytes(speed)));
        }
        lines.push(parts.join(" · "));
        let done = tally.saved + tally.failed.len() as u64;
        if done + tally.waiting > 1 {
            // The bytes of the batch leave out the files of unknown size, and the
            // failed files.
            let got = tally.bytes + progress.size.map_or(0, |size| progress.got.min(size));
            let size = tally.bytes + tally.expected;
            let mut parts = vec![format!("{}/{}", done + 1, done + tally.waiting)];
            if size > 0 {
                // A share of a total that leaves out a file would show the batch as
                // further along than it is, up to complete while that file downloads.
                parts.push(if tally.partial {
                    format!("{} / >{}", bytes(got), bytes(size))
                } else {
                    meter(got, size)
                });
            }
            lines.push(parts.join(" · "));
        }
    } else if tally.waiting > 0 {
        lines.push(format!("Queued: {}", files(tally.waiting)));
    } else {
        if tally.saved > 0 {
            lines.push(format!(
                "Saved {}, {}",
                files(tally.saved),
                bytes(tally.bytes)
            ));
        }
        if !tally.failed.is_empty() {
            lines.push("Failed:".to_owned());
        }
        lines.extend(
            tally
                .failed
                .iter()
                .take(LISTED)
                .map(|(label, reason)| format!("• {}: {}", clip(label), clip(reason))),
        );
        if tally.failed.len() > LISTED {
            lines.push(format!("and {} more", tally.failed.len() - LISTED));
        }
    }
    lines.join("\n")
}

/// A bar, the share and the bytes of `got` out of `size`.
fn meter(got: u64, size: u64) -> String {
    format!(
        "{} {}% · {} / {}",
        bar(got, size),
        got * 100 / size,
        bytes(got),
        bytes(size)
    )
}

fn bar(got: u64, size: u64) -> String {
    (0..CELLS)
        .map(|cell| {
            if cell < got * CELLS / size {
                '▓'
            } else {
                '░'
            }
        })
        .collect()
}

pub fn bytes(count: u64) -> String {
    format_size(count, BINARY.decimal_places(1))
}

fn files(count: u64) -> String {
    if count == 1 {
        "1 file".to_owned()
    } else {
        format!("{count} files")
    }
}

fn clip(text: &str) -> String {
    if text.chars().count() <= CLIPPED {
        text.to_owned()
    } else {
        text.chars().take(CLIPPED).chain(['…']).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tally(saved: u64, bytes: u64, waiting: u64, failed: &[(&str, &str)]) -> Tally {
        Tally {
            saved,
            bytes,
            waiting,
            expected: 0,
            partial: false,
            failed: failed
                .iter()
                .map(|(label, reason)| ((*label).to_owned(), (*reason).to_owned()))
                .collect(),
        }
    }

    #[test]
    fn a_download_shows_a_bar_the_sizes_and_the_speed_and_its_batch_the_same_in_total() {
        let progress = Progress {
            label: "clip.mp4",
            got: (330 << 20) + (1 << 19),
            size: Some(516 << 20),
            speed: Some(11 << 20),
        };
        let batch = Tally {
            expected: 900 << 20,
            ..tally(1, 100 << 20, 3, &[("a", "b")])
        };
        assert_eq!(
            render(&batch, Some(&progress)),
            "clip.mp4\n▓▓▓▓▓▓░░░░ 64% · 330.5 MiB / 516 MiB · 11 MiB/s\n\
             3/5 · ▓▓▓▓░░░░░░ 43% · 430.5 MiB / 1000 MiB"
        );
        let alone = Tally {
            expected: 516 << 20,
            ..tally(0, 0, 1, &[])
        };
        assert_eq!(
            render(&alone, Some(&progress)),
            "clip.mp4\n▓▓▓▓▓▓░░░░ 64% · 330.5 MiB / 516 MiB · 11 MiB/s"
        );
    }

    #[test]
    fn a_download_of_unknown_size_shows_the_bytes_alone_and_is_left_out_of_the_total() {
        let progress = Progress {
            label: "clip.mp4",
            got: 2048,
            size: None,
            speed: None,
        };
        assert_eq!(
            render(&tally(0, 0, 1, &[]), Some(&progress)),
            "clip.mp4\n2 KiB"
        );
        let batch = Tally {
            expected: 1000,
            partial: true,
            ..tally(0, 0, 2, &[])
        };
        assert_eq!(
            render(&batch, Some(&progress)),
            "clip.mp4\n2 KiB\n1/2 · 0 B / >1000 B"
        );
        let after_one = Tally {
            partial: true,
            ..tally(1, 10 << 20, 1, &[])
        };
        assert_eq!(
            render(&after_one, Some(&progress)),
            "clip.mp4\n2 KiB\n2/2 · 10 MiB / >10 MiB"
        );
        let unknown = Tally {
            partial: true,
            ..tally(0, 0, 2, &[])
        };
        assert_eq!(render(&unknown, Some(&progress)), "clip.mp4\n2 KiB\n1/2");
    }

    #[test]
    fn a_batch_with_a_file_of_unknown_size_shows_the_total_it_knows_as_a_lower_bound_without_a_bar()
    {
        let progress = Progress {
            label: "clip.mp4",
            got: 512,
            size: Some(1024),
            speed: None,
        };
        let batch = Tally {
            expected: 1024,
            partial: true,
            ..tally(1, 1024, 2, &[])
        };
        assert_eq!(
            render(&batch, Some(&progress)),
            "clip.mp4\n▓▓▓▓▓░░░░░ 50% · 512 B / 1 KiB\n2/3 · 1.5 KiB / >2 KiB"
        );
    }

    #[test]
    fn a_file_on_disk_larger_than_announced_shows_as_complete() {
        let progress = Progress {
            label: "clip.mp4",
            got: 20,
            size: Some(10),
            speed: None,
        };
        assert!(render(&tally(0, 0, 1, &[]), Some(&progress)).contains("▓▓▓▓▓▓▓▓▓▓ 100%"));
    }

    #[test]
    fn a_batch_behind_another_shows_how_many_files_wait() {
        assert_eq!(render(&tally(4, 9, 2, &[]), None), "Queued: 2 files");
        assert_eq!(render(&tally(0, 0, 1, &[]), None), "Queued: 1 file");
    }

    #[test]
    fn a_batch_at_rest_sums_up_what_it_saved_and_lists_what_failed() {
        assert_eq!(
            render(&tally(2, 3 << 30, 0, &[]), None),
            "Saved 2 files, 3 GiB"
        );
        let failed = tally(1, 10, 0, &[("a.mp4", "400 Bad Request: wrong file_id")]);
        assert_eq!(
            render(&failed, None),
            "Saved 1 file, 10 B\nFailed:\n• a.mp4: 400 Bad Request: wrong file_id"
        );
        assert!(retryable(&failed));
        assert!(!retryable(&tally(1, 10, 1, &[("a.mp4", "b")])));
        assert!(!retryable(&tally(1, 10, 0, &[])));
    }

    #[test]
    fn a_long_list_of_failures_stays_inside_one_message() {
        let long = "x".repeat(1000);
        let failed: Vec<_> = (0..40).map(|_| (long.as_str(), long.as_str())).collect();
        let text = render(&tally(0, 0, 0, &failed), None);
        assert!(text.chars().count() < 4096, "{}", text.chars().count());
        assert!(text.ends_with("and 30 more"), "{text}");
    }
}
