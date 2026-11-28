use http::Method;

/// Maximum subtitle size we will buffer and clean in memory (2 MiB).
pub const MAX_CLEANABLE_SUBTITLE_BYTES: usize = 2 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubtitleFormat {
    Srt,
    Vtt,
}

/// Match Jellyfin external/extracted text subtitle delivery URLs:
/// - `/Videos/{itemId}/{mediaSourceId}/Subtitles/{index}/Stream.srt`
/// - `/Videos/{itemId}/{mediaSourceId}/Subtitles/{index}/{startPos}/Stream.srt`
/// - same variants for `.vtt` / `.subrip`
pub fn parse_text_subtitle_format(method: &Method, path: &str) -> Option<SubtitleFormat> {
    if method != Method::GET {
        return None;
    }
    let segs: Vec<&str> = path.split('/').filter(|s| !s.is_empty()).collect();
    if segs.len() < 6 || !segs[0].eq_ignore_ascii_case("videos") {
        return None;
    }
    if !segs[3].eq_ignore_ascii_case("subtitles") {
        return None;
    }
    let last = segs.last()?.to_ascii_lowercase();
    if last == "stream.srt" || last == "stream.subrip" {
        Some(SubtitleFormat::Srt)
    } else if last == "stream.vtt" || last == "stream.webvtt" {
        Some(SubtitleFormat::Vtt)
    } else {
        None
    }
}

/// Windows-1252 `0x80..=0x9F` codepoint table for legacy French `.srt` files encoded in CP1252/Latin-1.
const CP1252_HIGH: [char; 32] = [
    '\u{20AC}', '\u{0081}', '\u{201A}', '\u{0192}', '\u{201E}', '\u{2026}', '\u{2020}', '\u{2021}',
    '\u{02C6}', '\u{2030}', '\u{0160}', '\u{2039}', '\u{0152}', '\u{008D}', '\u{017D}', '\u{008F}',
    '\u{0090}', '\u{2018}', '\u{2019}', '\u{201C}', '\u{201D}', '\u{2022}', '\u{2013}', '\u{2014}',
    '\u{02DC}', '\u{2122}', '\u{0161}', '\u{203A}', '\u{0153}', '\u{009D}', '\u{017E}', '\u{0178}',
];

/// Decode subtitle bytes to clean UTF-8 (stripping UTF-8 BOM, falling back to Windows-1252).
pub fn decode_subtitle_bytes(raw: &[u8]) -> String {
    let stripped = raw.strip_prefix(&[0xEF, 0xBB, 0xBF]).unwrap_or(raw);
    if let Ok(utf8) = std::str::from_utf8(stripped) {
        return utf8.to_string();
    }
    let mut out = String::with_capacity(stripped.len() + stripped.len() / 8);
    for &b in stripped {
        if (0x80..=0x9F).contains(&b) {
            out.push(CP1252_HIGH[(b - 0x80) as usize]);
        } else {
            out.push(b as char);
        }
    }
    out
}

/// Lowercased spam / release-credit patterns commonly injected at the start/end of fan subs.
const SPAM_PATTERNS: &[&str] = &[
    "opensubtitles.org",
    "opensubtitles.com",
    "opensubtitles",
    "addic7ed.com",
    "addic7ed",
    "subscene.com",
    "yify subtitles",
    "yifysubtitles",
    "podnapisi.net",
    "sous-titres.eu",
    "subdl.com",
    "tvsubtitles.net",
    "betaseries.com",
    "u-sub.net",
    "seriessub.com",
    "support us and become vip",
    "advertise your product or brand here",
    "synced and corrected by",
    "sync and corrections by",
    "sync & corrections",
    "resync par",
    "synchro et traduction",
    "sous-titres par",
    "sous-titrage par",
    "traduit par",
    "téléchargé sur",
    "telecharge sur",
    "downloaded from",
    "www.",
    "http://",
    "https://",
];

fn strip_simple_tags(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut in_angle = false;
    let mut in_brace = false;
    for ch in s.chars() {
        match ch {
            '<' => in_angle = true,
            '>' if in_angle => in_angle = false,
            '{' => in_brace = true,
            '}' if in_brace => in_brace = false,
            _ if !in_angle && !in_brace => out.push(ch),
            _ => {}
        }
    }
    out
}

fn is_spam_cue(text_lines: &[&str]) -> bool {
    if text_lines.is_empty() || text_lines.len() > 4 {
        return false;
    }
    let joined = strip_simple_tags(&text_lines.join(" ")).to_ascii_lowercase();
    SPAM_PATTERNS.iter().any(|pat| joined.contains(pat))
}

/// Clean an SRT or WebVTT subtitle file:
/// - normalizes line endings,
/// - removes ad/credit spam cues (`OpenSubtitles`, `Addic7ed`, URLs, etc.),
/// - renumbers SRT cues cleanly so players never choke on index gaps.
///
/// Returns `(cleaned_text, removed_cues_count)`.
pub fn clean_subtitle_text(input: &str, format: SubtitleFormat) -> (String, usize) {
    let normalized = input.replace("\r\n", "\n").replace('\r', "\n");
    let mut blocks: Vec<&str> = normalized.split("\n\n").collect();
    let mut out = String::with_capacity(normalized.len());
    let mut removed = 0usize;

    if format == SubtitleFormat::Vtt {
        if let Some(first) = blocks.first()
            && first.trim_start().starts_with("WEBVTT")
        {
            out.push_str(first.trim_end());
            out.push_str("\n\n");
            blocks.remove(0);
        } else {
            out.push_str("WEBVTT\n\n");
        }
    }

    let mut srt_idx = 1usize;
    for raw_block in blocks {
        let lines: Vec<&str> = raw_block
            .lines()
            .map(|l| l.trim_end())
            .filter(|l| !l.is_empty())
            .collect();
        if lines.is_empty() {
            continue;
        }
        let Some(ts_pos) = lines.iter().position(|l| l.contains("-->")) else {
            // Preserve WebVTT NOTE / STYLE / REGION headers untouched.
            if format == SubtitleFormat::Vtt {
                out.push_str(&lines.join("\n"));
                out.push_str("\n\n");
            }
            continue;
        };
        let text_lines = &lines[ts_pos + 1..];
        if is_spam_cue(text_lines) {
            removed += 1;
            continue;
        }
        if format == SubtitleFormat::Srt {
            out.push_str(&srt_idx.to_string());
            out.push('\n');
            srt_idx += 1;
            out.push_str(lines[ts_pos]);
            out.push('\n');
            for l in text_lines {
                out.push_str(l);
                out.push('\n');
            }
            out.push('\n');
        } else {
            for l in &lines {
                out.push_str(l);
                out.push('\n');
            }
            out.push('\n');
        }
    }

    (out, removed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matches_jellyfin_text_subtitle_urls() {
        assert_eq!(
            parse_text_subtitle_format(&Method::GET, "/Videos/abc/def/Subtitles/0/Stream.srt"),
            Some(SubtitleFormat::Srt)
        );
        assert_eq!(
            parse_text_subtitle_format(&Method::GET, "/Videos/abc/def/Subtitles/2/0/Stream.vtt"),
            Some(SubtitleFormat::Vtt)
        );
        assert_eq!(
            parse_text_subtitle_format(&Method::GET, "/Videos/abc/def/Subtitles/2/Stream.ass"),
            None
        );
        assert_eq!(
            parse_text_subtitle_format(&Method::HEAD, "/Videos/abc/def/Subtitles/0/Stream.srt"),
            None
        );
    }

    #[test]
    fn decodes_utf8_bom_and_cp1252_french() {
        let bom = b"\xEF\xBB\xBFBonjour \xC3\xA9t\xC3\xA9";
        assert_eq!(decode_subtitle_bytes(bom), "Bonjour été");

        // CP1252: é=0xE9, œ=0x9C, €=0x80
        let cp1252 = b"C'\xE9tait \x9Cuvre \xE0 5\x80";
        assert_eq!(decode_subtitle_bytes(cp1252), "C'était œuvre à 5€");
    }

    #[test]
    fn strips_spam_cues_and_renumbers_srt() {
        let srt = "1\r\n00:00:01,000 --> 00:00:04,000\r\n<i>Advertise your product or brand here</i>\r\nwww.OpenSubtitles.org\r\n\r\n2\r\n00:00:05,000 --> 00:00:08,000\r\nBonjour tout le monde !\r\n\r\n3\r\n00:45:00,000 --> 00:45:04,000\r\nSynced and corrected by Addic7ed\r\n";
        let (clean, removed) = clean_subtitle_text(srt, SubtitleFormat::Srt);
        assert_eq!(removed, 2);
        assert_eq!(
            clean,
            "1\n00:00:05,000 --> 00:00:08,000\nBonjour tout le monde !\n\n"
        );
    }

    #[test]
    fn cleans_webvtt_preserving_header() {
        let vtt = "WEBVTT\n\n00:00:01.000 --> 00:00:03.000\nSous-titres par Sous-titres.eu\n\n00:00:04.000 --> 00:00:06.000\nOn y va !\n";
        let (clean, removed) = clean_subtitle_text(vtt, SubtitleFormat::Vtt);
        assert_eq!(removed, 1);
        assert!(clean.starts_with("WEBVTT\n\n"));
        assert!(clean.contains("On y va !"));
        assert!(!clean.contains("Sous-titres.eu"));
    }
}
