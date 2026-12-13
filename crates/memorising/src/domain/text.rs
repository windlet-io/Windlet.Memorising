//! Text a person or an agent wrote is hostile until proven otherwise. These are the rules
//! DotQuant.Memorising keeps for the same text.

use unicode_normalization::UnicodeNormalization;
use unicode_segmentation::UnicodeSegmentation;

/// NFC, with control characters other than tab, CR and LF dropped, and the BOM, then NFC again
/// (dropping can join a letter to a mark the first pass saw apart), trimmed. Newlines stay: a
/// memory is prose.
pub fn content(raw: &str) -> String {
    let kept: String = raw
        .nfc()
        .filter(|c| matches!(c, '\n' | '\r' | '\t') || !(c.is_control() || *c == '\u{feff}'))
        .collect();
    kept.nfc().collect::<String>().trim().to_owned()
}

/// A one-line text (a reason): [`content`], with line breaks and tabs folded to one space.
pub fn line(raw: &str) -> String {
    content(raw)
        .split(['\r', '\n', '\t'])
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>()
        .join(" ")
        .trim()
        .to_owned()
}

/// The length a bound is measured in: text elements, as the edge counts them, so an emoji or a
/// flag is one.
pub fn characters(text: &str) -> usize {
    text.graphemes(true).count()
}

/// Text that is only a date once cleaned: as a first value it would make the read model's index
/// take the field for a date.
pub fn is_date_only(text: &str) -> bool {
    let mut chars = text.chars();
    chars.by_ref().take(4).filter(char::is_ascii_digit).count() == 4
        && chars.all(|c| c.is_ascii_digit() || "-/:.+ TtZz".contains(c))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn controls_and_the_bom_go_newlines_stay() {
        assert_eq!(content("\u{feff} a\u{0}b\u{7}\nc\t "), "ab\nc");
        assert_eq!(content("e\u{0}\u{301}"), "\u{e9}", "normalised again after dropping");
        assert_eq!(line(" a\r\n\tb \n"), "a b");
    }

    #[test]
    fn length_is_counted_in_text_elements() {
        assert_eq!(characters("e\u{301}"), 1);
        assert_eq!(characters("\u{1f1ee}\u{1f1f9}"), 1, "a flag is one");
        assert_eq!(characters("abc"), 3);
    }

    #[test]
    fn only_a_date_is_told_from_words() {
        assert!(is_date_only("2026-12-13"));
        assert!(is_date_only("2026-12-13T10:00:00Z"));
        assert!(!is_date_only("2026 was the year we moved to Rust"));
        assert!(!is_date_only("12-13"));
    }
}
