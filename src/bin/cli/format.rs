//! Printing replies: readable on a terminal, plain when piped, or JSON.

use crate::reply::Reply;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Typed and quoted, arrays numbered: for people.
    Human,
    /// Values as they are, one per line: for scripts.
    Raw,
    /// One JSON value per reply.
    Json,
}

/// `reply` as bytes to print, ending in a newline.
pub fn format(reply: &Reply, mode: Mode) -> Vec<u8> {
    let mut out = Vec::new();
    match mode {
        Mode::Human => human(reply, 0, &mut out),
        Mode::Raw => raw(reply, &mut out),
        Mode::Json => json(reply, &mut out),
    }
    out.push(b'\n');
    out
}

/// Readable form. Every line after the first is indented by `indent`
/// columns, so a nested array lines up under its number.
fn human(reply: &Reply, indent: usize, out: &mut Vec<u8>) {
    match reply {
        Reply::Simple(text) => out.extend_from_slice(text),
        Reply::Error(text) => {
            out.extend_from_slice(b"(error) ");
            out.extend_from_slice(text);
        }
        Reply::Integer(n) => out.extend_from_slice(format!("(integer) {n}").as_bytes()),
        Reply::Bulk(data) => quoted(data, out),
        Reply::Nil => out.extend_from_slice(b"(nil)"),
        Reply::Array(items) if items.is_empty() => out.extend_from_slice(b"(empty array)"),
        Reply::Array(items) => {
            let width = items.len().to_string().len();
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(b'\n');
                    out.resize(out.len() + indent, b' ');
                }
                let label = format!("{:>width$}) ", i + 1);
                out.extend_from_slice(label.as_bytes());
                human(item, indent + label.len(), out);
            }
        }
    }
}

/// A string in double quotes. Printable text, including non-ASCII UTF-8,
/// appears as it is; quotes, backslashes and control characters are
/// escaped, and bytes that are not UTF-8 appear as `\xHH`.
fn quoted(data: &[u8], out: &mut Vec<u8>) {
    out.push(b'"');
    for chunk in data.utf8_chunks() {
        for ch in chunk.valid().chars() {
            match ch {
                '"' => out.extend_from_slice(b"\\\""),
                '\\' => out.extend_from_slice(b"\\\\"),
                '\n' => out.extend_from_slice(b"\\n"),
                '\r' => out.extend_from_slice(b"\\r"),
                '\t' => out.extend_from_slice(b"\\t"),
                c if c.is_control() => {
                    for b in c.to_string().bytes() {
                        out.extend_from_slice(format!("\\x{b:02x}").as_bytes());
                    }
                }
                c => {
                    let mut buf = [0; 4];
                    out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
                }
            }
        }
        for b in chunk.invalid() {
            out.extend_from_slice(format!("\\x{b:02x}").as_bytes());
        }
    }
    out.push(b'"');
}

/// Plain form: values byte for byte, array elements one per line, nil as an
/// empty line.
fn raw(reply: &Reply, out: &mut Vec<u8>) {
    match reply {
        Reply::Simple(text) | Reply::Error(text) | Reply::Bulk(text) => out.extend_from_slice(text),
        Reply::Integer(n) => out.extend_from_slice(n.to_string().as_bytes()),
        Reply::Nil => {}
        Reply::Array(items) => {
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(b'\n');
                }
                raw(item, out);
            }
        }
    }
}

/// JSON form: strings as JSON strings, integers as numbers, nil as `null`,
/// arrays as arrays, an error as `{"error": "..."}`. A string that is not
/// valid UTF-8 becomes `{"base64": "..."}`, since JSON strings hold text.
fn json(reply: &Reply, out: &mut Vec<u8>) {
    match reply {
        Reply::Simple(text) => json_text(text, out),
        Reply::Error(text) => {
            out.extend_from_slice(b"{\"error\":");
            json_text(text, out);
            out.push(b'}');
        }
        Reply::Integer(n) => out.extend_from_slice(n.to_string().as_bytes()),
        Reply::Bulk(data) => json_text(data, out),
        Reply::Nil => out.extend_from_slice(b"null"),
        Reply::Array(items) => {
            out.push(b'[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                json(item, out);
            }
            out.push(b']');
        }
    }
}

fn json_text(data: &[u8], out: &mut Vec<u8>) {
    let Ok(text) = std::str::from_utf8(data) else {
        out.extend_from_slice(b"{\"base64\":\"");
        out.extend_from_slice(base64(data).as_bytes());
        out.extend_from_slice(b"\"}");
        return;
    };
    out.push(b'"');
    for ch in text.chars() {
        match ch {
            '"' => out.extend_from_slice(b"\\\""),
            '\\' => out.extend_from_slice(b"\\\\"),
            '\n' => out.extend_from_slice(b"\\n"),
            '\r' => out.extend_from_slice(b"\\r"),
            '\t' => out.extend_from_slice(b"\\t"),
            c if (c as u32) < 0x20 => {
                out.extend_from_slice(format!("\\u{:04x}", c as u32).as_bytes());
            }
            c => {
                let mut buf = [0; 4];
                out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
            }
        }
    }
    out.push(b'"');
}

fn base64(data: &[u8]) -> String {
    const ALPHABET: &[u8; 64] =
        b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let n = (u32::from(chunk[0]) << 16)
            | (u32::from(*chunk.get(1).unwrap_or(&0)) << 8)
            | u32::from(*chunk.get(2).unwrap_or(&0));
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(char::from(ALPHABET[(n >> (18 - 6 * i) & 63) as usize]));
            } else {
                out.push('=');
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(reply: &Reply, mode: Mode) -> String {
        String::from_utf8(format(reply, mode)).unwrap()
    }

    fn bulk(s: &str) -> Reply {
        Reply::Bulk(s.as_bytes().to_vec())
    }

    #[test]
    fn human_scalars() {
        assert_eq!(text(&Reply::Simple(b"OK".to_vec()), Mode::Human), "OK\n");
        assert_eq!(text(&Reply::Error(b"ERR x".to_vec()), Mode::Human), "(error) ERR x\n");
        assert_eq!(text(&Reply::Integer(-3), Mode::Human), "(integer) -3\n");
        assert_eq!(text(&Reply::Nil, Mode::Human), "(nil)\n");
        assert_eq!(text(&Reply::Array(vec![]), Mode::Human), "(empty array)\n");
        assert_eq!(text(&bulk("héllo \"q\"\n"), Mode::Human), "\"héllo \\\"q\\\"\\n\"\n");
        assert_eq!(
            text(&Reply::Bulk(vec![b'a', 0, 0xff]), Mode::Human),
            "\"a\\x00\\xff\"\n"
        );
    }

    #[test]
    fn human_nested_arrays_line_up() {
        let reply = Reply::Array(vec![
            Reply::Array(vec![bulk("a"), bulk("b")]),
            Reply::Integer(1),
        ]);
        assert_eq!(
            text(&reply, Mode::Human),
            "1) 1) \"a\"\n   2) \"b\"\n2) (integer) 1\n"
        );
    }

    #[test]
    fn human_numbers_are_right_aligned_past_nine() {
        let reply = Reply::Array((0..10).map(Reply::Integer).collect());
        let out = text(&reply, Mode::Human);
        assert!(out.starts_with(" 1) (integer) 0\n 2)"), "{out}");
        assert!(out.ends_with("10) (integer) 9\n"), "{out}");
    }

    #[test]
    fn raw_is_byte_for_byte() {
        let reply = Reply::Array(vec![bulk("a b"), Reply::Nil, Reply::Integer(5)]);
        assert_eq!(text(&reply, Mode::Raw), "a b\n\n5\n");
        assert_eq!(format(&Reply::Bulk(vec![0xff]), Mode::Raw), vec![0xff, b'\n']);
    }

    #[test]
    fn json_forms() {
        let reply = Reply::Array(vec![
            bulk("a\"\u{1}"),
            Reply::Nil,
            Reply::Integer(2),
            Reply::Error(b"ERR x".to_vec()),
            Reply::Bulk(vec![0xff, 0x00]),
        ]);
        assert_eq!(
            text(&reply, Mode::Json),
            "[\"a\\\"\\u0001\",null,2,{\"error\":\"ERR x\"},{\"base64\":\"/wA=\"}]\n"
        );
    }

    #[test]
    fn base64_padding() {
        assert_eq!(base64(b""), "");
        assert_eq!(base64(b"f"), "Zg==");
        assert_eq!(base64(b"fo"), "Zm8=");
        assert_eq!(base64(b"foo"), "Zm9v");
        assert_eq!(base64(b"foobar"), "Zm9vYmFy");
    }
}
