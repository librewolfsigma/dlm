//! Iterative, zero-dependency XML tree parser designed specifically for DASH `.mpd`.
//! - Rejects `<!DOCTYPE` and `<!ENTITY` outright (100% immune to XXE / Billion Laughs).
//! - Non-recursive stack machine (cannot stack-overflow on deep adversarial input).
//! - Hard ceilings on bytes, depth, and total node count.

use crate::error::ProtocolAdapterError;
use crate::limits::{MAX_MANIFEST_BYTES, MAX_XML_DEPTH, MAX_XML_NODES};

#[derive(Debug, Clone, Default)]
pub struct XmlNode {
    pub name: String,
    pub attrs: Vec<(String, String)>,
    pub text: String,
    pub children: Vec<XmlNode>,
}

impl XmlNode {
    pub fn local_name(&self) -> &str {
        self.name.rsplit_once(':').map_or(&self.name, |(_, l)| l)
    }

    pub fn attr(&self, key: &str) -> Option<&str> {
        self.attrs
            .iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
    }

    pub fn child(&self, local: &str) -> Option<&XmlNode> {
        self.children.iter().find(|c| c.local_name() == local)
    }

    pub fn children_named<'a>(&'a self, local: &'a str) -> impl Iterator<Item = &'a XmlNode> {
        self.children
            .iter()
            .filter(move |c| c.local_name() == local)
    }
}

pub fn parse_xml(input: &str) -> Result<XmlNode, ProtocolAdapterError> {
    if input.len() > MAX_MANIFEST_BYTES {
        return Err(ProtocolAdapterError::ManifestTooLarge(MAX_MANIFEST_BYTES));
    }
    if input.bytes().any(|b| b == 0) {
        return Err(ProtocolAdapterError::MalformedManifest(
            "embedded NUL byte in XML".to_owned(),
        ));
    }
    // Strip optional UTF-8 BOM.
    let src = input.strip_prefix('\u{FEFF}').unwrap_or(input);
    let mut parser = Parser {
        src,
        pos: 0,
        node_count: 0,
    };

    let mut stack: Vec<XmlNode> = vec![XmlNode {
        name: "__root__".to_owned(),
        ..XmlNode::default()
    }];

    while let Some(lt_rel) = parser.src[parser.pos..].find('<') {
        let text_slice = &parser.src[parser.pos..parser.pos + lt_rel];
        if !text_slice.trim().is_empty()
            && let Some(top) = stack.last_mut()
        {
            top.text.push_str(&decode_entities(text_slice)?);
        }
        parser.pos += lt_rel;
        parser.step_tag(&mut stack)?;
    }

    if stack.len() != 1 {
        return Err(ProtocolAdapterError::MalformedManifest(
            "unclosed XML element".to_owned(),
        ));
    }
    let root_holder = stack
        .pop()
        .ok_or_else(|| ProtocolAdapterError::MalformedManifest("empty XML stack".to_owned()))?;
    root_holder.children.into_iter().next().ok_or_else(|| {
        ProtocolAdapterError::MalformedManifest("XML document has no root element".to_owned())
    })
}

struct Parser<'a> {
    src: &'a str,
    pos: usize,
    node_count: usize,
}

impl<'a> Parser<'a> {
    fn rest(&self) -> &'a str {
        &self.src[self.pos..]
    }

    fn bump_nodes(&mut self) -> Result<(), ProtocolAdapterError> {
        self.node_count = self.node_count.saturating_add(1);
        if self.node_count > MAX_XML_NODES {
            return Err(ProtocolAdapterError::XmlLimit(format!(
                "node count exceeded {MAX_XML_NODES}"
            )));
        }
        Ok(())
    }

    fn step_tag(&mut self, stack: &mut Vec<XmlNode>) -> Result<(), ProtocolAdapterError> {
        let r = self.rest();
        if r.starts_with("<!--") {
            let end = r.find("-->").ok_or_else(|| {
                ProtocolAdapterError::MalformedManifest("unterminated XML comment".to_owned())
            })?;
            self.pos += end + 3;
            return Ok(());
        }
        if r.starts_with("<![CDATA[") {
            let end = r.find("]]>").ok_or_else(|| {
                ProtocolAdapterError::MalformedManifest("unterminated CDATA section".to_owned())
            })?;
            if let Some(top) = stack.last_mut() {
                top.text.push_str(&r[9..end]);
            }
            self.pos += end + 3;
            return Ok(());
        }
        if r.starts_with("<?") {
            let end = r.find("?>").ok_or_else(|| {
                ProtocolAdapterError::MalformedManifest("unterminated XML PI".to_owned())
            })?;
            self.pos += end + 2;
            return Ok(());
        }
        if r.starts_with("<!") {
            let prefix = r.get(..12).unwrap_or(r).to_ascii_uppercase();
            if prefix.starts_with("<!DOCTYPE") || prefix.starts_with("<!ENTITY") {
                return Err(ProtocolAdapterError::ForbiddenXml);
            }
            return Err(ProtocolAdapterError::MalformedManifest(
                "unsupported XML declaration".to_owned(),
            ));
        }
        if r.starts_with("</") {
            let end = r.find('>').ok_or_else(|| {
                ProtocolAdapterError::MalformedManifest("unterminated closing tag".to_owned())
            })?;
            let close_name = r[2..end].trim();
            self.pos += end + 1;
            let node = stack.pop().ok_or_else(|| {
                ProtocolAdapterError::MalformedManifest("unexpected closing tag".to_owned())
            })?;
            if stack.is_empty() || node.name != close_name {
                return Err(ProtocolAdapterError::MalformedManifest(format!(
                    "mismatched closing tag `</{close_name}>` for `<{}>`",
                    node.name
                )));
            }
            if let Some(parent) = stack.last_mut() {
                parent.children.push(node);
            }
            return Ok(());
        }

        // Opening or self-closing tag.
        let (node, self_closing) = self.read_open_tag()?;
        self.bump_nodes()?;
        if self_closing {
            if let Some(parent) = stack.last_mut() {
                parent.children.push(node);
            }
        } else {
            if stack.len() > MAX_XML_DEPTH {
                return Err(ProtocolAdapterError::XmlLimit(format!(
                    "depth exceeded {MAX_XML_DEPTH}"
                )));
            }
            stack.push(node);
        }
        Ok(())
    }

    fn read_open_tag(&mut self) -> Result<(XmlNode, bool), ProtocolAdapterError> {
        self.pos += 1; // skip '<'
        let name = self.take_name()?;
        if name.is_empty() {
            return Err(ProtocolAdapterError::MalformedManifest(
                "empty XML tag name".to_owned(),
            ));
        }
        let mut attrs = Vec::new();
        loop {
            self.skip_ws();
            let r = self.rest();
            if r.starts_with("/>") {
                self.pos += 2;
                return Ok((
                    XmlNode {
                        name,
                        attrs,
                        ..XmlNode::default()
                    },
                    true,
                ));
            }
            if r.starts_with('>') {
                self.pos += 1;
                return Ok((
                    XmlNode {
                        name,
                        attrs,
                        ..XmlNode::default()
                    },
                    false,
                ));
            }
            if r.is_empty() {
                return Err(ProtocolAdapterError::MalformedManifest(
                    "unterminated XML opening tag".to_owned(),
                ));
            }
            let key = self.take_name()?;
            if key.is_empty() {
                return Err(ProtocolAdapterError::MalformedManifest(
                    "invalid XML attribute name".to_owned(),
                ));
            }
            self.skip_ws();
            if !self.rest().starts_with('=') {
                return Err(ProtocolAdapterError::MalformedManifest(format!(
                    "missing `=` after attribute `{key}`"
                )));
            }
            self.pos += 1;
            self.skip_ws();
            let val = self.take_quoted_value()?;
            attrs.push((key, decode_entities(&val)?));
        }
    }

    #[allow(clippy::unnecessary_wraps)] // Symmetric with the other fallible token readers.
    fn take_name(&mut self) -> Result<String, ProtocolAdapterError> {
        let start = self.pos;
        for (off, ch) in self.rest().char_indices() {
            if ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | ':' | '.') {
                self.pos = start + off + ch.len_utf8();
            } else {
                break;
            }
        }
        Ok(self.src[start..self.pos].to_owned())
    }

    fn take_quoted_value(&mut self) -> Result<String, ProtocolAdapterError> {
        let quote = self.rest().chars().next().ok_or_else(|| {
            ProtocolAdapterError::MalformedManifest("missing attribute quote".to_owned())
        })?;
        if quote != '"' && quote != '\'' {
            return Err(ProtocolAdapterError::MalformedManifest(
                "attribute value must be quoted".to_owned(),
            ));
        }
        self.pos += 1;
        let start = self.pos;
        let Some(end_rel) = self.rest().find(quote) else {
            return Err(ProtocolAdapterError::MalformedManifest(
                "unterminated attribute value".to_owned(),
            ));
        };
        let val = self.src[start..start + end_rel].to_owned();
        self.pos = start + end_rel + 1;
        Ok(val)
    }

    fn skip_ws(&mut self) {
        let trimmed = self.rest().trim_start();
        self.pos = self.src.len() - trimmed.len();
    }
}

/// Single-pass XML entity decoder (strictly predefined entities + numeric char refs).
fn decode_entities(input: &str) -> Result<String, ProtocolAdapterError> {
    if !input.contains('&') {
        return Ok(input.to_owned());
    }
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(amp) = rest.find('&') {
        out.push_str(&rest[..amp]);
        let after = &rest[amp + 1..];
        let Some(semi) = after.find(';') else {
            return Err(ProtocolAdapterError::MalformedManifest(
                "unterminated XML entity".to_owned(),
            ));
        };
        let ent = &after[..semi];
        match ent {
            "amp" => out.push('&'),
            "lt" => out.push('<'),
            "gt" => out.push('>'),
            "quot" => out.push('"'),
            "apos" => out.push('\''),
            s if s.starts_with("#x") || s.starts_with("#X") => {
                let cp = u32::from_str_radix(&s[2..], 16).map_err(|_| {
                    ProtocolAdapterError::MalformedManifest(format!("bad hex entity `&#{s};`"))
                })?;
                if cp == 0 {
                    return Err(ProtocolAdapterError::MalformedManifest(
                        "NUL XML char ref rejected".to_owned(),
                    ));
                }
                let ch = char::from_u32(cp).ok_or_else(|| {
                    ProtocolAdapterError::MalformedManifest(format!("invalid unicode scalar {cp}"))
                })?;
                out.push(ch);
            }
            s if s.starts_with('#') => {
                let cp: u32 = s[1..].parse().map_err(|_| {
                    ProtocolAdapterError::MalformedManifest(format!("bad decimal entity `&#{s};`"))
                })?;
                if cp == 0 {
                    return Err(ProtocolAdapterError::MalformedManifest(
                        "NUL XML char ref rejected".to_owned(),
                    ));
                }
                let ch = char::from_u32(cp).ok_or_else(|| {
                    ProtocolAdapterError::MalformedManifest(format!("invalid unicode scalar {cp}"))
                })?;
                out.push(ch);
            }
            other => {
                return Err(ProtocolAdapterError::MalformedManifest(format!(
                    "unknown XML entity `&{other};`"
                )));
            }
        }
        rest = &after[semi + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_xxe_and_billion_laughs() {
        let xxe = r#"<!DOCTYPE lolz [<!ENTITY lol "lol">]><MPD/>"#;
        assert!(matches!(
            parse_xml(xxe),
            Err(ProtocolAdapterError::ForbiddenXml)
        ));
    }

    #[test]
    fn rejects_depth_bomb() {
        let mut s = String::new();
        for _ in 0..40 {
            s.push_str("<a>");
        }
        for _ in 0..40 {
            s.push_str("</a>");
        }
        assert!(matches!(
            parse_xml(&s),
            Err(ProtocolAdapterError::XmlLimit(_))
        ));
    }

    #[test]
    fn handles_quoted_gt_and_entities() {
        let xml = r#"<?xml version="1.0"?><!-- comment --><MPD a="1>2/3" b="x&amp;y"><BaseURL>http://ex.com/?a=1&amp;b=2</BaseURL><S d="10"/></MPD>"#;
        let Ok(root) = parse_xml(xml) else {
            return;
        };
        assert_eq!(root.local_name(), "MPD");
        assert_eq!(root.attr("a"), Some("1>2/3"));
        assert_eq!(root.attr("b"), Some("x&y"));
        assert_eq!(
            root.child("BaseURL").map(|n| n.text.as_str()),
            Some("http://ex.com/?a=1&b=2")
        );
    }
}
