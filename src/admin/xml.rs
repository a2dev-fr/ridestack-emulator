//! Just enough XML for the ATOM management API: a small tree reader for request bodies
//! and text escaping for the responses. Namespaces are not resolved: lookups go by local name.

#[derive(Debug, Default, PartialEq)]
pub struct Element {
    /// Qualified name as written (`d2p1:ActiveMessageCount`).
    pub name: String,
    pub attributes: Vec<(String, String)>,
    pub children: Vec<Element>,
    pub text: String,
}

fn local(name: &str) -> &str {
    name.rsplit(':').next().unwrap_or(name)
}

impl Element {
    pub fn local_name(&self) -> &str {
        local(&self.name)
    }

    pub fn child(&self, name: &str) -> Option<&Element> {
        self.children.iter().find(|c| c.local_name() == name)
    }

    pub fn children_named<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a Element> + 'a {
        self.children.iter().filter(move |c| c.local_name() == name)
    }

    pub fn child_text(&self, name: &str) -> Option<&str> {
        self.child(name).map(|c| c.text.as_str())
    }

    /// The `xsi:type` of an element, whatever its prefix, without the prefix of its value
    /// (`l28:string` → `string`).
    pub fn type_attribute(&self) -> Option<&str> {
        self.attributes
            .iter()
            .find(|(k, _)| local(k) == "type" && !k.starts_with("xmlns"))
            .map(|(_, v)| local(v))
    }
}

pub fn escape(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            _ => out.push(c),
        }
    }
    out
}

fn unescape(text: &str) -> Result<String, String> {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(at) = rest.find('&') {
        out.push_str(&rest[..at]);
        let end = rest[at..].find(';').ok_or("unterminated entity")? + at;
        let entity = &rest[at + 1..end];
        let decoded = match entity {
            "amp" => '&',
            "lt" => '<',
            "gt" => '>',
            "quot" => '"',
            "apos" => '\'',
            _ => {
                let code = if let Some(hex) = entity.strip_prefix("#x").or_else(|| entity.strip_prefix("#X")) {
                    u32::from_str_radix(hex, 16).ok()
                } else if let Some(dec) = entity.strip_prefix('#') {
                    dec.parse().ok()
                } else {
                    None
                };
                code.and_then(char::from_u32)
                    .ok_or_else(|| format!("unknown entity &{entity};"))?
            }
        };
        out.push(decoded);
        rest = &rest[end + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

/// Parses a document and returns its root element.
pub fn parse(input: &str) -> Result<Element, String> {
    let mut parser = Parser {
        s: input.trim_start_matches('\u{feff}'),
        pos: 0,
    };
    parser.skip_misc()?;
    let root = parser.element()?;
    parser.skip_misc()?;
    if parser.pos != parser.s.len() {
        return Err("content after the root element".into());
    }
    Ok(root)
}

struct Parser<'a> {
    s: &'a str,
    pos: usize,
}

impl Parser<'_> {
    fn rest(&self) -> &str {
        &self.s[self.pos..]
    }

    fn skip_ws(&mut self) {
        let trimmed = self.rest().trim_start();
        self.pos = self.s.len() - trimmed.len();
    }

    fn skip_past(&mut self, end: &str) -> Result<(), String> {
        let at = self.rest().find(end).ok_or_else(|| format!("missing {end}"))?;
        self.pos += at + end.len();
        Ok(())
    }

    /// Declarations, processing instructions, comments and white space between elements.
    fn skip_misc(&mut self) -> Result<(), String> {
        loop {
            self.skip_ws();
            if self.rest().starts_with("<?") {
                self.skip_past("?>")?;
            } else if self.rest().starts_with("<!--") {
                self.skip_past("-->")?;
            } else if self.rest().starts_with("<!DOCTYPE") {
                self.skip_past(">")?;
            } else {
                return Ok(());
            }
        }
    }

    fn name(&mut self) -> Result<String, String> {
        let len = self
            .rest()
            .find(|c: char| c.is_whitespace() || matches!(c, '>' | '/' | '='))
            .unwrap_or(self.rest().len());
        if len == 0 {
            return Err(format!("expected a name at {}", self.pos));
        }
        let name = self.rest()[..len].to_string();
        self.pos += len;
        Ok(name)
    }

    fn element(&mut self) -> Result<Element, String> {
        if !self.rest().starts_with('<') {
            return Err(format!("expected an element at {}", self.pos));
        }
        self.pos += 1;
        let mut element = Element {
            name: self.name()?,
            ..Default::default()
        };
        loop {
            self.skip_ws();
            if self.rest().starts_with("/>") {
                self.pos += 2;
                return Ok(element);
            }
            if self.rest().starts_with('>') {
                self.pos += 1;
                break;
            }
            let key = self.name()?;
            self.skip_ws();
            if !self.rest().starts_with('=') {
                return Err(format!("expected = after {key}"));
            }
            self.pos += 1;
            self.skip_ws();
            let quote = self.rest().chars().next().ok_or("unexpected end")?;
            if quote != '"' && quote != '\'' {
                return Err(format!("expected a quoted value for {key}"));
            }
            self.pos += 1;
            let end = self.rest().find(quote).ok_or("unterminated attribute")?;
            let value = unescape(&self.rest()[..end])?;
            self.pos += end + 1;
            element.attributes.push((key, value));
        }
        loop {
            if self.rest().starts_with("</") {
                self.pos += 2;
                let name = self.name()?;
                if name != element.name {
                    return Err(format!("</{name}> closes <{}>", element.name));
                }
                self.skip_ws();
                if !self.rest().starts_with('>') {
                    return Err("expected >".into());
                }
                self.pos += 1;
                return Ok(element);
            } else if self.rest().starts_with("<![CDATA[") {
                self.pos += 9;
                let end = self.rest().find("]]>").ok_or("unterminated CDATA")?;
                element.text.push_str(&self.rest()[..end]);
                self.pos += end + 3;
            } else if self.rest().starts_with("<!--") {
                self.skip_past("-->")?;
            } else if self.rest().starts_with("<?") {
                self.skip_past("?>")?;
            } else if self.rest().starts_with('<') {
                element.children.push(self.element()?);
            } else {
                let end = self.rest().find('<').ok_or("unexpected end of document")?;
                element.text.push_str(&unescape(&self.rest()[..end])?);
                self.pos += end;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_an_atom_request() {
        let doc = r#"<?xml version="1.0" encoding="utf-8"?>
<entry xmlns="http://www.w3.org/2005/Atom"><updated>2026-10-26T10:00:00.000Z</updated>
  <content type="application/xml">
    <QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect" xmlns:i="http://www.w3.org/2001/XMLSchema-instance">
      <LockDuration>PT30S</LockDuration>
      <UserMetadata>a &amp; b &lt;c&gt; &#233;</UserMetadata>
      <!-- note -->
      <AuthorizationRules/>
    </QueueDescription>
  </content>
</entry>"#;
        let root = parse(doc).unwrap();
        assert_eq!(root.local_name(), "entry");
        let content = root.child("content").unwrap();
        assert_eq!(content.attributes[0], ("type".into(), "application/xml".into()));
        let queue = &content.children[0];
        assert_eq!(queue.local_name(), "QueueDescription");
        assert_eq!(queue.child_text("LockDuration"), Some("PT30S"));
        assert_eq!(queue.child_text("UserMetadata"), Some("a & b <c> é"));
        assert!(queue.child("AuthorizationRules").is_some());
    }

    #[test]
    fn type_attributes_drop_prefixes() {
        let root = parse(r#"<Value p4:type="l28:string" xmlns:l28="x" xmlns:p4="y">v</Value>"#).unwrap();
        assert_eq!(root.type_attribute(), Some("string"));
        assert_eq!(root.text, "v");
        let filter =
            parse(r#"<Filter i:type="SqlFilter"><SqlExpression><![CDATA[a < 1]]></SqlExpression></Filter>"#).unwrap();
        assert_eq!(filter.type_attribute(), Some("SqlFilter"));
        assert_eq!(filter.child_text("SqlExpression"), Some("a < 1"));
    }

    #[test]
    fn malformed_documents_are_errors() {
        assert!(parse("<a><b></a>").is_err());
        assert!(parse("<a>").is_err());
        assert!(parse("<a x=1/>").is_err());
        assert!(parse("<a/><b/>").is_err());
    }

    #[test]
    fn escape_round_trips() {
        let text = r#"<"it's" & more>"#;
        assert_eq!(unescape(&escape(text)).unwrap(), text);
    }
}
