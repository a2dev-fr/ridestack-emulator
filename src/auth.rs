//! Shared access signatures, checked as Service Bus checks them: a token
//! `SharedAccessSignature sr=<resource>&sig=<signature>&se=<expiry>&skn=<policy>` is valid when
//! its signature is the HMAC-SHA256, with the policy's key, of `sr` (as written in the token),
//! a line feed and `se`, and `se` is not past. It grants the policy's rights (Manage, Send,
//! Listen) on its resource and everything under it.

use crate::admin::http::percent_decode;

/// Rights of a policy; Manage includes Send and Listen.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Rights {
    pub manage: bool,
    pub send: bool,
    pub listen: bool,
}

impl Rights {
    pub const MANAGE: Rights = Rights {
        manage: true,
        send: true,
        listen: true,
    };
    pub const SEND: Rights = Rights {
        manage: false,
        send: true,
        listen: false,
    };
    pub const LISTEN: Rights = Rights {
        manage: false,
        send: false,
        listen: true,
    };

    /// `Manage`, `Send`, `Listen`, comma-separated.
    pub fn parse(text: &str) -> Result<Self, String> {
        let mut rights = Rights::default();
        for part in text.split(',').map(str::trim).filter(|p| !p.is_empty()) {
            match part.to_ascii_lowercase().as_str() {
                "manage" => rights = Rights::MANAGE,
                "send" => rights.send = true,
                "listen" => rights.listen = true,
                _ => return Err(format!("unknown right '{part}' (Manage, Send or Listen)")),
            }
        }
        Ok(rights)
    }

    pub fn includes(self, needed: Rights) -> bool {
        (!needed.manage || self.manage) && (!needed.send || self.send) && (!needed.listen || self.listen)
    }

    pub fn names(self) -> String {
        let mut names = Vec::new();
        if self.manage {
            names.push("Manage");
        }
        if self.send {
            names.push("Send");
        }
        if self.listen {
            names.push("Listen");
        }
        names.join(", ")
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Policy {
    pub name: String,
    pub key: String,
    pub rights: Rights,
}

/// The emulator's policies; with `enabled` off every token is accepted with every right.
#[derive(Clone, Debug)]
pub struct Auth {
    pub enabled: bool,
    pub policies: Vec<Policy>,
}

/// The key every emulator connection string carries.
pub const DEFAULT_KEY: &str = "SAS_KEY_VALUE";
pub const DEFAULT_POLICY: &str = "RootManageSharedAccessKey";

impl Default for Auth {
    /// Open: what tests and embedders get unless they ask for checks.
    fn default() -> Self {
        Self {
            enabled: false,
            policies: Vec::new(),
        }
    }
}

impl Auth {
    /// Checks on, with `RootManageSharedAccessKey` (key `SAS_KEY_VALUE`) and `extra`.
    pub fn with_policies(extra: Vec<Policy>) -> Self {
        let mut policies = vec![Policy {
            name: DEFAULT_POLICY.into(),
            key: DEFAULT_KEY.into(),
            rights: Rights::MANAGE,
        }];
        policies.extend(extra);
        Self {
            enabled: true,
            policies,
        }
    }

    /// `name=key:Rights;name=key:Rights`, e.g. `Sender=s3cret:Send;Reader=r3ad:Listen`.
    pub fn parse_policies(text: &str) -> Result<Vec<Policy>, String> {
        text.split(';')
            .map(str::trim)
            .filter(|p| !p.is_empty())
            .map(|spec| {
                let (name, rest) = spec
                    .split_once('=')
                    .ok_or_else(|| format!("'{spec}': expected name=key:Rights"))?;
                let (key, rights) = rest
                    .rsplit_once(':')
                    .ok_or_else(|| format!("'{spec}': expected name=key:Rights"))?;
                Ok(Policy {
                    name: name.trim().to_string(),
                    key: key.to_string(),
                    rights: Rights::parse(rights)?,
                })
            })
            .collect()
    }

    fn policy(&self, name: &str) -> Option<&Policy> {
        self.policies.iter().find(|p| p.name == name)
    }

    /// Checks a token; the grant covers the token's resource.
    pub fn validate(&self, token: &str, now_s: i64) -> Result<Grant, String> {
        if !self.enabled {
            return Ok(Grant::everything());
        }
        let fields = token
            .trim()
            .strip_prefix("SharedAccessSignature ")
            .ok_or("Only shared access signatures are accepted.")?;
        let mut sr = None;
        let mut sig = None;
        let mut se = None;
        let mut skn = None;
        for pair in fields.split('&') {
            let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
            match k {
                "sr" => sr = Some(v),
                "sig" => sig = Some(v),
                "se" => se = Some(v),
                "skn" => skn = Some(v),
                _ => {}
            }
        }
        let (Some(sr), Some(sig), Some(se), Some(skn)) = (sr, sig, se, skn) else {
            return Err("The token lacks sr, sig, se or skn.".into());
        };
        let name = percent_decode(skn, false);
        let policy = self
            .policy(&name)
            .ok_or_else(|| format!("The policy '{name}' does not exist."))?;
        let expected = hmac_sha256(policy.key.as_bytes(), format!("{sr}\n{se}").as_bytes());
        let given = crate::base64::decode(&percent_decode(sig, false)).map_err(|_| "The signature is not base64.")?;
        if !constant_time_eq(&expected, &given) {
            return Err(format!("The signature does not match the key of '{name}'."));
        }
        let expires_s: i64 = se.parse().map_err(|_| "The expiry is not a number.")?;
        if expires_s <= now_s {
            return Err("The token has expired.".into());
        }
        Ok(Grant {
            scope: resource_path(&percent_decode(sr, false)),
            rights: policy.rights,
            expires_s,
        })
    }

    /// SASL PLAIN with a policy name and its key: every right of the policy, everywhere.
    pub fn plain(&self, user: &str, password: &str) -> Option<Grant> {
        if !self.enabled {
            return Some(Grant::everything());
        }
        let policy = self.policy(user)?;
        constant_time_eq(policy.key.as_bytes(), password.as_bytes()).then(|| Grant {
            scope: String::new(),
            rights: policy.rights,
            expires_s: i64::MAX,
        })
    }
}

/// What a valid token or SASL login allows.
#[derive(Clone, Debug, PartialEq)]
pub struct Grant {
    /// Entity path the grant covers, with everything under it; empty for the namespace.
    pub scope: String,
    pub rights: Rights,
    pub expires_s: i64,
}

impl Grant {
    pub fn everything() -> Self {
        Self {
            scope: String::new(),
            rights: Rights::MANAGE,
            expires_s: i64::MAX,
        }
    }

    /// Narrows a grant to the audience a token was put for, which must be under its scope.
    pub fn for_audience(self, audience: &str) -> Result<Self, String> {
        let audience = resource_path(audience);
        if !covers(&self.scope, &audience) {
            return Err(format!("The token is for '{}', not '{audience}'.", self.scope));
        }
        Ok(Self {
            scope: audience,
            ..self
        })
    }

    pub fn allows(&self, path: &str, needed: Rights, now_s: i64) -> bool {
        self.expires_s > now_s && self.rights.includes(needed) && covers(&self.scope, path)
    }
}

/// `sb://host:port/orders/` or `https://host/orders?api-version=2021-05` → `orders`,
/// lower-case for comparisons. The admin client signs the whole request URL.
pub fn resource_path(resource: &str) -> String {
    let without_query = resource.split('?').next().unwrap_or(resource);
    crate::broker::entity_path(without_query).to_ascii_lowercase()
}

/// A scope covers itself and the paths under it.
fn covers(scope: &str, path: &str) -> bool {
    let path = path.to_ascii_lowercase();
    scope.is_empty() || path == scope || path.starts_with(&format!("{scope}/"))
}

/// The rights of all live grants on a path, combined.
pub fn rights_on(grants: &[Grant], path: &str, now_s: i64) -> Rights {
    grants
        .iter()
        .filter(|g| g.expires_s > now_s && covers(&g.scope, path))
        .fold(Rights::default(), |acc, g| Rights {
            manage: acc.manage || g.rights.manage,
            send: acc.send || g.rights.send,
            listen: acc.listen || g.rights.listen,
        })
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// `encodeURIComponent`, as the JavaScript SDK encodes token fields.
pub fn uri_encode(text: &str) -> String {
    let mut out = String::new();
    for b in text.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.!~*'()".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// A token as the SDKs make one: for tests and tools.
pub fn sign(policy: &str, key: &str, resource: &str, expires_s: i64) -> String {
    let sr = uri_encode(resource);
    let sig = crate::base64::encode(&hmac_sha256(key.as_bytes(), format!("{sr}\n{expires_s}").as_bytes()));
    format!(
        "SharedAccessSignature sr={sr}&sig={}&se={expires_s}&skn={}",
        uri_encode(&sig),
        uri_encode(policy)
    )
}

const K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5, 0xd807aa98,
    0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786,
    0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8,
    0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13,
    0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819,
    0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a,
    0x5b9cca4f, 0x682e6ff3, 0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
    0xc67178f2,
];

pub fn sha256(data: &[u8]) -> [u8; 32] {
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
    ];
    let mut message = data.to_vec();
    let bit_len = (data.len() as u64).wrapping_mul(8);
    message.push(0x80);
    while message.len() % 64 != 56 {
        message.push(0);
    }
    message.extend_from_slice(&bit_len.to_be_bytes());
    for block in message.chunks(64) {
        let mut w = [0u32; 64];
        for (i, word) in block.chunks(4).enumerate() {
            w[i] = u32::from_be_bytes([word[0], word[1], word[2], word[3]]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16].wrapping_add(s0).wrapping_add(w[i - 7]).wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ (!e & g);
            let t1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        for (x, y) in h.iter_mut().zip([a, b, c, d, e, f, g, hh]) {
            *x = x.wrapping_add(y);
        }
    }
    let mut out = [0u8; 32];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

pub fn hmac_sha256(key: &[u8], message: &[u8]) -> [u8; 32] {
    let mut block = [0u8; 64];
    if key.len() > 64 {
        block[..32].copy_from_slice(&sha256(key));
    } else {
        block[..key.len()].copy_from_slice(key);
    }
    let mut inner = block.iter().map(|b| b ^ 0x36).collect::<Vec<u8>>();
    inner.extend_from_slice(message);
    let mut outer = block.iter().map(|b| b ^ 0x5c).collect::<Vec<u8>>();
    outer.extend_from_slice(&sha256(&inner));
    sha256(&outer)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    #[test]
    fn sha256_and_hmac_vectors() {
        assert_eq!(
            hex(&sha256(b"abc")),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(
            hex(&sha256(b"")),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        // RFC 4231, test cases 2 and 6 (a key longer than a block).
        assert_eq!(
            hex(&hmac_sha256(b"Jefe", b"what do ya want for nothing?")),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
        assert_eq!(
            hex(&hmac_sha256(
                &[0xaa; 131],
                b"Test Using Larger Than Block-Size Key - Hash Key First"
            )),
            "60e431591ee0b67f0d8a26aacbf5b77f8e0bc6213728c5140546040f0ee37f54"
        );
    }

    fn auth() -> Auth {
        Auth::with_policies(Auth::parse_policies("Sender=s3cret:Send;Reader=r3ad:Listen").unwrap())
    }

    #[test]
    fn tokens_are_checked_like_service_bus() {
        let a = auth();
        let token = sign(DEFAULT_POLICY, DEFAULT_KEY, "sb://127.0.0.1:5682/orders", 2_000);
        let grant = a.validate(&token, 1_000).unwrap();
        assert_eq!(grant.scope, "orders");
        assert!(grant.allows("orders/$DeadLetterQueue", Rights::LISTEN, 1_000));
        assert!(!grant.allows("payments", Rights::SEND, 1_000));
        assert!(a.validate(&token, 2_000).unwrap_err().contains("expired"));
        let forged = sign(DEFAULT_POLICY, "guess", "sb://127.0.0.1:5682/orders", 2_000);
        assert!(a.validate(&forged, 1_000).unwrap_err().contains("signature"));
        assert!(a.validate(&sign("Nobody", "x", "sb://h/", 2_000), 1_000).is_err());
        assert!(a.validate("Bearer eyJ...", 1_000).is_err());

        let namespace = a
            .validate(&sign("Sender", "s3cret", "sb://127.0.0.1:5682/", 2_000), 0)
            .unwrap();
        assert!(namespace.allows("anything/Subscriptions/s", Rights::SEND, 0));
        assert!(
            !namespace.allows("anything", Rights::LISTEN, 0),
            "a Send policy can't listen"
        );
        let narrowed = namespace.clone().for_audience("sb://127.0.0.1:5682/orders").unwrap();
        assert_eq!(narrowed.scope, "orders");
        let orders_only = a.validate(&token, 0).unwrap();
        assert!(orders_only.for_audience("sb://127.0.0.1:5682/payments").is_err());
    }

    #[test]
    fn a_dotnet_style_token_with_lower_case_escapes_checks_too() {
        // .NET's HttpUtility.UrlEncode writes %3a and %2f: the signature covers sr as written.
        let sr = "sb%3a%2f%2f127.0.0.1%3a5682%2forders";
        let sig = crate::base64::encode(&hmac_sha256(DEFAULT_KEY.as_bytes(), format!("{sr}\n9999").as_bytes()));
        let token = format!(
            "SharedAccessSignature sr={sr}&sig={}&se=9999&skn={DEFAULT_POLICY}",
            uri_encode(&sig)
        );
        assert_eq!(auth().validate(&token, 0).unwrap().scope, "orders");
    }

    #[test]
    fn policies_rights_and_plain_logins() {
        assert_eq!(
            Rights::parse("Send, Listen").unwrap(),
            Rights {
                manage: false,
                send: true,
                listen: true
            }
        );
        assert!(Rights::parse("Write").is_err());
        assert!(Auth::parse_policies("broken").is_err());
        let a = auth();
        assert_eq!(a.plain("Reader", "r3ad").unwrap().rights, Rights::LISTEN);
        assert!(a.plain("Reader", "wrong").is_none());
        let open = Auth::default();
        assert_eq!(open.validate("anything", 0).unwrap(), Grant::everything());
        let grants = vec![a.plain("Reader", "r3ad").unwrap(), a.plain("Sender", "s3cret").unwrap()];
        assert_eq!(
            rights_on(&grants, "orders", 0),
            Rights {
                manage: false,
                send: true,
                listen: true
            }
        );
    }
}
