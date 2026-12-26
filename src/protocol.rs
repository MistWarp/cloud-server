use serde::de::{Deserialize, Deserializer, IgnoredAny, MapAccess, Visitor};
use serde_json::value::RawValue;
use std::borrow::Cow;
use std::fmt;

pub const GENERIC: u16 = 4000;
pub const USERNAME: u16 = 4002;
pub const OVERLOADED: u16 = 4003;
pub const UNAVAILABLE: u16 = 4004;
pub const SECURITY: u16 = 4005;
pub const IDENTIFY: u16 = 4006;

pub const PROTOCOL_ERROR: u16 = 1002;
pub const INVALID_TEXT: u16 = 1007;
pub const TOO_BIG: u16 = 1009;
pub const SERVER_ERROR: u16 = 1011;
pub const RESTARTING: u16 = 1012;
pub const TRY_AGAIN: u16 = 1013;

pub const MAX_MESSAGE: usize = 1024 * 1024;
pub const MAX_FRAME_OUT: usize = 128 * 1024;
pub const MAX_VALUE: usize = 100_000;
pub const MAX_NAME: usize = 1024;
pub const MAX_ROOM_ID: usize = 1000;
pub const MAX_USERNAME: usize = 20;

#[derive(Default)]
pub struct Fields<'a> {
    pub method: Option<&'a RawValue>,
    pub project_id: Option<&'a RawValue>,
    pub user: Option<&'a RawValue>,
    pub name: Option<&'a RawValue>,
    pub value: Option<&'a RawValue>,
}

impl<'de> Deserialize<'de> for Fields<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Object;

        impl<'de> Visitor<'de> for Object {
            type Value = Fields<'de>;

            fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
                formatter.write_str("an object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Fields<'de>, A::Error> {
                let mut fields = Fields::default();
                while let Some(key) = map.next_key::<Cow<'de, str>>()? {
                    let slot = match key.as_ref() {
                        "method" => &mut fields.method,
                        "project_id" => &mut fields.project_id,
                        "user" => &mut fields.user,
                        "name" => &mut fields.name,
                        "value" => &mut fields.value,
                        _ => {
                            map.next_value::<IgnoredAny>()?;
                            continue;
                        }
                    };
                    *slot = Some(map.next_value()?);
                }
                Ok(fields)
            }
        }

        deserializer.deserialize_map(Object)
    }
}

pub fn text(raw: Option<&RawValue>) -> Option<String> {
    raw.filter(|raw| raw.get().starts_with('"')).and_then(|raw| serde_json::from_str(raw.get()).ok())
}

#[derive(Debug, PartialEq)]
pub enum Request {
    Join { room: String, user: String },
    Set { name: String, value: String },
    IgnoredValue,
    Nothing,
}

pub fn parse_fields(text: &str) -> Option<Fields<'_>> {
    serde_json::from_str(text).ok()
}

pub fn interpret(fields: &Fields) -> Result<Request, u16> {
    match text(fields.method).as_deref() {
        Some("handshake") => {
            let room = room_id(fields.project_id).ok_or(UNAVAILABLE)?;
            let user = text(fields.user).filter(|user| valid_username(user)).ok_or(USERNAME)?;
            Ok(Request::Join { room, user: if generated_username(&user) { "player".into() } else { user } })
        }
        Some("set" | "create") => {
            let name = text(fields.name).filter(|name| valid_name(name)).ok_or(GENERIC)?;
            Ok(value(fields.value).map_or(Request::IgnoredValue, |value| Request::Set { name, value }))
        }
        Some("rename" | "delete") => Ok(Request::Nothing),
        _ => Err(GENERIC),
    }
}

pub fn room_id(raw: Option<&RawValue>) -> Option<String> {
    let id = match text(raw) {
        Some(id) => id,
        None => number(raw?.get())?,
    };
    valid_room_id(&id).then_some(id)
}

pub fn valid_room_id(id: &str) -> bool {
    !id.is_empty() && id.len() < MAX_ROOM_ID * 3 && id.encode_utf16().count() < MAX_ROOM_ID
}

pub fn valid_username(user: &str) -> bool {
    (1..=MAX_USERNAME).contains(&user.len())
        && user.bytes().all(|byte| byte.is_ascii_alphanumeric() || b"_-.".contains(&byte))
}

pub fn generated_username(user: &str) -> bool {
    if user == "player" || user == "scratchattach" {
        return true;
    }
    (7..=15).contains(&user.len())
        && user.as_bytes()[..6].eq_ignore_ascii_case(b"player")
        && user.bytes().skip(6).all(|byte| byte.is_ascii_digit())
}

pub fn valid_name(name: &str) -> bool {
    name.len() <= MAX_NAME * 3
        && name.encode_utf16().count() <= MAX_NAME
        && ["☁ ", ":cloud: "].iter().any(|prefix| name.len() > prefix.len() && name.starts_with(prefix))
}

pub fn value(raw: Option<&RawValue>) -> Option<String> {
    let raw = raw?;
    if raw.get().starts_with('"') {
        let plain = raw.get().trim_matches('"');
        if raw.get().len() == plain.len() + 2 && valid_value(plain) {
            return Some(raw.get().to_owned());
        }
        let text = text(Some(raw)).filter(|text| valid_value(text))?;
        return Some(format!("\"{text}\""));
    }
    number(raw.get())
}

fn count(bytes: &[u8], wanted: impl Fn(u8) -> bool) -> usize {
    let in_part = |part: &[u8]| part.iter().fold(0u8, |count, byte| count + u8::from(wanted(*byte)));
    bytes.chunks(usize::from(u8::MAX)).map(|part| usize::from(in_part(part))).sum()
}

pub fn valid_value(text: &str) -> bool {
    if text.is_empty() {
        return true;
    }
    let number = text.strip_prefix('-').unwrap_or(text).as_bytes();
    if text.len() > MAX_VALUE {
        return false;
    }
    let digits = count(number, |byte| byte.is_ascii_digit());
    let dots = count(number, |byte| byte == b'.');
    digits > 0 && dots <= 1 && digits + dots == number.len()
}

fn number(raw: &str) -> Option<String> {
    raw.starts_with(|first: char| first == '-' || first.is_ascii_digit())
        .then(|| raw.parse::<f64>().ok())
        .flatten()
        .filter(|number| number.is_finite())
        .map(javascript_number)
}

pub fn javascript_number(number: f64) -> String {
    if number == 0.0 {
        return "0".into();
    }
    let sign = if number < 0.0 { "-" } else { "" };
    let scientific = format!("{:e}", number.abs());
    let (mantissa, exponent) = scientific.split_once('e').expect("scientific notation has an exponent");
    let digits = mantissa.replace('.', "");
    let point = exponent.parse::<i32>().expect("the exponent is a number") + 1;
    let count = digits.len() as i32;
    let body = if count <= point && point <= 21 {
        digits + &"0".repeat((point - count) as usize)
    } else if 0 < point && point <= 21 {
        let (whole, rest) = digits.split_at(point as usize);
        format!("{whole}.{rest}")
    } else if -6 < point && point <= 0 {
        format!("0.{}{digits}", "0".repeat(-point as usize))
    } else {
        let (first, rest) = digits.split_at(1);
        let dot = if rest.is_empty() { "" } else { "." };
        let plus = if point > 0 { "+" } else { "" };
        format!("{first}{dot}{rest}e{plus}{}", point - 1)
    };
    format!("{sign}{body}")
}

pub fn quoted(text: &str) -> String {
    serde_json::to_string(text).expect("strings always encode")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(line: &str) -> Result<Request, u16> {
        interpret(&parse_fields(line).ok_or(GENERIC)?)
    }

    fn set(value: &str) -> Result<Request, u16> {
        parse(&format!(r#"{{"method":"set","name":"☁ a","value":{value}}}"#))
    }

    fn kept(value: &str) -> Result<Request, u16> {
        Ok(Request::Set { name: "☁ a".into(), value: value.into() })
    }

    #[test]
    fn reads_what_the_player_sends() {
        let join = |room: &str, user: &str| Ok(Request::Join { room: room.into(), user: user.into() });
        assert_eq!(parse(r#"{"method":"handshake","user":"ab","project_id":"p1"}"#), join("p1", "ab"));
        assert_eq!(parse(r#"{"method":"handshake","user":"a.b","project_id":123.0}"#), join("123", "a.b"));
        assert_eq!(parse(r#"{"method":"handshake","user":"Player1234","project_id":"p1"}"#), join("p1", "player"));
        assert_eq!(parse(r#"{"method":"rename","name":"☁ a","new_name":"☁ b"}"#), Ok(Request::Nothing));
        assert_eq!(parse(r#"{"method":"delete"}"#), Ok(Request::Nothing));
        assert_eq!(parse(r#"{"method":"create","name":"☁ a","value":1}"#), kept("1"));
        assert_eq!(parse(r#"{"value":1,"method":"set","name":"no","name":"☁ a","value":2}"#), kept("2"));
    }

    #[test]
    fn values_are_kept_as_javascript_writes_them() {
        for (sent, stored) in [
            ("\"\"", "\"\""),
            ("\"-1.5\"", "\"-1.5\""),
            ("\".5\"", "\".5\""),
            ("\"5.\"", "\"5.\""),
            ("\"\\u0031\"", "\"1\""),
            ("-0", "0"),
            ("1.50", "1.5"),
            ("1e21", "1e+21"),
            ("123456789012345680000", "123456789012345680000"),
            ("0.000001", "0.000001"),
            ("0.0000001", "1e-7"),
            ("1.25e-9", "1.25e-9"),
            ("-1.5e300", "-1.5e+300"),
            ("5e-324", "5e-324"),
        ] {
            assert_eq!(set(sent), kept(stored), "{sent}");
        }
        let longest = "9".repeat(MAX_VALUE);
        assert_eq!(set(&format!("\"{longest}\"")), kept(&format!("\"{longest}\"")));
    }

    #[test]
    fn values_that_are_not_numbers_are_ignored() {
        for value in ["\"hello\"", "true", "null", "[1]", "{}", "\"-\"", "\".\"", "\"1.2.3\"", "\"1e5\"", "1e400"] {
            assert_eq!(set(value), Ok(Request::IgnoredValue), "{value}");
        }
        assert_eq!(set(&format!("\"{}\"", "9".repeat(MAX_VALUE + 1))), Ok(Request::IgnoredValue));
        assert_eq!(parse(r#"{"method":"set","name":"☁ a"}"#), Ok(Request::IgnoredValue));
    }

    #[test]
    fn mistakes_get_turbowarps_close_codes() {
        for (line, code) in [
            ("nonsense", GENERIC),
            ("[]", GENERIC),
            ("{}", GENERIC),
            (r#"{"method":"explode"}"#, GENERIC),
            (r#"{"method":5}"#, GENERIC),
            (r#"{"method":"set","name":"score","value":"1"}"#, GENERIC),
            (r#"{"method":"set","name":"☁ ","value":"1"}"#, GENERIC),
            (r#"{"method":"set","value":"1"}"#, GENERIC),
            (r#"{"method":"handshake","user":"ab"}"#, UNAVAILABLE),
            (r#"{"method":"handshake","user":"ab","project_id":""}"#, UNAVAILABLE),
            (r#"{"method":"handshake","user":"ab","project_id":null}"#, UNAVAILABLE),
            (r#"{"method":"handshake","user":"two words","project_id":"p1"}"#, USERNAME),
            (r#"{"method":"handshake","user":"","project_id":"p1"}"#, USERNAME),
            (r#"{"method":"handshake","user":"123456789012345678901","project_id":"p1"}"#, USERNAME),
            (r#"{"method":"handshake","project_id":"p1"}"#, USERNAME),
        ] {
            assert_eq!(parse(line), Err(code), "{line}");
        }
    }

    #[test]
    fn name_limits_count_the_way_javascript_does() {
        assert!(valid_name(&format!("☁ {}", "a".repeat(1022))));
        assert!(!valid_name(&format!("☁ {}", "a".repeat(1023))));
        assert!(!valid_name(&format!("☁ {}", "😀".repeat(512))));
        assert!(valid_name(":cloud: a"));
        assert!(valid_room_id(&"a".repeat(999)));
        assert!(!valid_room_id(&"a".repeat(1000)));
        assert!(!valid_room_id(&"😀".repeat(500)));
    }

    #[test]
    fn deep_nesting_is_refused_without_overflowing() {
        let deep = format!(r#"{{"method":"set","x":{}{}}}"#, "[".repeat(400_000), "]".repeat(400_000));
        let _ = parse(&deep);
        let deep = format!(r#"{{"method":"set","name":"☁ a","value":{}{}}}"#, "[".repeat(400_000), "]".repeat(400_000));
        let _ = parse(&deep);
    }
}
