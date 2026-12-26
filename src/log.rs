use std::fmt::Write;

#[derive(Clone, Copy, Debug, Default, PartialEq, PartialOrd)]
pub enum Level {
    Debug,
    #[default]
    Info,
    Warn,
    Error,
    Off,
}

impl Level {
    pub fn parse(text: &str) -> Option<Self> {
        Some(match text {
            "debug" => Self::Debug,
            "info" => Self::Info,
            "warn" => Self::Warn,
            "error" => Self::Error,
            "off" => Self::Off,
            _ => return None,
        })
    }

    fn name(self) -> &'static str {
        match self {
            Self::Debug => "debug",
            Self::Info => "info",
            Self::Warn => "warn",
            Self::Error => "error",
            Self::Off => "off",
        }
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Log(pub Level);

impl Log {
    pub fn debug(self, text: impl FnOnce() -> String) {
        self.write(Level::Debug, text);
    }

    pub fn info(self, text: impl FnOnce() -> String) {
        self.write(Level::Info, text);
    }

    pub fn error(self, text: impl FnOnce() -> String) {
        self.write(Level::Error, text);
    }

    pub fn warn(self, text: impl FnOnce() -> String) {
        self.write(Level::Warn, text);
    }

    fn write(self, level: Level, text: impl FnOnce() -> String) {
        if level >= self.0 {
            println!("{}: {}", level.name(), escaped(&text()));
        }
    }
}

pub fn escaped(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for character in text.chars() {
        if character.is_control() || matches!(character, '\u{2028}' | '\u{2029}' | '\u{202a}'..='\u{202e}') {
            let _ = write!(out, "\\u{:04x}", character as u32);
        } else {
            out.push(character);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn player_text_cannot_fake_a_log_line() {
        assert_eq!(escaped("a\nerror: \u{1b}[31m☁"), "a\\u000aerror: \\u001b[31m☁");
    }
}
