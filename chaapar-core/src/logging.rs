/* logging.rs
 *
 * Author: M.R.Siavash Katebzadeh <mr@katebzadeh.xyz>
 * Keywords: Rust
 * Version: 0.0.1
 *
 * This program is free software; you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

use spdlog::prelude::*;
use spdlog::{default_logger, LevelFilter};

pub use spdlog::Level;

pub fn init(level: Level) {
    default_logger().set_level_filter(LevelFilter::MoreSevereEqual(level));
}

pub fn level_from_verbosity(verbose: u8) -> Level {
    match verbose {
        0 => Level::Info,
        1 => Level::Debug,
        _ => Level::Trace,
    }
}

fn format_event(component: &str, event: &str, fields: &[(&str, String)]) -> String {
    let mut output = format!(
        "component={} event={}",
        format_field_value(component),
        format_field_value(event)
    );
    for (key, value) in fields {
        output.push(' ');
        output.push_str(&format_field_key(key));
        output.push('=');
        output.push_str(&format_field_value(value));
    }
    output
}

fn format_field_key(key: &str) -> String {
    if key.is_empty() {
        return "\"\"".to_owned();
    }
    format_field_value(key)
}

fn format_field_value(value: &str) -> String {
    if value.chars().all(|ch| {
        !ch.is_whitespace()
            && !ch.is_control()
            && !matches!(ch, '\u{2028}' | '\u{2029}' | '=' | '"' | '\\')
    }) {
        return value.to_owned();
    }
    let mut escaped = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '\\' => escaped.push_str("\\\\"),
            '"' => escaped.push_str("\\\""),
            '\n' => escaped.push_str("\\n"),
            '\r' => escaped.push_str("\\r"),
            '\t' => escaped.push_str("\\t"),
            ch if ch.is_control() || matches!(ch, '\u{2028}' | '\u{2029}') => {
                escaped.push_str(&format!("\\u{{{:x}}}", ch as u32));
            }
            ch => escaped.push(ch),
        }
    }
    format!("\"{escaped}\"")
}

#[derive(Copy, Clone)]
pub struct Facade {
    component: &'static str,
}

impl Facade {
    pub fn trace(&self, msg: impl AsRef<str>) {
        trace!(logger: default_logger(), "[{}] {}", self.component, msg.as_ref());
    }

    pub fn debug(&self, msg: impl AsRef<str>) {
        debug!(logger: default_logger(), "[{}] {}", self.component, msg.as_ref());
    }

    pub fn info(&self, msg: impl AsRef<str>) {
        info!(logger: default_logger(), "[{}] {}", self.component, msg.as_ref());
    }

    pub fn warn(&self, msg: impl AsRef<str>) {
        warn!(logger: default_logger(), "[{}] {}", self.component, msg.as_ref());
    }

    pub fn error(&self, msg: impl AsRef<str>) {
        error!(logger: default_logger(), "[{}] {}", self.component, msg.as_ref());
    }

    pub fn trace_event(&self, event: impl AsRef<str>, fields: &[(&str, String)]) {
        if default_logger().level_filter().compare(Level::Trace) {
            self.trace(format_event(self.component, event.as_ref(), fields));
        }
    }

    pub fn debug_event(&self, event: impl AsRef<str>, fields: &[(&str, String)]) {
        if default_logger().level_filter().compare(Level::Debug) {
            self.debug(format_event(self.component, event.as_ref(), fields));
        }
    }

    pub fn info_event(&self, event: impl AsRef<str>, fields: &[(&str, String)]) {
        if default_logger().level_filter().compare(Level::Info) {
            self.info(format_event(self.component, event.as_ref(), fields));
        }
    }

    pub fn warn_event(&self, event: impl AsRef<str>, fields: &[(&str, String)]) {
        if default_logger().level_filter().compare(Level::Warn) {
            self.warn(format_event(self.component, event.as_ref(), fields));
        }
    }

    pub fn error_event(&self, event: impl AsRef<str>, fields: &[(&str, String)]) {
        if default_logger().level_filter().compare(Level::Error) {
            self.error(format_event(self.component, event.as_ref(), fields));
        }
    }
}

pub fn logger_for(component: &'static str) -> Facade {
    Facade { component }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verbosity_mapping() {
        assert_eq!(level_from_verbosity(0), Level::Info);
        assert_eq!(level_from_verbosity(1), Level::Debug);
        assert_eq!(level_from_verbosity(2), Level::Trace);
        assert_eq!(level_from_verbosity(42), Level::Trace);
    }

    #[test]
    fn structured_event_formats_component_event_and_fields() {
        assert_eq!(
            format_event("cache", "lookup", &[("result", "hit".to_owned())]),
            "component=cache event=lookup result=hit"
        );
    }

    #[test]
    fn structured_event_quotes_unsafe_values() {
        assert_eq!(
            format_event("net", "error", &[("message", "peer dropped".to_owned())]),
            "component=net event=error message=\"peer dropped\""
        );
    }

    #[test]
    fn structured_event_escapes_syntax_and_control_characters() {
        assert_eq!(
            format_event(
                "core\n",
                "event\r",
                &[
                    ("field=key", "equals=value".to_owned()),
                    ("quote", "say \"hi\"".to_owned()),
                    ("slash", r"path\value".to_owned()),
                    ("line", "first\nsecond".to_owned()),
                    ("return", "first\rsecond".to_owned()),
                ],
            ),
            r#"component="core\n" event="event\r" "field=key"="equals=value" quote="say \"hi\"" slash="path\\value" line="first\nsecond" return="first\rsecond""#
        );
    }

    #[test]
    fn structured_event_handles_empty_fields() {
        assert_eq!(
            format_event("cache", "startup", &[]),
            "component=cache event=startup"
        );
    }

    #[test]
    fn init_sets_default_filter() {
        init(Level::Warn);
        let filter = default_logger().level_filter();
        assert!(filter.compare(Level::Warn));
        assert!(filter.compare(Level::Error));
        assert!(!filter.compare(Level::Info));
    }
}

/* logging.rs ends here */
