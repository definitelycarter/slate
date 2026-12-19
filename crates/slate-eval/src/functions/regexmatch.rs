//! `REGEXMATCH(str, pattern [, modifiers])` — whether a string matches a regular
//! expression.
//!
//! The optional `modifiers` string accepts the Cosmos flags `i` (case-insensitive),
//! `m` (multi-line), `s` (dot matches newline), and `x` (ignore whitespace), which
//! map directly to the regex crate's inline flags. Inline flags in the pattern
//! (e.g. `(?i)`) are also honored. A non-string argument, an unknown modifier, or
//! an invalid pattern yields `Undefined`.

use std::borrow::Cow;

use bson::Bson;

use crate::error::Result;
use crate::value::Value;

use super::{arity_2_or_3, str_arg};

pub(super) fn eval(name: &str, args: Vec<Value>) -> Result<Value> {
    arity_2_or_3(name, &args)?;
    let (Some(s), Some(pat)) = (str_arg(&args[0]), str_arg(&args[1])) else {
        return Ok(Value::Undefined);
    };
    let mods = match args.get(2) {
        None => None,
        Some(arg) => match str_arg(arg) {
            Some(mods) => Some(mods),
            None => return Ok(Value::Undefined),
        },
    };
    Ok(match compile_pattern(pat, mods) {
        Ok(re) => Value::Defined(Bson::Boolean(re.is_match(s))),
        Err(_) => Value::Undefined,
    })
}

/// Why a `REGEXMATCH` pattern could not be built. Either case makes the call
/// `Undefined`, not an error (Cosmos semantics).
#[derive(Debug)]
pub enum InvalidRegex {
    /// The modifiers string holds something other than `i`, `m`, `s`, `x`.
    Modifiers,
    /// The pattern (with any modifiers folded in) does not compile.
    Pattern(regex::Error),
}

impl std::fmt::Display for InvalidRegex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            InvalidRegex::Modifiers => f.write_str("REGEXMATCH modifiers must be i, m, s or x"),
            InvalidRegex::Pattern(e) => write!(f, "invalid REGEXMATCH pattern: {e}"),
        }
    }
}

impl std::error::Error for InvalidRegex {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            InvalidRegex::Modifiers => None,
            InvalidRegex::Pattern(e) => Some(e),
        }
    }
}

/// Build the regex for `pattern` with the optional `modifiers` folded into an
/// inline flag group `(?imsx)`.
///
/// Shared by the per-call path above and the compiled evaluator, which calls
/// it once per query when the pattern and modifiers are literals (see
/// `Compiled::RegexMatch` in `raweval`), so both agree on every input.
pub(crate) fn compile_pattern(
    pattern: &str,
    modifiers: Option<&str>,
) -> std::result::Result<regex::Regex, InvalidRegex> {
    let full = match modifiers {
        None | Some("") => Cow::Borrowed(pattern),
        Some(mods) => {
            if !mods.chars().all(|c| matches!(c, 'i' | 'm' | 's' | 'x')) {
                return Err(InvalidRegex::Modifiers);
            }
            Cow::Owned(format!("(?{mods}){pattern}"))
        }
    };
    regex::Regex::new(&full).map_err(InvalidRegex::Pattern)
}

#[cfg(test)]
mod tests {
    use super::super::{call_cosmos as call, def};

    #[test]
    fn matches_pattern() {
        assert_eq!(
            call("REGEXMATCH", vec![def("admin@x"), def("^admin")]).unwrap(),
            def(true)
        );
        assert_eq!(
            call("REGEXMATCH", vec![def("user@x"), def("^admin")]).unwrap(),
            def(false)
        );
    }

    #[test]
    fn honors_inline_flags() {
        assert_eq!(
            call("REGEXMATCH", vec![def("ADMIN"), def("(?i)^admin")]).unwrap(),
            def(true)
        );
    }

    #[test]
    fn modifiers_argument() {
        // https://learn.microsoft.com/en-us/cosmos-db/query/regexmatch
        assert_eq!(
            call("REGEXMATCH", vec![def("abcd"), def("ABC"), def("i")]).unwrap(),
            def(true)
        );
        // ignore-whitespace flag
        assert_eq!(
            call("REGEXMATCH", vec![def("abcd"), def("ab c"), def("x")]).unwrap(),
            def(true)
        );
        // no modifiers, case-sensitive
        assert_eq!(
            call("REGEXMATCH", vec![def("abcd"), def("ABC")]).unwrap(),
            def(false)
        );
        // unknown modifier yields undefined
        assert!(
            call("REGEXMATCH", vec![def("a"), def("a"), def("z")])
                .unwrap()
                .is_undefined()
        );
    }

    #[test]
    fn non_string_or_invalid_pattern_is_undefined() {
        assert!(
            call("REGEXMATCH", vec![def(1), def("x")])
                .unwrap()
                .is_undefined()
        );
        assert!(
            call("REGEXMATCH", vec![def("x"), def("[")])
                .unwrap()
                .is_undefined()
        );
    }
}
