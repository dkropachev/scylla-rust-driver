//! Simple general-purpose recursive-descent parser.
//! Used for parsing strings in the CQL protocol.

pub use scylla_cql_core::utils::parse::ParseErrorCause;

/// An error that can occur during parsing.
#[derive(Copy, Clone)]
#[non_exhaustive]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub struct ParseError {
    remaining: usize,
    cause: ParseErrorCause,
}

impl ParseError {
    /// Given the original string, returns the 1-based position
    /// of the error in characters.
    /// If an incorrect string was given, the function may return 0.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn calculate_position(&self, original: &str) -> Option<usize> {
        calculate_position(original, self.remaining)
    }

    /// Returns the error cause.
    #[cpp_contracts_macros::contract(ensures(result == self.cause))]
    pub fn get_cause(&self) -> ParseErrorCause {
        self.cause
    }
}

/// Result of a parsing operation.
pub type ParseResult<T> = Result<T, ParseError>;

/// A utility class for building simple recursive-descent parsers.
///
/// Basically, a wrapper over &str with nice methods that help with parsing.
#[derive(Clone, Copy)]
#[must_use]
#[cpp_contracts_macros::contract_derives(ensures(true))]
pub struct ParserState<'s> {
    pub(crate) s: &'s str,
}

impl<'s> ParserState<'s> {
    /// Creates a new parser from given input string.
    #[cpp_contracts_macros::contract(ensures(result.s == s))]
    pub fn new(s: &'s str) -> Self {
        Self { s }
    }

    /// Applies given parsing function until it returns false
    /// and returns the final parser state. Each continuing step must
    /// consume at least one byte of the current input.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn parse_while(
        self,
        mut parser: impl FnMut(Self) -> ParseResult<(bool, Self)>,
    ) -> ParseResult<Self> {
        let mut me = self;
        loop {
            let (proceed, new_me) = parser(me)?;
            if !proceed {
                return Ok(new_me);
            }
            if new_me.s.len() >= me.s.len()
                || new_me.s.as_bytes().as_ptr_range().end != me.s.as_bytes().as_ptr_range().end
            {
                return Err(me.error(ParseErrorCause::Other("parser did not consume a prefix")));
            }
            me = new_me;
        }
    }

    /// If the input string contains given string at the beginning,
    /// returns a new parser state with given string skipped.
    /// Otherwise, returns an error.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn accept(self, part: &'static str) -> ParseResult<Self> {
        match self.s.strip_prefix(part) {
            Some(s) => Ok(Self { s }),
            None => Err(self.error(ParseErrorCause::Expected(part))),
        }
    }

    /// Returns new parser state with whitespace skipped from the beginning.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn skip_white(self) -> Self {
        let (_, me) = self.take_while(char::is_whitespace);
        me
    }

    /// Parses a sequence of digits as an integer.
    /// Consumes characters until it finds a character that is not a digit.
    ///
    /// An error is returned if:
    /// * The first character is not a digit
    /// * The integer is larger than u16
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn parse_u16(self) -> ParseResult<(u16, Self)> {
        let (digits, p) = self.take_while(|c| c.is_ascii_digit());
        if let Ok(value) = digits.parse() {
            Ok((value, p))
        } else {
            Err(p.error(ParseErrorCause::Other("Expected 16-bit unsigned integer")))
        }
    }

    /// Skips characters from the beginning while they satisfy given predicate
    /// and returns new parser state which
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn take_while(self, mut pred: impl FnMut(char) -> bool) -> (&'s str, Self) {
        let idx = self.s.find(move |c| !pred(c)).unwrap_or(self.s.len());
        // `find` returns a UTF-8 boundary, including for a multibyte delimiter.
        let taken = self.s.get(..idx).unwrap_or(self.s);
        let rest = self.s.get(idx..).unwrap_or_default();
        (taken, Self { s: rest })
    }

    /// Returns the number of remaining bytes to parse.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn get_remaining(self) -> usize {
        self.s.len()
    }

    /// Returns true if the input string was parsed completely.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn is_at_eof(self) -> bool {
        self.s.is_empty()
    }

    /// Returns an error with given cause, associated with given position.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn error(self, cause: ParseErrorCause) -> ParseError {
        ParseError {
            remaining: self.get_remaining(),
            cause,
        }
    }

    /// Given the original string, returns the 1-based position
    /// of the error in characters.
    /// If an incorrect string was given, the function may return None.
    #[cpp_contracts_macros::contract(ensures(true))]
    pub fn calculate_position(self, original: &str) -> Option<usize> {
        calculate_position(original, self.get_remaining())
    }
}

#[cpp_contracts_macros::contract(ensures(true))]
fn calculate_position(original: &str, remaining: usize) -> Option<usize> {
    let prefix_len = original.len().checked_sub(remaining)?;
    let prefix = original.get(..prefix_len)?;
    prefix.chars().try_fold(1usize, |n, _| n.checked_add(1))
}

#[test]
fn repeated_parsers_must_advance() {
    let start = ParserState::new("aéλ");
    assert!(start.parse_while(|p| Ok((true, p))).is_err());
    assert!(
        start
            .parse_while(|_| Ok((true, ParserState::new("b"))))
            .is_err()
    );
    let (prefix, rest) = start.take_while(|c| c != 'λ');
    assert_eq!(prefix, "aé");
    assert_eq!(rest.s, "λ");
    let result = start.parse_while(|p| match p.accept("a") {
        Ok(next) => Ok((true, next)),
        Err(_) => Ok((false, p)),
    });
    assert!(matches!(result, Ok(p) if p.s == "éλ"));
}
