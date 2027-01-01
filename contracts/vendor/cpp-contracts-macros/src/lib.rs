//! Stable-compatible inline contract attribute macro for `cpp-contracts` (#45).
//!
//! Provides a single `#[contract(requires(...), ensures(...))]` procedural macro
//! with zero external dependencies and zero runtime overhead. Clause structure
//! and expression grammar are validated at macro-expansion time with span-accurate
//! diagnostics; versioned inert metadata is attached via a namespaced `#[doc = "..."]`
//! attribute readable from `rustc` HIR/TyCtxt. Type-checking against the resolved
//! Rust function signature is performed by the verification frontend.

extern crate proc_macro;

use proc_macro::{Delimiter, Group, Ident, Literal, Punct, Spacing, Span, TokenStream, TokenTree};

const METADATA_PREFIX: &str = "cpp-contracts:v1:";
const MACRO_VERSION: &str = env!("CARGO_PKG_VERSION");

struct Error {
    span: Span,
    message: String,
}

impl Error {
    fn new(span: Span, message: impl Into<String>) -> Self {
        Self {
            span,
            message: message.into(),
        }
    }

    fn into_compile_error(self) -> TokenStream {
        let mut out = Vec::new();
        let mut ident = Ident::new("compile_error", self.span);
        ident.set_span(self.span);
        out.push(TokenTree::Ident(ident));
        let mut bang = Punct::new('!', Spacing::Alone);
        bang.set_span(self.span);
        out.push(TokenTree::Punct(bang));
        let mut msg = Literal::string(&self.message);
        msg.set_span(self.span);
        let mut group = Group::new(
            Delimiter::Parenthesis,
            TokenStream::from(TokenTree::Literal(msg)),
        );
        group.set_span(self.span);
        out.push(TokenTree::Group(group));
        let mut semi = Punct::new(';', Spacing::Alone);
        semi.set_span(self.span);
        out.push(TokenTree::Punct(semi));
        out.into_iter().collect()
    }
}

#[derive(Debug, Clone)]
enum TokKind {
    Ident(String),
    IntLit(String),
    FloatLit(String),
    Index(usize),
    BoolLit(bool),
    Op(String),
    Dot,
    Comma,
    LParen(Vec<Tok>),
    LBrace(Vec<Tok>),
}

#[derive(Debug, Clone)]
struct Tok {
    kind: TokKind,
    span: Span,
}

fn tokenize(stream: TokenStream) -> Result<Vec<Tok>, Error> {
    let trees: Vec<TokenTree> = stream.into_iter().collect();
    let mut out = Vec::new();
    let mut i = 0;
    while i < trees.len() {
        match &trees[i] {
            TokenTree::Ident(id) => {
                let s = id.to_string();
                let kind = match s.as_str() {
                    "true" => TokKind::BoolLit(true),
                    "false" => TokKind::BoolLit(false),
                    _ => TokKind::Ident(s),
                };
                out.push(Tok {
                    kind,
                    span: id.span(),
                });
                i += 1;
            }
            TokenTree::Literal(lit) => {
                let s = lit.to_string();
                if is_valid_int_literal(&s) {
                    out.push(Tok {
                        kind: TokKind::IntLit(s),
                        span: lit.span(),
                    });
                } else if is_valid_float_literal(&s) {
                    out.push(Tok {
                        kind: TokKind::FloatLit(s),
                        span: lit.span(),
                    });
                } else {
                    return Err(Error::new(
                        lit.span(),
                        format!("unsupported literal in contract expression: `{s}` (expected integer, float, or bool)"),
                    ));
                }
                i += 1;
            }
            TokenTree::Group(g) => {
                let inner = tokenize(g.stream())?;
                match g.delimiter() {
                    Delimiter::Parenthesis => out.push(Tok {
                        kind: TokKind::LParen(inner),
                        span: g.span(),
                    }),
                    Delimiter::Brace => out.push(Tok {
                        kind: TokKind::LBrace(inner),
                        span: g.span(),
                    }),
                    Delimiter::None => {
                        out.extend(inner);
                    }
                    Delimiter::Bracket => {
                        let [Tok {
                            kind: TokKind::IntLit(value),
                            ..
                        }] = inner.as_slice()
                        else {
                            return Err(Error::new(
                                g.span(),
                                "contract index must be a decimal constant",
                            ));
                        };
                        let index = value
                            .parse()
                            .map_err(|_| Error::new(g.span(), "invalid array index"))?;
                        out.push(Tok {
                            kind: TokKind::Index(index),
                            span: g.span(),
                        });
                    }
                }
                i += 1;
            }
            TokenTree::Punct(p) => {
                let ch = p.as_char();
                let sp = p.span();
                if ch == ',' {
                    out.push(Tok {
                        kind: TokKind::Comma,
                        span: sp,
                    });
                    i += 1;
                    continue;
                }
                if ch == '.' {
                    out.push(Tok {
                        kind: TokKind::Dot,
                        span: sp,
                    });
                    i += 1;
                    continue;
                }
                // Check multi-character operators (`==>`, `==`, `!=`, `<=`, `>=`, `&&`, `||`)
                if p.spacing() == Spacing::Joint && i + 1 < trees.len() {
                    if let TokenTree::Punct(p2) = &trees[i + 1] {
                        let c2 = p2.as_char();
                        if ch == '='
                            && c2 == '='
                            && p2.spacing() == Spacing::Joint
                            && i + 2 < trees.len()
                        {
                            if let TokenTree::Punct(p3) = &trees[i + 2] {
                                if p3.as_char() == '>' {
                                    out.push(Tok {
                                        kind: TokKind::Op("==>".into()),
                                        span: sp,
                                    });
                                    i += 3;
                                    continue;
                                }
                            }
                        }
                        let pair = [ch, c2];
                        let two = match pair {
                            ['=', '='] => Some("=="),
                            ['!', '='] => Some("!="),
                            ['<', '<'] => Some("<<"),
                            ['>', '>'] => Some(">>"),
                            ['<', '='] => Some("<="),
                            ['>', '='] => Some(">="),
                            ['&', '&'] => Some("&&"),
                            ['|', '|'] => Some("||"),
                            _ => None,
                        };
                        if let Some(op) = two {
                            out.push(Tok {
                                kind: TokKind::Op(op.into()),
                                span: sp,
                            });
                            i += 2;
                            continue;
                        }
                    }
                }
                if matches!(
                    ch,
                    '+' | '-' | '*' | '/' | '%' | '<' | '>' | '!' | '&' | '^' | '|'
                ) {
                    out.push(Tok {
                        kind: TokKind::Op(ch.to_string()),
                        span: sp,
                    });
                    i += 1;
                    continue;
                }
                return Err(Error::new(
                    sp,
                    format!("unsupported operator or punctuation `{ch}` in contract expression"),
                ));
            }
        }
    }
    Ok(out)
}

fn is_valid_int_literal(raw: &str) -> bool {
    let suffixes = [
        "u8", "u16", "u32", "u64", "u128", "usize", "i8", "i16", "i32", "i64", "i128", "isize",
    ];
    let trimmed = suffixes
        .iter()
        .find_map(|s| raw.strip_suffix(s))
        .unwrap_or(raw);
    if trimmed.is_empty() {
        return false;
    }
    if let Some(hex) = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
    {
        !hex.is_empty()
            && hex.chars().all(|c| c.is_ascii_hexdigit() || c == '_')
            && hex.chars().any(|c| c.is_ascii_hexdigit())
    } else {
        trimmed.chars().all(|c| c.is_ascii_digit() || c == '_')
            && trimmed.chars().any(|c| c.is_ascii_digit())
    }
}

fn is_valid_float_literal(raw: &str) -> bool {
    let trimmed = raw
        .strip_suffix("f64")
        .or_else(|| raw.strip_suffix("f32"))
        .unwrap_or(raw);
    if trimmed.is_empty() {
        return false;
    }
    let clean: String = trimmed.chars().filter(|&c| c != '_').collect();
    (clean.contains('.') || clean.contains('e') || clean.contains('E'))
        && clean.parse::<f64>().is_ok_and(|v| v.is_finite())
}

struct ExprParser<'a> {
    toks: &'a [Tok],
    pos: usize,
    phase: &'static str,
    in_old: bool,
    fallback_span: Span,
}

impl<'a> ExprParser<'a> {
    fn new(toks: &'a [Tok], phase: &'static str, fallback_span: Span) -> Self {
        Self {
            toks,
            pos: 0,
            phase,
            in_old: false,
            fallback_span,
        }
    }

    fn peek(&self) -> Option<&'a Tok> {
        self.toks.get(self.pos)
    }

    fn next_span(&self) -> Span {
        self.peek().map(|t| t.span).unwrap_or(self.fallback_span)
    }

    fn parse_full(&mut self) -> Result<String, Error> {
        if self.toks.is_empty() {
            return Err(Error::new(
                self.fallback_span,
                format!(
                    "empty `{}` clause: expected a boolean contract expression",
                    self.phase
                ),
            ));
        }
        let expr = self.parse_expr(0)?;
        if let Some(extra) = self.peek() {
            return Err(Error::new(
                extra.span,
                "unexpected trailing token in contract expression",
            ));
        }
        Ok(expr)
    }

    fn precedence(op: &str) -> Option<(u8, bool)> {
        match op {
            "==>" => Some((1, true)),
            "||" => Some((2, false)),
            "&&" => Some((3, false)),
            "==" | "!=" => Some((4, false)),
            "<" | "<=" | ">" | ">=" => Some((5, false)),
            "|" => Some((6, false)),
            "^" => Some((7, false)),
            "&" => Some((8, false)),
            "<<" | ">>" => Some((9, false)),
            "+" | "-" => Some((10, false)),
            "*" | "/" | "%" => Some((11, false)),
            _ => None,
        }
    }

    fn parse_expr(&mut self, min_prec: u8) -> Result<String, Error> {
        let mut lhs = self.parse_prefix()?;
        while let Some(Tok {
            kind: TokKind::Op(op),
            ..
        }) = self.peek()
        {
            let Some((prec, right_assoc)) = Self::precedence(op) else {
                break;
            };
            if prec < min_prec {
                break;
            }
            let op_str = op.clone();
            self.pos += 1;
            let next_min = if right_assoc { prec } else { prec + 1 };
            let rhs = self.parse_expr(next_min)?;
            lhs = format!("({lhs} {op_str} {rhs})");
        }
        Ok(lhs)
    }

    fn parse_prefix(&mut self) -> Result<String, Error> {
        let tok = self.peek().ok_or_else(|| {
            Error::new(self.next_span(), "expected expression in contract clause")
        })?;
        let mut expr = match &tok.kind {
            TokKind::Op(op) if matches!(op.as_str(), "!" | "-" | "+") => {
                let op_str = op.clone();
                self.pos += 1;
                let operand = self.parse_prefix()?;
                format!("({op_str}{operand})")
            }
            TokKind::BoolLit(b) => {
                self.pos += 1;
                if *b {
                    "true".into()
                } else {
                    "false".into()
                }
            }
            TokKind::IntLit(lit) | TokKind::FloatLit(lit) => {
                self.pos += 1;
                lit.clone()
            }
            TokKind::LParen(inner) => {
                let sp = tok.span;
                self.pos += 1;
                let mut sub = ExprParser {
                    toks: inner,
                    pos: 0,
                    phase: self.phase,
                    in_old: self.in_old,
                    fallback_span: sp,
                };
                let inner_expr = sub.parse_full()?;
                format!("({inner_expr})")
            }
            TokKind::Ident(id) if id == "if" => {
                self.pos += 1;
                self.parse_if_expr()?
            }
            TokKind::Ident(id) => {
                let name = id.clone();
                let sp = tok.span;
                if matches!(
                    name.as_str(),
                    "let"
                        | "fn"
                        | "loop"
                        | "while"
                        | "for"
                        | "match"
                        | "return"
                        | "unsafe"
                        | "async"
                        | "await"
                        | "struct"
                        | "impl"
                ) {
                    return Err(Error::new(
                        sp,
                        format!("keyword `{name}` is not allowed in a contract expression"),
                    ));
                }
                self.pos += 1;
                if let Some(Tok {
                    kind: TokKind::LParen(args),
                    span: call_span,
                }) = self.peek()
                {
                    self.pos += 1;
                    self.parse_special_call(&name, sp, args, *call_span)?
                } else {
                    if name == "result" && (self.phase != "ensures" || self.in_old) {
                        return Err(Error::new(
                            sp,
                            "`result` may only be referenced in `ensures(...)` outside `old(...)`",
                        ));
                    }
                    name
                }
            }
            _ => {
                return Err(Error::new(
                    tok.span,
                    "unexpected token in contract expression",
                ));
            }
        };

        if let Some(Tok {
            kind: TokKind::Index(index),
            ..
        }) = self.peek()
        {
            expr = format!("{expr}[{index}]");
            self.pos += 1;
        }
        // Named scalar fields, tuple-struct indices (`.0`), and explicit wrapping methods.
        while let Some(Tok {
            kind: TokKind::Dot,
            span: dot_span,
        }) = self.peek()
        {
            let dot_sp = *dot_span;
            self.pos += 1;
            if let Some(Tok {
                kind: TokKind::IntLit(index),
                ..
            }) = self.peek()
            {
                let idx = index.clone();
                self.pos += 1;
                expr = format!("{expr}.{idx}");
                continue;
            }
            let Some(Tok {
                kind: TokKind::Ident(method),
                span: m_span,
            }) = self.peek()
            else {
                return Err(Error::new(
                    dot_sp,
                    "expected field or method name after `.` in contract expression",
                ));
            };
            let method_name = method.clone();
            let method_sp = *m_span;
            if !matches!(
                self.toks.get(self.pos + 1),
                Some(Tok {
                    kind: TokKind::LParen(_),
                    ..
                })
            ) {
                self.pos += 1;
                expr = format!("{expr}.{method_name}");
                continue;
            }
            if matches!(
                method_name.as_str(),
                "cast_unsigned"
                    | "len"
                    | "is_empty"
                    | "is_some"
                    | "is_none"
                    | "is_ok"
                    | "is_err"
                    | "as_nanos"
                    | "as_micros"
                    | "as_millis"
                    | "as_secs"
                    | "is_finite"
                    | "is_nan"
            ) {
                if !matches!(self.toks.get(self.pos + 1), Some(Tok { kind: TokKind::LParen(args), .. }) if args.is_empty())
                {
                    return Err(Error::new(
                        method_sp,
                        format!("{method_name} takes no arguments"),
                    ));
                }
                self.pos += 2;
                expr = format!("{expr}.{method_name}()");
                continue;
            }
            if !matches!(
                method_name.as_str(),
                "wrapping_add"
                    | "wrapping_sub"
                    | "wrapping_mul"
                    | "contains"
                    | "contains_key"
                    | "get"
                    | "has"
            ) {
                return Err(Error::new(
                    method_sp,
                    format!(
                        "unsupported method `.{method_name}(...)` in contract expression (supported: cast_unsigned, len, is_empty, is_some, is_none, is_ok, is_err, as_nanos, as_micros, as_millis, as_secs, is_finite, is_nan, contains, contains_key, get, has, wrapping_add, wrapping_sub, wrapping_mul)"
                    ),
                ));
            }
            self.pos += 1;
            let Some(Tok {
                kind: TokKind::LParen(args),
                span: arg_span,
            }) = self.peek()
            else {
                return Err(Error::new(
                    method_sp,
                    format!("expected `(rhs)` after `.{method_name}`"),
                ));
            };
            let arg_sp = *arg_span;
            self.pos += 1;
            let mut sub = ExprParser {
                toks: args,
                pos: 0,
                phase: self.phase,
                in_old: self.in_old,
                fallback_span: arg_sp,
            };
            let rhs = sub.parse_full()?;
            expr = format!("{expr}.{method_name}({rhs})");
        }

        Ok(expr)
    }

    fn parse_special_call(
        &self,
        name: &str,
        name_span: Span,
        args: &[Tok],
        arg_span: Span,
    ) -> Result<String, Error> {
        if name == "none" {
            if !args.is_empty() {
                return Err(Error::new(arg_span, "`none()` takes no arguments"));
            }
            return Ok("none()".to_string());
        }
        if !matches!(
            name,
            "old" | "math" | "machine" | "serialize" | "deserialize" | "ok" | "err" | "some"
        ) {
            return Err(Error::new(
                name_span,
                format!("unsupported call `{name}(...)` in contract expression (supported: old, math, machine, serialize, deserialize, ok, err, some, none)"),
            ));
        }
        if name == "old" && (self.phase != "ensures" || self.in_old) {
            return Err(Error::new(
                name_span,
                "`old(...)` is only allowed once inside `ensures(...)`",
            ));
        }
        let mut sub = ExprParser {
            toks: args,
            pos: 0,
            phase: self.phase,
            in_old: self.in_old || name == "old",
            fallback_span: arg_span,
        };
        let inner = sub.parse_full()?;
        Ok(format!("{name}({inner})"))
    }

    fn parse_if_expr(&mut self) -> Result<String, Error> {
        let cond = self.parse_expr(0)?;
        let Some(Tok {
            kind: TokKind::LBrace(then_toks),
            span: then_span,
        }) = self.peek()
        else {
            return Err(Error::new(
                self.next_span(),
                "expected `{ ... }` branch after `if` condition",
            ));
        };
        let then_sp = *then_span;
        self.pos += 1;
        let mut then_parser = ExprParser {
            toks: then_toks,
            pos: 0,
            phase: self.phase,
            in_old: self.in_old,
            fallback_span: then_sp,
        };
        let then_expr = then_parser.parse_full()?;
        match self.peek() {
            Some(Tok {
                kind: TokKind::Ident(kw),
                ..
            }) if kw == "else" => {
                self.pos += 1;
            }
            _ => {
                return Err(Error::new(
                    self.next_span(),
                    "`if` expression in contract requires an explicit `else { ... }` branch",
                ));
            }
        }
        let Some(Tok {
            kind: TokKind::LBrace(else_toks),
            span: else_span,
        }) = self.peek()
        else {
            return Err(Error::new(
                self.next_span(),
                "expected `{ ... }` after `else`",
            ));
        };
        let else_sp = *else_span;
        self.pos += 1;
        let mut else_parser = ExprParser {
            toks: else_toks,
            pos: 0,
            phase: self.phase,
            in_old: self.in_old,
            fallback_span: else_sp,
        };
        let else_expr = else_parser.parse_full()?;
        Ok(format!(
            "(if {cond} {{ {then_expr} }} else {{ {else_expr} }})"
        ))
    }
}

struct ParsedUnsafeBoundary {
    id: String,
    safety: String,
}

struct ParsedExcludedDerive {
    trait_name: String,
    reason: String,
    fix: String,
}

struct ParsedProgressClause {
    assumes: Vec<String>,
    eventually: String,
}

struct ParsedClauses {
    requires: Vec<String>,
    ensures: Vec<String>,
    modifies: Vec<String>,
    ordering: Option<String>,
    exits: Option<String>,
    decreases: Option<String>,
    progress: Option<ParsedProgressClause>,
    unsafe_boundary: Option<ParsedUnsafeBoundary>,
    excluded_derives: Vec<ParsedExcludedDerive>,
}

const VALID_PROGRESS_PREMISES: &[&str] = &[
    "runnable_eventually_polled",
    "wake_eventually_delivered",
    "timer_eventually_fires",
    "peer_eventually_responds_or_closes",
    "peer_eventually_signals_or_drops",
    "external_call_eventually_completes",
];

fn parse_progress_clause(group: &Group) -> Result<ParsedProgressClause, Error> {
    let trees = flatten_none_groups(&group.stream());
    let mut assumes: Vec<String> = Vec::new();
    let mut eventually: Option<String> = None;
    let mut i = 0;
    while i < trees.len() {
        let (key, key_span) = match &trees[i] {
            TokenTree::Ident(id) => (id.to_string(), id.span()),
            other => {
                return Err(Error::new(
                    other.span(),
                    "expected `assumes(...)` or `eventually(...)` inside `progress(...)`",
                ));
            }
        };
        i += 1;
        let sub_g = match trees.get(i) {
            Some(TokenTree::Group(g)) if g.delimiter() == Delimiter::Parenthesis => g,
            Some(other) => {
                return Err(Error::new(
                    other.span(),
                    format!("expected `(...)` after `{key}` in `progress(...)`"),
                ));
            }
            None => {
                return Err(Error::new(
                    key_span,
                    format!("expected `(...)` after `{key}` in `progress(...)`"),
                ));
            }
        };
        i += 1;
        match key.as_str() {
            "assumes" => {
                let toks = tokenize(sub_g.stream())?;
                for tok in toks {
                    match tok.kind {
                        TokKind::Comma => {}
                        TokKind::Ident(name) => {
                            if !VALID_PROGRESS_PREMISES.contains(&name.as_str()) {
                                return Err(Error::new(
                                    tok.span,
                                    format!(
                                        "unknown progress premise `{name}` (expected one of: {})",
                                        VALID_PROGRESS_PREMISES.join(", ")
                                    ),
                                ));
                            }
                            if !assumes.contains(&name) {
                                assumes.push(name);
                            }
                        }
                        _ => {
                            return Err(Error::new(
                                tok.span,
                                "expected premise identifier inside `assumes(...)`",
                            ));
                        }
                    }
                }
            }
            "eventually" => {
                let toks = tokenize(sub_g.stream())?;
                let [Tok {
                    kind: TokKind::Ident(state),
                    ..
                }] = toks.as_slice()
                else {
                    return Err(Error::new(
                        sub_g.span(),
                        "`eventually(...)` requires one target state identifier (e.g. `Completed`, `Returned`, `RespondedOrClosed`)",
                    ));
                };
                if eventually.replace(state.clone()).is_some() {
                    return Err(Error::new(
                        key_span,
                        "duplicate `eventually(...)` in `progress(...)`",
                    ));
                }
            }
            other => {
                return Err(Error::new(
                    key_span,
                    format!("unknown sub-clause `{other}` in `progress(...)` (expected `assumes` or `eventually`)"),
                ));
            }
        }
        if i < trees.len() {
            match &trees[i] {
                TokenTree::Punct(p) if p.as_char() == ',' => i += 1,
                other => {
                    return Err(Error::new(
                        other.span(),
                        "expected `,` between sub-clauses in `progress(...)`",
                    ));
                }
            }
        }
    }
    let eventually = eventually.ok_or_else(|| {
        Error::new(
            group.span(),
            "`progress(...)` requires `eventually(<TargetState>)`",
        )
    })?;
    Ok(ParsedProgressClause {
        assumes,
        eventually,
    })
}

fn unquote_string_literal(raw: &str, span: Span) -> Result<String, Error> {
    if !raw.starts_with('"') || !raw.ends_with('"') || raw.len() < 2 {
        return Err(Error::new(span, "expected a double-quoted string literal"));
    }
    let inner = &raw[1..raw.len() - 1];
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            match chars.next() {
                Some('"') => out.push('"'),
                Some('\\') => out.push('\\'),
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('t') => out.push('\t'),
                Some(other) => {
                    return Err(Error::new(
                        span,
                        format!("unsupported escape `\\{other}` in contract string literal"),
                    ));
                }
                None => return Err(Error::new(span, "unterminated escape in string literal")),
            }
        } else {
            out.push(ch);
        }
    }
    Ok(out)
}

fn parse_unsafe_boundary_clause(group: &Group) -> Result<ParsedUnsafeBoundary, Error> {
    let trees = flatten_none_groups(&group.stream());
    let mut id: Option<String> = None;
    let mut safety: Option<String> = None;
    let mut i = 0;
    while i < trees.len() {
        let (key, key_span) = match &trees[i] {
            TokenTree::Ident(ident) => (ident.to_string(), ident.span()),
            other => {
                return Err(Error::new(
                    other.span(),
                    "expected `id = \"...\"` or `safety = \"...\"` inside `unsafe_boundary(...)`",
                ));
            }
        };
        i += 1;
        match trees.get(i) {
            Some(TokenTree::Punct(p)) if p.as_char() == '=' => i += 1,
            Some(other) => {
                return Err(Error::new(
                    other.span(),
                    format!("expected `=` after `{key}` in `unsafe_boundary(...)`"),
                ));
            }
            None => {
                return Err(Error::new(
                    key_span,
                    format!("expected `= \"...\"` after `{key}` in `unsafe_boundary(...)`"),
                ));
            }
        }
        let val = match trees.get(i) {
            Some(TokenTree::Literal(lit)) => {
                let s = unquote_string_literal(&lit.to_string(), lit.span())?;
                if s.trim().is_empty() {
                    return Err(Error::new(
                        lit.span(),
                        format!("`{key}` in `unsafe_boundary(...)` must be non-empty"),
                    ));
                }
                i += 1;
                s
            }
            Some(other) => {
                return Err(Error::new(
                    other.span(),
                    format!("expected string literal for `{key}` in `unsafe_boundary(...)`"),
                ));
            }
            None => {
                return Err(Error::new(
                    key_span,
                    format!("expected string literal for `{key}` in `unsafe_boundary(...)`"),
                ));
            }
        };
        match key.as_str() {
            "id" => {
                if id.replace(val).is_some() {
                    return Err(Error::new(
                        key_span,
                        "duplicate `id` in `unsafe_boundary(...)`",
                    ));
                }
            }
            "safety" => {
                if safety.replace(val).is_some() {
                    return Err(Error::new(
                        key_span,
                        "duplicate `safety` in `unsafe_boundary(...)`",
                    ));
                }
            }
            other => {
                return Err(Error::new(
                    key_span,
                    format!("unknown field `{other}` in `unsafe_boundary(...)` (expected `id` or `safety`)"),
                ));
            }
        }
        if i < trees.len() {
            match &trees[i] {
                TokenTree::Punct(p) if p.as_char() == ',' => i += 1,
                other => {
                    return Err(Error::new(
                        other.span(),
                        "expected `,` between fields in `unsafe_boundary(...)`",
                    ));
                }
            }
        }
    }
    let id = id.ok_or_else(|| {
        Error::new(
            group.span(),
            "`unsafe_boundary(...)` requires `id = \"<boundary-id>\"` matching `boundaries.toml`",
        )
    })?;
    let safety = safety.ok_or_else(|| {
        Error::new(
            group.span(),
            "`unsafe_boundary(...)` requires `safety = \"<justification>\"`",
        )
    })?;
    Ok(ParsedUnsafeBoundary { id, safety })
}

fn parse_exclude_derive_clause(group: &Group) -> Result<Vec<ParsedExcludedDerive>, Error> {
    let trees = flatten_none_groups(&group.stream());
    let mut trait_names: Vec<String> = Vec::new();
    let mut reason: Option<String> = None;
    let mut fix: Option<String> = None;
    let mut i = 0;
    while i < trees.len() {
        let (key, key_span) = match &trees[i] {
            TokenTree::Ident(ident) => (ident.to_string(), ident.span()),
            other => {
                return Err(Error::new(
                    other.span(),
                    "expected trait name, `reason = \"...\"`, or `fix = \"...\"` in `exclude(...)`",
                ));
            }
        };
        if matches!(trees.get(i + 1), Some(TokenTree::Punct(p)) if p.as_char() == '=') {
            i += 2;
            let val = match trees.get(i) {
                Some(TokenTree::Literal(lit)) => {
                    let s = unquote_string_literal(&lit.to_string(), lit.span())?;
                    if s.trim().is_empty() {
                        return Err(Error::new(
                            lit.span(),
                            format!("`{key}` in `exclude(...)` must be a non-empty string"),
                        ));
                    }
                    i += 1;
                    s
                }
                Some(other) => {
                    return Err(Error::new(
                        other.span(),
                        format!("expected string literal after `{key} =` in `exclude(...)`"),
                    ));
                }
                None => {
                    return Err(Error::new(
                        key_span,
                        format!("expected string literal after `{key} =` in `exclude(...)`"),
                    ));
                }
            };
            match key.as_str() {
                "reason" => {
                    if reason.replace(val).is_some() {
                        return Err(Error::new(key_span, "duplicate `reason` in `exclude(...)`"));
                    }
                }
                "fix" => {
                    if fix.replace(val).is_some() {
                        return Err(Error::new(key_span, "duplicate `fix` in `exclude(...)`"));
                    }
                }
                other => {
                    return Err(Error::new(
                        key_span,
                        format!("unknown field `{other}` in `exclude(...)` (expected `reason` or `fix`)"),
                    ));
                }
            }
        } else {
            // Trait path like `Yokeable` or `yoke::Yokeable`
            let mut path = key;
            i += 1;
            while matches!(trees.get(i), Some(TokenTree::Punct(p)) if p.as_char() == ':')
                && matches!(trees.get(i + 1), Some(TokenTree::Punct(p)) if p.as_char() == ':')
            {
                i += 2;
                let Some(TokenTree::Ident(seg)) = trees.get(i) else {
                    return Err(Error::new(
                        key_span,
                        "expected path segment after `::` in `exclude(...)`",
                    ));
                };
                path.push_str("::");
                path.push_str(&seg.to_string());
                i += 1;
            }
            trait_names.push(path);
        }
        if i < trees.len() {
            match &trees[i] {
                TokenTree::Punct(p) if p.as_char() == ',' => i += 1,
                other => {
                    return Err(Error::new(
                        other.span(),
                        "expected `,` between entries in `exclude(...)`",
                    ));
                }
            }
        }
    }
    if trait_names.is_empty() {
        return Err(Error::new(
            group.span(),
            "`exclude(...)` must name at least one derived trait to exclude",
        ));
    }
    let reason = reason.ok_or_else(|| {
        Error::new(
            group.span(),
            "`exclude(...)` is temporary and requires `reason = \"<why this derive cannot yet be verified>\"`",
        )
    })?;
    let fix = fix.ok_or_else(|| {
        Error::new(
            group.span(),
            "`exclude(...)` is temporary and requires `fix = \"<issue or remediation promise>\"`",
        )
    })?;
    Ok(trait_names
        .into_iter()
        .map(|trait_name| ParsedExcludedDerive {
            trait_name,
            reason: reason.clone(),
            fix: fix.clone(),
        })
        .collect())
}

fn parse_clauses_inner(attr: TokenStream, allow_exclude: bool) -> Result<ParsedClauses, Error> {
    let trees: Vec<TokenTree> = attr.into_iter().collect();
    if trees.is_empty() {
        return Err(Error::new(
            Span::call_site(),
            "empty #[contract(...)] attribute: expected at least one `requires(...)`, `ensures(...)`, or `exits(...)` clause",
        ));
    }
    let mut requires = Vec::new();
    let mut ensures = Vec::new();
    let mut modifies = Vec::new();
    let mut ordering = None;
    let mut exits = None;
    let mut decreases = None;
    let mut progress = None;
    let mut unsafe_boundary = None;
    let mut excluded_derives = Vec::new();
    let mut seen_requires = false;
    let mut seen_ensures = false;
    let mut i = 0;

    while i < trees.len() {
        let name_tok = &trees[i];
        let (clause_name, clause_span) = match name_tok {
            TokenTree::Ident(id) => (id.to_string(), id.span()),
            other => {
                return Err(Error::new(
                    other.span(),
                    "expected `requires(...)` or `ensures(...)` clause name",
                ));
            }
        };
        i += 1;
        let group = match trees.get(i) {
            Some(TokenTree::Group(g)) if g.delimiter() == Delimiter::Parenthesis => g,
            Some(other) => {
                return Err(Error::new(
                    other.span(),
                    format!("expected `(...)` arguments after `{clause_name}`"),
                ));
            }
            None => {
                return Err(Error::new(
                    clause_span,
                    format!("expected `(...)` arguments after `{clause_name}`"),
                ));
            }
        };
        i += 1;

        match clause_name.as_str() {
            "ordering" => {
                let tokens = tokenize(group.stream())?;
                let [Tok {
                    kind: TokKind::Ident(name),
                    ..
                }] = tokens.as_slice()
                else {
                    return Err(Error::new(
                        group.span(),
                        "ordering requires one atomic ordering",
                    ));
                };
                if !matches!(
                    name.as_str(),
                    "Relaxed" | "Acquire" | "Release" | "AcqRel" | "SeqCst"
                ) {
                    return Err(Error::new(group.span(), "unknown atomic ordering"));
                }
                if ordering.replace(name.clone()).is_some() {
                    return Err(Error::new(group.span(), "duplicate ordering clause"));
                }
            }
            "modifies" => {
                let tokens = tokenize(group.stream())?;
                let [Tok {
                    kind: TokKind::Ident(name),
                    ..
                }] = tokens.as_slice()
                else {
                    return Err(Error::new(
                        group.span(),
                        "modifies requires one parameter name",
                    ));
                };
                if modifies.contains(name) {
                    return Err(Error::new(group.span(), "duplicate modifies parameter"));
                }
                modifies.push(name.clone());
            }
            "requires" => {
                if seen_requires {
                    return Err(Error::new(
                        clause_span,
                        "duplicate `requires(...)` clause; combine conditions with `&&` in a single `requires(...)`",
                    ));
                }
                seen_requires = true;
                let toks = tokenize(group.stream())?;
                let mut parser = ExprParser::new(&toks, "requires", group.span());
                requires.push(parser.parse_full()?);
            }
            "ensures" => {
                if seen_ensures {
                    return Err(Error::new(
                        clause_span,
                        "duplicate `ensures(...)` clause; combine postconditions with `&&` in a single `ensures(...)`",
                    ));
                }
                seen_ensures = true;
                let toks = tokenize(group.stream())?;
                let mut parser = ExprParser::new(&toks, "ensures", group.span());
                ensures.push(parser.parse_full()?);
            }
            "exits" => {
                let tokens = tokenize(group.stream())?;
                let [Tok {
                    kind: TokKind::Ident(mode),
                    ..
                }] = tokens.as_slice()
                else {
                    return Err(Error::new(
                        group.span(),
                        "exits requires one exit mode (`unwind`)",
                    ));
                };
                if mode != "unwind" {
                    return Err(Error::new(
                        group.span(),
                        "unknown exits mode (expected `unwind`)",
                    ));
                }
                if exits.replace(mode.clone()).is_some() {
                    return Err(Error::new(group.span(), "duplicate exits clause"));
                }
            }
            "decreases" => {
                let toks = tokenize(group.stream())?;
                let mut parser = ExprParser::new(&toks, "requires", group.span());
                let rank_expr = parser.parse_full()?;
                if decreases.replace(rank_expr).is_some() {
                    return Err(Error::new(clause_span, "duplicate `decreases(...)` clause"));
                }
            }
            "progress" => {
                let parsed = parse_progress_clause(group)?;
                if progress.replace(parsed).is_some() {
                    return Err(Error::new(clause_span, "duplicate `progress(...)` clause"));
                }
            }
            "unsafe_boundary" => {
                let parsed = parse_unsafe_boundary_clause(group)?;
                if unsafe_boundary.replace(parsed).is_some() {
                    return Err(Error::new(
                        clause_span,
                        "duplicate `unsafe_boundary(...)` clause",
                    ));
                }
            }
            "exclude" if allow_exclude => {
                excluded_derives.extend(parse_exclude_derive_clause(group)?);
            }
            "exclude" => {
                return Err(Error::new(
                    clause_span,
                    "`exclude(...)` is only allowed on `#[contract_derives(...)]`",
                ));
            }
            other => {
                return Err(Error::new(
                    clause_span,
                    format!("unknown contract clause `{other}` (expected `requires`, `modifies`, `ordering`, `exits`, `unsafe_boundary`, or `ensures`)"),
                ));
            }
        }

        if i < trees.len() {
            match &trees[i] {
                TokenTree::Punct(p) if p.as_char() == ',' => {
                    i += 1;
                }
                other => {
                    return Err(Error::new(
                        other.span(),
                        "expected `,` between clauses in #[contract(...)]",
                    ));
                }
            }
        }
    }

    if !seen_requires && !seen_ensures && exits.is_none() {
        return Err(Error::new(
            Span::call_site(),
            "#[contract(...)] requires at least one `requires(...)`, `ensures(...)`, or `exits(...)` clause",
        ));
    }

    Ok(ParsedClauses {
        requires,
        ensures,
        modifies,
        ordering,
        exits,
        decreases,
        progress,
        unsafe_boundary,
        excluded_derives,
    })
}

fn parse_clauses(attr: TokenStream) -> Result<ParsedClauses, Error> {
    parse_clauses_inner(attr, false)
}

fn is_contract_attr(group: &Group) -> bool {
    let trees: Vec<TokenTree> = group.stream().into_iter().collect();
    if trees.is_empty() {
        return false;
    }
    // Matches `#[contract(...)]` or `#[...::contract(...)]`
    let mut last_ident = None;
    for t in &trees {
        match t {
            TokenTree::Ident(id) => last_ident = Some(id.to_string()),
            TokenTree::Punct(p) if p.as_char() == ':' => {}
            TokenTree::Group(_) => break,
            _ => break,
        }
    }
    matches!(last_ident.as_deref(), Some("contract"))
}

fn flatten_none_groups(stream: &TokenStream) -> Vec<TokenTree> {
    let mut out = Vec::new();
    for tt in stream.clone() {
        if let TokenTree::Group(g) = &tt {
            if g.delimiter() == Delimiter::None {
                out.extend(flatten_none_groups(&g.stream()));
                continue;
            }
        }
        out.push(tt);
    }
    out
}

fn validate_target_item(item: &TokenStream) -> Result<(), Error> {
    let trees: Vec<TokenTree> = flatten_none_groups(item);
    if trees.is_empty() {
        return Err(Error::new(
            Span::call_site(),
            "#[contract] must annotate a function definition",
        ));
    }
    let mut i = 0;
    // Scan leading outer attributes (`#[...]`) and reject duplicate #[contract] annotations.
    while i < trees.len() {
        if let TokenTree::Punct(p) = &trees[i] {
            if p.as_char() == '#' {
                if let Some(TokenTree::Group(g)) = trees.get(i + 1) {
                    if g.delimiter() == Delimiter::Bracket {
                        if is_contract_attr(g) {
                            return Err(Error::new(
                                g.span(),
                                "duplicate #[contract] attribute on the same function",
                            ));
                        }
                        i += 2;
                        continue;
                    }
                }
            }
        }
        break;
    }

    // Optional visibility (`pub` or `pub(...)`)
    if let Some(TokenTree::Ident(id)) = trees.get(i) {
        if id.to_string() == "pub" {
            i += 1;
            if let Some(TokenTree::Group(g)) = trees.get(i) {
                if g.delimiter() == Delimiter::Parenthesis {
                    i += 1;
                }
            }
        }
    }

    // Optional function qualifiers: `default`, `const`, `async`, `unsafe`, `extern ["ABI"]`
    while let Some(TokenTree::Ident(id)) = trees.get(i) {
        let s = id.to_string();
        if matches!(s.as_str(), "default" | "const" | "async" | "unsafe") {
            i += 1;
            continue;
        }
        if s == "extern" {
            i += 1;
            if let Some(TokenTree::Literal(_)) = trees.get(i) {
                i += 1;
            }
            continue;
        }
        break;
    }

    match trees.get(i) {
        Some(TokenTree::Ident(id)) if id.to_string() == "fn" => {}
        Some(other) => {
            return Err(Error::new(
                other.span(),
                "#[contract] can only be applied to function definitions (`fn`), not this item",
            ));
        }
        None => {
            return Err(Error::new(
                Span::call_site(),
                "#[contract] can only be applied to function definitions (`fn`)",
            ));
        }
    }

    // Accept either a function body `{ ... }` or a bodyless trait method declaration `;`.
    match trees.last() {
        Some(TokenTree::Group(g)) if g.delimiter() == Delimiter::Brace => Ok(()),
        Some(TokenTree::Punct(p)) if p.as_char() == ';' => Ok(()),
        Some(other) => Err(Error::new(
            other.span(),
            "#[contract] requires a function definition `{ ... }` or trait method declaration `;`",
        )),
        None => Err(Error::new(
            Span::call_site(),
            "#[contract] requires a function definition `{ ... }` or trait method declaration `;`",
        )),
    }
}

fn json_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len() + 2);
    out.push('"');
    for ch in input.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn encode_base64(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((triple >> 6) & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(triple & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

fn encode_clauses_json(clauses: &ParsedClauses) -> String {
    let reqs = clauses
        .requires
        .iter()
        .map(|s| json_escape(s))
        .collect::<Vec<_>>()
        .join(",");
    let enss = clauses
        .ensures
        .iter()
        .map(|s| json_escape(s))
        .collect::<Vec<_>>()
        .join(",");
    let mods = clauses
        .modifies
        .iter()
        .map(|s| json_escape(s))
        .collect::<Vec<_>>()
        .join(",");
    let ordering = clauses
        .ordering
        .as_ref()
        .map(|s| format!(r#""ordering":{},"#, json_escape(s)))
        .unwrap_or_default();
    let exits = clauses
        .exits
        .as_ref()
        .map(|s| format!(r#""exits":{},"#, json_escape(s)))
        .unwrap_or_default();
    let decreases = clauses
        .decreases
        .as_ref()
        .map(|s| format!(r#""decreases":{},"#, json_escape(s)))
        .unwrap_or_default();
    let progress = clauses
        .progress
        .as_ref()
        .map(|p| {
            let assumes = p
                .assumes
                .iter()
                .map(|a| json_escape(a))
                .collect::<Vec<_>>()
                .join(",");
            format!(
                r#""progress":{{"assumes":[{assumes}],"eventually":{}}},"#,
                json_escape(&p.eventually)
            )
        })
        .unwrap_or_default();
    let unsafe_boundary = clauses
        .unsafe_boundary
        .as_ref()
        .map(|ub| {
            format!(
                r#""unsafe_boundary":{{"id":{},"safety":{}}},"#,
                json_escape(&ub.id),
                json_escape(&ub.safety)
            )
        })
        .unwrap_or_default();
    let excluded_derives = if clauses.excluded_derives.is_empty() {
        String::new()
    } else {
        let items = clauses
            .excluded_derives
            .iter()
            .map(|ex| {
                format!(
                    r#"{{"fix":{},"reason":{},"trait_name":{}}}"#,
                    json_escape(&ex.fix),
                    json_escape(&ex.reason),
                    json_escape(&ex.trait_name)
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        format!(r#""excluded_derives":[{items}],"#)
    };
    format!(
        "{{\"ensures\":[{enss}],{decreases}{excluded_derives}{exits}\"macro_version\":{},\"modifies\":[{mods}],{ordering}{progress}\"requires\":[{reqs}],\"schema_version\":1,{unsafe_boundary}}}",
        json_escape(MACRO_VERSION)
    )
    .replace(",}", "}")
}

fn encode_metadata(clauses: &ParsedClauses) -> String {
    let payload = encode_clauses_json(clauses);
    format!("{METADATA_PREFIX}{}", encode_base64(payload.as_bytes()))
}

fn build_doc_attr(value: &str) -> TokenStream {
    // Emits `#[doc = "cpp-contracts:v1:<base64>"]`
    let inner = vec![
        TokenTree::Ident(Ident::new("doc", Span::call_site())),
        TokenTree::Punct(Punct::new('=', Spacing::Alone)),
        TokenTree::Literal(Literal::string(value)),
    ];
    let group = Group::new(Delimiter::Bracket, inner.into_iter().collect());
    vec![
        TokenTree::Punct(Punct::new('#', Spacing::Alone)),
        TokenTree::Group(group),
    ]
    .into_iter()
    .collect()
}

fn validate_derive_target_item(item: &TokenStream) -> Result<(), Error> {
    let trees: Vec<TokenTree> = flatten_none_groups(item);
    if trees.is_empty() {
        return Err(Error::new(
            Span::call_site(),
            "#[contract_derives] must annotate a struct, enum, or union definition",
        ));
    }
    let mut i = 0;
    while i < trees.len() {
        if let TokenTree::Punct(p) = &trees[i] {
            if p.as_char() == '#' {
                if let Some(TokenTree::Group(g)) = trees.get(i + 1) {
                    if g.delimiter() == Delimiter::Bracket {
                        i += 2;
                        continue;
                    }
                }
            }
        }
        break;
    }
    if let Some(TokenTree::Ident(id)) = trees.get(i) {
        if id.to_string() == "pub" {
            i += 1;
            if let Some(TokenTree::Group(g)) = trees.get(i) {
                if g.delimiter() == Delimiter::Parenthesis {
                    i += 1;
                }
            }
        }
    }
    match trees.get(i) {
        Some(TokenTree::Ident(id))
            if matches!(id.to_string().as_str(), "struct" | "enum" | "union") =>
        {
            Ok(())
        }
        Some(other) => Err(Error::new(
            other.span(),
            "#[contract_derives] can only be applied to `struct`, `enum`, or `union` definitions",
        )),
        None => Err(Error::new(
            Span::call_site(),
            "#[contract_derives] can only be applied to `struct`, `enum`, or `union` definitions",
        )),
    }
}

/// Attach a versioned, inert `cpp-contracts` specification to a `struct`, `enum`,
/// or `union` so compiler-generated `#[derive(...)]` impl methods on that type
/// inherit the declared contract and are verified against their extracted MIR.
///
/// Temporary derive exclusions require explicit `reason` and `fix` metadata:
/// `#[contract_derives(ensures(true), exclude(SomeTrait, reason = "...", fix = "..."))]`
#[proc_macro_attribute]
pub fn contract_derives(attr: TokenStream, item: TokenStream) -> TokenStream {
    let clauses = match parse_clauses_inner(attr, true) {
        Ok(c) => c,
        Err(err) => return err.into_compile_error(),
    };
    if let Err(err) = validate_derive_target_item(&item) {
        return err.into_compile_error();
    }
    let metadata =
        encode_metadata(&clauses).replacen("cpp-contracts:", "cpp-contracts-derives:", 1);
    let mut output = build_doc_attr(&metadata);
    output.extend(item);
    output
}

fn parse_trait_contract_block(
    input: TokenStream,
) -> Result<(String, Vec<(String, ParsedClauses)>), Error> {
    let trees = flatten_none_groups(&input);
    let mut i = 0;
    match trees.get(i) {
        Some(TokenTree::Ident(id)) if id.to_string() == "trait" => i += 1,
        Some(other) => {
            return Err(Error::new(
                other.span(),
                "`trait_contract!` expects `trait path::ToTrait { #[contract(...)] fn method(...); }`",
            ));
        }
        None => {
            return Err(Error::new(
                Span::call_site(),
                "empty `trait_contract!` invocation",
            ));
        }
    }
    // Parse trait path (e.g. `core::fmt::Debug` or `yoke::Yokeable`)
    let mut trait_path = String::new();
    let path_span = trees
        .get(i)
        .map(|t| t.span())
        .unwrap_or_else(Span::call_site);
    while let Some(tok) = trees.get(i) {
        match tok {
            TokenTree::Ident(seg) => {
                if !trait_path.is_empty() && !trait_path.ends_with("::") {
                    return Err(Error::new(seg.span(), "expected `::` or `{` in trait path"));
                }
                trait_path.push_str(&seg.to_string());
                i += 1;
            }
            TokenTree::Punct(p) if p.as_char() == ':' => {
                if matches!(trees.get(i + 1), Some(TokenTree::Punct(p2)) if p2.as_char() == ':') {
                    trait_path.push_str("::");
                    i += 2;
                } else {
                    return Err(Error::new(p.span(), "expected `::` in trait path"));
                }
            }
            TokenTree::Group(g) if g.delimiter() == Delimiter::Brace => break,
            TokenTree::Punct(p) if p.as_char() == '<' => {
                // Skip optional generic parameters on trait header `<'a, T>`
                let mut depth = 0i32;
                while let Some(gt) = trees.get(i) {
                    if let TokenTree::Punct(gp) = gt {
                        if gp.as_char() == '<' {
                            depth += 1;
                        } else if gp.as_char() == '>' {
                            depth -= 1;
                            if depth == 0 {
                                i += 1;
                                break;
                            }
                        }
                    }
                    i += 1;
                }
                break;
            }
            other => {
                return Err(Error::new(
                    other.span(),
                    "unexpected token in `trait_contract!` trait header",
                ));
            }
        }
    }
    if trait_path.is_empty() || trait_path.ends_with("::") {
        return Err(Error::new(
            path_span,
            "invalid trait path in `trait_contract!`",
        ));
    }
    let body_group = match trees.get(i) {
        Some(TokenTree::Group(g)) if g.delimiter() == Delimiter::Brace => g,
        Some(other) => {
            return Err(Error::new(
                other.span(),
                "expected `{ ... }` body after trait path in `trait_contract!`",
            ));
        }
        None => {
            return Err(Error::new(
                path_span,
                "expected `{ ... }` body after trait path in `trait_contract!`",
            ));
        }
    };
    if i + 1 < trees.len() {
        return Err(Error::new(
            trees[i + 1].span(),
            "unexpected trailing tokens after `trait_contract!` body",
        ));
    }

    let body_trees = flatten_none_groups(&body_group.stream());
    let mut methods = Vec::new();
    let mut j = 0;
    while j < body_trees.len() {
        let mut contract_clauses: Option<ParsedClauses> = None;
        while j < body_trees.len() {
            if let TokenTree::Punct(p) = &body_trees[j] {
                if p.as_char() == '#' {
                    if let Some(TokenTree::Group(attr_g)) = body_trees.get(j + 1) {
                        if attr_g.delimiter() == Delimiter::Bracket {
                            if is_contract_attr(attr_g) {
                                let attr_trees = flatten_none_groups(&attr_g.stream());
                                let Some(arg_g) = attr_trees.iter().find_map(|t| match t {
                                    TokenTree::Group(g)
                                        if g.delimiter() == Delimiter::Parenthesis =>
                                    {
                                        Some(g)
                                    }
                                    _ => None,
                                }) else {
                                    return Err(Error::new(
                                        attr_g.span(),
                                        "`#[contract(...)]` in `trait_contract!` requires arguments",
                                    ));
                                };
                                let parsed = parse_clauses(arg_g.stream())?;
                                if contract_clauses.replace(parsed).is_some() {
                                    return Err(Error::new(
                                        attr_g.span(),
                                        "duplicate `#[contract]` on method in `trait_contract!`",
                                    ));
                                }
                            }
                            j += 2;
                            continue;
                        }
                    }
                }
            }
            break;
        }
        // Optional qualifiers (`unsafe`, `async`, `const`)
        while let Some(TokenTree::Ident(id)) = body_trees.get(j) {
            if matches!(id.to_string().as_str(), "unsafe" | "async" | "const") {
                j += 1;
            } else {
                break;
            }
        }
        match body_trees.get(j) {
            Some(TokenTree::Ident(id)) if id.to_string() == "fn" => j += 1,
            Some(other) => {
                return Err(Error::new(
                    other.span(),
                    "expected `fn <name>(...);` inside `trait_contract!`",
                ));
            }
            None => break,
        }
        let (method_name, method_span) = match body_trees.get(j) {
            Some(TokenTree::Ident(id)) => (id.to_string(), id.span()),
            Some(other) => {
                return Err(Error::new(
                    other.span(),
                    "expected method name after `fn` in `trait_contract!`",
                ));
            }
            None => {
                return Err(Error::new(
                    body_group.span(),
                    "expected method name after `fn` in `trait_contract!`",
                ));
            }
        };
        j += 1;
        let clauses = contract_clauses.ok_or_else(|| {
            Error::new(
                method_span,
                format!("method `{method_name}` in `trait_contract!` requires a `#[contract(...)]` attribute"),
            )
        })?;
        // Advance past signature until `;`
        let mut found_semi = false;
        while j < body_trees.len() {
            if let TokenTree::Punct(p) = &body_trees[j] {
                if p.as_char() == ';' {
                    j += 1;
                    found_semi = true;
                    break;
                }
            }
            j += 1;
        }
        if !found_semi {
            return Err(Error::new(
                method_span,
                format!("expected `;` terminating method `{method_name}` in `trait_contract!`"),
            ));
        }
        methods.push((method_name, clauses));
    }

    if methods.is_empty() {
        return Err(Error::new(
            body_group.span(),
            "`trait_contract!` must declare at least one method with `#[contract(...)]`",
        ));
    }

    Ok((trait_path, methods))
}

/// Declare behavioral subtyping contracts for an external trait so every local
/// `impl` (handwritten or `#[derive]`) inherits per-method contracts and is
/// verified against its real extracted MIR.
///
/// Example:
/// ```ignore
/// cpp_contracts_macros::trait_contract! {
///     trait core::fmt::Debug {
///         #[contract(ensures(true))]
///         fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result;
///     }
/// }
/// ```
#[proc_macro]
pub fn trait_contract(input: TokenStream) -> TokenStream {
    let (trait_path, methods) = match parse_trait_contract_block(input) {
        Ok(v) => v,
        Err(err) => return err.into_compile_error(),
    };
    let methods_json = methods
        .iter()
        .map(|(name, clauses)| {
            format!(
                r#"{{"contract":{},"name":{}}}"#,
                encode_clauses_json(clauses),
                json_escape(name)
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    let payload = format!(
        r#"{{"macro_version":{},"methods":[{methods_json}],"schema_version":1,"trait_path":{}}}"#,
        json_escape(MACRO_VERSION),
        json_escape(&trait_path)
    );
    let doc_value = format!(
        "cpp-contracts-trait:v1:{}",
        encode_base64(payload.as_bytes())
    );
    let mut out = build_doc_attr(&doc_value);
    // Emit `const _: () = ();` so the doc attribute attaches to a zero-overhead
    // local HIR item discoverable by `cpp-contracts-rustc-driver`.
    out.extend([
        TokenTree::Ident(Ident::new("const", Span::call_site())),
        TokenTree::Ident(Ident::new("_", Span::call_site())),
        TokenTree::Punct(Punct::new(':', Spacing::Alone)),
        TokenTree::Group(Group::new(Delimiter::Parenthesis, TokenStream::new())),
        TokenTree::Punct(Punct::new('=', Spacing::Alone)),
        TokenTree::Group(Group::new(Delimiter::Parenthesis, TokenStream::new())),
        TokenTree::Punct(Punct::new(';', Spacing::Alone)),
    ]);
    out
}

/// Declare an explicit `#340` external crate or FFI boundary specification bound
struct ParsedExternBoundary {
    id: String,
    safety: String,
    may_panic: Vec<String>,
}

fn parse_string_array(group: &Group, key: &str) -> Result<Vec<String>, Error> {
    let trees = flatten_none_groups(&group.stream());
    let mut items = Vec::new();
    let mut i = 0;
    while i < trees.len() {
        match &trees[i] {
            TokenTree::Literal(lit) => {
                let s = unquote_string_literal(&lit.to_string(), lit.span())?;
                if s.trim().is_empty() {
                    return Err(Error::new(
                        lit.span(),
                        format!("entries in `{key}` must be non-empty string literals"),
                    ));
                }
                items.push(s);
                i += 1;
            }
            other => {
                return Err(Error::new(
                    other.span(),
                    format!("expected string literal inside `{key} = [...]`"),
                ));
            }
        }
        if let Some(tok) = trees.get(i) {
            match tok {
                TokenTree::Punct(p) if p.as_char() == ',' => i += 1,
                other => {
                    return Err(Error::new(
                        other.span(),
                        format!("expected `,` between entries in `{key} = [...]`"),
                    ));
                }
            }
        }
    }
    Ok(items)
}

fn parse_extern_boundary_clause(group: &Group) -> Result<ParsedExternBoundary, Error> {
    let trees = flatten_none_groups(&group.stream());
    let mut id: Option<String> = None;
    let mut safety: Option<String> = None;
    let mut may_panic: Option<Vec<String>> = None;
    let mut i = 0;
    while i < trees.len() {
        let (key, key_span) = match &trees[i] {
            TokenTree::Ident(ident) => (ident.to_string(), ident.span()),
            other => {
                return Err(Error::new(
                    other.span(),
                    "expected `id = \"...\"`, `safety = \"...\"`, or `may_panic = [...]` inside `#[boundary(...)]`",
                ));
            }
        };
        i += 1;
        match trees.get(i) {
            Some(TokenTree::Punct(p)) if p.as_char() == '=' => i += 1,
            Some(other) => {
                return Err(Error::new(
                    other.span(),
                    format!("expected `=` after `{key}` in `#[boundary(...)]`"),
                ));
            }
            None => {
                return Err(Error::new(
                    key_span,
                    format!("expected `=` after `{key}` in `#[boundary(...)]`"),
                ));
            }
        }
        match key.as_str() {
            "id" | "safety" => {
                let val = match trees.get(i) {
                    Some(TokenTree::Literal(lit)) => {
                        let s = unquote_string_literal(&lit.to_string(), lit.span())?;
                        if s.trim().is_empty() {
                            return Err(Error::new(
                                lit.span(),
                                format!("`{key}` in `#[boundary(...)]` must be non-empty"),
                            ));
                        }
                        i += 1;
                        s
                    }
                    Some(other) => {
                        return Err(Error::new(
                            other.span(),
                            format!("expected string literal for `{key}` in `#[boundary(...)]`"),
                        ));
                    }
                    None => {
                        return Err(Error::new(
                            key_span,
                            format!("expected string literal for `{key}` in `#[boundary(...)]`"),
                        ));
                    }
                };
                if key == "id" {
                    if id.replace(val).is_some() {
                        return Err(Error::new(key_span, "duplicate `id` in `#[boundary(...)]`"));
                    }
                } else if safety.replace(val).is_some() {
                    return Err(Error::new(
                        key_span,
                        "duplicate `safety` in `#[boundary(...)]`",
                    ));
                }
            }
            "may_panic" => {
                let list = match trees.get(i) {
                    Some(TokenTree::Group(g)) if g.delimiter() == Delimiter::Bracket => {
                        i += 1;
                        parse_string_array(g, "may_panic")?
                    }
                    Some(other) => {
                        return Err(Error::new(
                            other.span(),
                            "expected `[...]` string list for `may_panic` in `#[boundary(...)]`",
                        ));
                    }
                    None => {
                        return Err(Error::new(
                            key_span,
                            "expected `[...]` string list for `may_panic` in `#[boundary(...)]`",
                        ));
                    }
                };
                if may_panic.replace(list).is_some() {
                    return Err(Error::new(
                        key_span,
                        "duplicate `may_panic` in `#[boundary(...)]`",
                    ));
                }
            }
            _ => {
                return Err(Error::new(
                    key_span,
                    format!("unknown key `{key}` in `#[boundary(...)]` (expected `id`, `safety`, or `may_panic`)"),
                ));
            }
        }
        if let Some(tok) = trees.get(i) {
            match tok {
                TokenTree::Punct(p) if p.as_char() == ',' => i += 1,
                other => {
                    return Err(Error::new(
                        other.span(),
                        "expected `,` between fields in `#[boundary(...)]`",
                    ));
                }
            }
        }
    }
    let id =
        id.ok_or_else(|| Error::new(group.span(), "`#[boundary(...)]` requires `id = \"...\"`"))?;
    let safety = safety.ok_or_else(|| {
        Error::new(
            group.span(),
            "`#[boundary(...)]` requires `safety = \"...\"`",
        )
    })?;
    Ok(ParsedExternBoundary {
        id,
        safety,
        may_panic: may_panic.unwrap_or_default(),
    })
}

/// Declare crate-level or function-level external boundaries for third-party crates,
/// mapping each external crate or function path to a validated entry in
/// `contracts/boundaries.toml` (#503 C-2).
///
/// Example:
/// ```ignore
/// cpp_contracts_macros::extern_contract! {
///     #[boundary(
///         id = "ffi/tls-openssl-and-rustls",
///         safety = "OpenSSL C FFI",
///         may_panic = ["openssl::ssl::SslConnector::builder"]
///     )]
///     extern crate openssl;
/// }
/// ```
#[proc_macro]
pub fn extern_contract(input: TokenStream) -> TokenStream {
    let trees = flatten_none_groups(&input);
    let mut entries: Vec<(String, String, ParsedExternBoundary)> = Vec::new();
    let mut i = 0;
    while i < trees.len() {
        let mut boundary: Option<ParsedExternBoundary> = None;
        while i < trees.len() {
            if let TokenTree::Punct(p) = &trees[i] {
                if p.as_char() == '#' {
                    if let Some(TokenTree::Group(attr_g)) = trees.get(i + 1) {
                        if attr_g.delimiter() == Delimiter::Bracket {
                            let attr_trees = flatten_none_groups(&attr_g.stream());
                            let is_boundary = matches!(
                                attr_trees.first(),
                                Some(TokenTree::Ident(id)) if id.to_string() == "boundary"
                            );
                            if is_boundary {
                                let Some(arg_g) = attr_trees.iter().find_map(|t| match t {
                                    TokenTree::Group(g)
                                        if g.delimiter() == Delimiter::Parenthesis =>
                                    {
                                        Some(g)
                                    }
                                    _ => None,
                                }) else {
                                    return Error::new(
                                        attr_g.span(),
                                        "`#[boundary(...)]` requires `id = \"...\", safety = \"...\"`",
                                    )
                                    .into_compile_error();
                                };
                                match parse_extern_boundary_clause(arg_g) {
                                    Ok(parsed) => {
                                        if boundary.replace(parsed).is_some() {
                                            return Error::new(
                                                attr_g.span(),
                                                "duplicate `#[boundary(...)]` in `extern_contract!`",
                                            )
                                            .into_compile_error();
                                        }
                                    }
                                    Err(err) => return err.into_compile_error(),
                                }
                            }
                            i += 2;
                            continue;
                        }
                    }
                }
            }
            break;
        }
        let Some(ub) = boundary else {
            let sp = trees
                .get(i)
                .map(|t| t.span())
                .unwrap_or_else(Span::call_site);
            return Error::new(
                sp,
                "`extern_contract!` entry requires `#[boundary(id = \"...\", safety = \"...\")]`",
            )
            .into_compile_error();
        };
        let (kind, target_span) = match trees.get(i) {
            Some(TokenTree::Ident(id)) if id.to_string() == "extern" => {
                i += 1;
                match trees.get(i) {
                    Some(TokenTree::Ident(k)) if k.to_string() == "crate" => {
                        let sp = k.span();
                        i += 1;
                        ("crate", sp)
                    }
                    Some(other) => {
                        return Error::new(
                            other.span(),
                            "expected `crate` after `extern` in `extern_contract!`",
                        )
                        .into_compile_error();
                    }
                    None => {
                        return Error::new(id.span(), "expected `crate <name>;` after `extern`")
                            .into_compile_error();
                    }
                }
            }
            Some(TokenTree::Ident(id)) if id.to_string() == "fn" => {
                let sp = id.span();
                i += 1;
                ("fn", sp)
            }
            Some(other) => {
                return Error::new(
                    other.span(),
                    "expected `extern crate <name>;` or `fn <path>;` in `extern_contract!`",
                )
                .into_compile_error();
            }
            None => break,
        };
        let mut target = String::new();
        while let Some(tok) = trees.get(i) {
            match tok {
                TokenTree::Punct(p) if p.as_char() == ';' => {
                    i += 1;
                    break;
                }
                TokenTree::Ident(seg) => {
                    target.push_str(&seg.to_string());
                    i += 1;
                }
                TokenTree::Punct(p) if p.as_char() == ':' => {
                    target.push(':');
                    i += 1;
                }
                other => {
                    return Error::new(
                        other.span(),
                        "unexpected token in `extern_contract!` target path",
                    )
                    .into_compile_error();
                }
            }
        }
        if target.trim().is_empty() {
            return Error::new(target_span, "empty target in `extern_contract!`")
                .into_compile_error();
        }
        entries.push((kind.to_string(), target, ub));
    }
    if entries.is_empty() {
        return Error::new(
            Span::call_site(),
            "`extern_contract!` requires at least one boundary entry",
        )
        .into_compile_error();
    }
    let items_json = entries
        .iter()
        .map(|(k, t, ub)| {
            let may_panic_json = ub
                .may_panic
                .iter()
                .map(|p| json_escape(p))
                .collect::<Vec<_>>()
                .join(",");
            format!(
                r#"{{"id":{},"kind":{},"may_panic":[{may_panic_json}],"safety":{},"target":{}}}"#,
                json_escape(&ub.id),
                json_escape(k),
                json_escape(&ub.safety),
                json_escape(t)
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    let payload = format!(
        r#"{{"entries":[{items_json}],"macro_version":{},"schema_version":1}}"#,
        json_escape(MACRO_VERSION)
    );
    let doc_value = format!(
        "cpp-contracts-extern:v1:{}",
        encode_base64(payload.as_bytes())
    );
    let mut out = build_doc_attr(&doc_value);
    out.extend([
        TokenTree::Ident(Ident::new("const", Span::call_site())),
        TokenTree::Ident(Ident::new("_", Span::call_site())),
        TokenTree::Punct(Punct::new(':', Spacing::Alone)),
        TokenTree::Group(Group::new(Delimiter::Parenthesis, TokenStream::new())),
        TokenTree::Punct(Punct::new('=', Spacing::Alone)),
        TokenTree::Group(Group::new(Delimiter::Parenthesis, TokenStream::new())),
        TokenTree::Punct(Punct::new(';', Spacing::Alone)),
    ]);
    out
}

/// Attach a versioned, inert representation invariant to a `struct` or `enum`.
///
/// The invariant expression is assumed upon entry to methods taking `self` /
/// `&self` / `&mut self`, and checked upon exit of constructors and `&mut self`
/// methods (#501).
///
/// Example:
/// ```ignore
/// #[contract_invariant(self.shard_count > 0 && self.len <= self.cap)]
/// pub struct Ring { shard_count: u16, len: usize, cap: usize }
/// ```
#[proc_macro_attribute]
pub fn contract_invariant(attr: TokenStream, item: TokenStream) -> TokenStream {
    let toks = match tokenize(attr) {
        Ok(t) => t,
        Err(err) => return err.into_compile_error(),
    };
    let mut parser = ExprParser::new(&toks, "requires", Span::call_site());
    let expr = match parser.parse_full() {
        Ok(e) => e,
        Err(err) => return err.into_compile_error(),
    };
    if let Err(err) = validate_derive_target_item(&item) {
        return err.into_compile_error();
    }
    let payload = format!(
        r#"{{"invariant":{},"macro_version":{},"schema_version":1}}"#,
        json_escape(&expr),
        json_escape(MACRO_VERSION)
    );
    let doc_value = format!(
        "cpp-contracts-invariant:v1:{}",
        encode_base64(payload.as_bytes())
    );
    let mut output = build_doc_attr(&doc_value);
    output.extend(item);
    output
}

/// Attach a versioned, inert `cpp-contracts` specification to a Rust function.
///
/// Example:
/// ```ignore
/// #[contract(
///     requires(true),
///     ensures(result <= a && result <= b && (result == a || result == b))
/// )]
/// pub fn min_u32(a: u32, b: u32) -> u32 {
///     if a <= b { a } else { b }
/// }
/// ```
#[proc_macro_attribute]
pub fn contract(attr: TokenStream, item: TokenStream) -> TokenStream {
    let clauses = match parse_clauses(attr) {
        Ok(c) => c,
        Err(err) => return err.into_compile_error(),
    };
    if let Err(err) = validate_target_item(&item) {
        return err.into_compile_error();
    }
    let metadata = encode_metadata(&clauses);
    let mut output = build_doc_attr(&metadata);
    output.extend(item);
    output
}

/// Declare an explicit default contract specification for macro-expanded
/// functions in the enclosing module or crate (for example, benchmark or CLI
/// harness macros where Rust syntax cannot attach `#[contract(...)]` directly
/// to generated functions).
///
/// Handwritten functions never inherit `contract_macros!(...)` and continue to
/// fail closed as `unproved` unless explicitly annotated.
#[proc_macro]
pub fn contract_macros(input: TokenStream) -> TokenStream {
    let clauses = match parse_clauses(input) {
        Ok(c) => c,
        Err(err) => return err.into_compile_error(),
    };
    let metadata = encode_metadata(&clauses);
    let doc_value = metadata.replacen(METADATA_PREFIX, "cpp-contracts-macros:v1:", 1);
    let mut out = build_doc_attr(&doc_value);
    out.extend([
        TokenTree::Ident(Ident::new("const", Span::call_site())),
        TokenTree::Ident(Ident::new("_", Span::call_site())),
        TokenTree::Punct(Punct::new(':', Spacing::Alone)),
        TokenTree::Group(Group::new(Delimiter::Parenthesis, TokenStream::new())),
        TokenTree::Punct(Punct::new('=', Spacing::Alone)),
        TokenTree::Group(Group::new(Delimiter::Parenthesis, TokenStream::new())),
        TokenTree::Punct(Punct::new(';', Spacing::Alone)),
    ]);
    out
}
