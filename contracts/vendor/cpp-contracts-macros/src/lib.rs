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
                if !is_valid_int_literal(&s) {
                    return Err(Error::new(
                        lit.span(),
                        format!(
                            "unsupported literal in contract expression: `{s}` (expected unsigned integer or bool)"
                        ),
                    ));
                }
                out.push(Tok {
                    kind: TokKind::IntLit(s),
                    span: lit.span(),
                });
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
                        let [
                            Tok {
                                kind: TokKind::IntLit(value),
                                ..
                            },
                        ] = inner.as_slice()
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
                if *b { "true".into() } else { "false".into() }
            }
            TokKind::IntLit(lit) => {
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
        // Named scalar fields and explicit wrapping methods.
        while let Some(Tok {
            kind: TokKind::Dot,
            span: dot_span,
        }) = self.peek()
        {
            let dot_sp = *dot_span;
            self.pos += 1;
            let Some(Tok {
                kind: TokKind::Ident(method),
                span: m_span,
            }) = self.peek()
            else {
                return Err(Error::new(
                    dot_sp,
                    "expected method name after `.` in contract expression",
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
            if method_name == "cast_unsigned" {
                if !matches!(self.toks.get(self.pos + 1), Some(Tok { kind: TokKind::LParen(args), .. }) if args.is_empty())
                {
                    return Err(Error::new(method_sp, "cast_unsigned takes no arguments"));
                }
                self.pos += 2;
                expr = format!("{expr}.cast_unsigned()");
                continue;
            }
            if !matches!(
                method_name.as_str(),
                "wrapping_add" | "wrapping_sub" | "wrapping_mul"
            ) {
                return Err(Error::new(
                    method_sp,
                    format!(
                        "unsupported method `.{method_name}(...)` in contract expression (supported: cast_unsigned, wrapping_add, wrapping_sub, wrapping_mul)"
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
        if !matches!(name, "old" | "math" | "machine") {
            return Err(Error::new(
                name_span,
                format!(
                    "unsupported call `{name}(...)` in scalar contract expression (supported: old, math, machine)"
                ),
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

struct ParsedClauses {
    requires: Vec<String>,
    ensures: Vec<String>,
    modifies: Vec<String>,
    ordering: Option<String>,
}

fn parse_clauses(attr: TokenStream) -> Result<ParsedClauses, Error> {
    let trees: Vec<TokenTree> = attr.into_iter().collect();
    if trees.is_empty() {
        return Err(Error::new(
            Span::call_site(),
            "empty #[contract(...)] attribute: expected at least one `requires(...)` or `ensures(...)` clause",
        ));
    }
    let mut requires = Vec::new();
    let mut ensures = Vec::new();
    let mut modifies = Vec::new();
    let mut ordering = None;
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
                let [
                    Tok {
                        kind: TokKind::Ident(name),
                        ..
                    },
                ] = tokens.as_slice()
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
                let [
                    Tok {
                        kind: TokKind::Ident(name),
                        ..
                    },
                ] = tokens.as_slice()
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
            other => {
                return Err(Error::new(
                    clause_span,
                    format!(
                        "unknown contract clause `{other}` (expected `requires`, `modifies`, `ordering` or `ensures`)"
                    ),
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

    if !seen_requires && !seen_ensures {
        return Err(Error::new(
            Span::call_site(),
            "#[contract(...)] requires at least one `requires(...)` or `ensures(...)` clause",
        ));
    }

    Ok(ParsedClauses {
        requires,
        ensures,
        modifies,
        ordering,
    })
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

fn validate_target_item(item: &TokenStream) -> Result<(), Error> {
    let trees: Vec<TokenTree> = item.clone().into_iter().collect();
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

    // Require a function body `{ ... }` rather than a bodyless trait/extern declaration `;`.
    match trees.last() {
        Some(TokenTree::Group(g)) if g.delimiter() == Delimiter::Brace => Ok(()),
        Some(other) => Err(Error::new(
            other.span(),
            "#[contract] requires a function definition with a body `{ ... }`",
        )),
        None => Err(Error::new(
            Span::call_site(),
            "#[contract] requires a function definition with a body `{ ... }`",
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

fn encode_metadata(clauses: &ParsedClauses) -> String {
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
    let payload = format!(
        "{{\"ensures\":[{enss}],\"macro_version\":{},\"modifies\":[{mods}],{ordering}\"requires\":[{reqs}],\"schema_version\":1}}",
        json_escape(MACRO_VERSION)
    );
    format!("{METADATA_PREFIX}{}", encode_base64(payload.as_bytes()))
}

fn build_doc_attr(value: &str) -> TokenStream {
    // Emits `#[doc = "cpp-contracts:v1:<base64>"]`
    let mut inner = Vec::new();
    inner.push(TokenTree::Ident(Ident::new("doc", Span::call_site())));
    inner.push(TokenTree::Punct(Punct::new('=', Spacing::Alone)));
    inner.push(TokenTree::Literal(Literal::string(value)));
    let group = Group::new(Delimiter::Bracket, inner.into_iter().collect());
    vec![
        TokenTree::Punct(Punct::new('#', Spacing::Alone)),
        TokenTree::Group(group),
    ]
    .into_iter()
    .collect()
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
