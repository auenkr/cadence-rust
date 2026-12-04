//! Minimal port of the `xwb1989/sqlparser` subset used by Cadence's advanced
//! visibility query validators (ES and Pinot): tokenizer, WHERE/ORDER BY/LIMIT
//! parser and `sqlparser.Format`-compatible formatter.
#![allow(clippy::result_unit_err)]

// ---------------------------------------------------------------- tokenizer

#[derive(Debug, Clone, PartialEq)]
pub enum Tok {
    Ident(String),
    Back(String),
    Str(String),
    Num(String),
    Op(String),
    LParen,
    RParen,
    Comma,
    Star,
    Arith,
}

pub fn tokenize(s: &str) -> Result<Vec<Tok>, ()> {
    let c: Vec<char> = s.chars().collect();
    let mut i = 0;
    let mut out = Vec::new();
    while i < c.len() {
        let ch = c[i];
        if ch.is_whitespace() {
            i += 1;
        } else if ch == '\'' || ch == '"' {
            let q = ch;
            i += 1;
            let mut v = String::new();
            loop {
                if i >= c.len() {
                    return Err(());
                }
                let d = c[i];
                if d == q {
                    if i + 1 < c.len() && c[i + 1] == q {
                        v.push(q);
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                if d == '\\' {
                    if i + 1 >= c.len() {
                        return Err(());
                    }
                    let e = c[i + 1];
                    v.push(match e {
                        'n' => '\n',
                        't' => '\t',
                        'r' => '\r',
                        '0' => '\0',
                        o => o,
                    });
                    i += 2;
                    continue;
                }
                v.push(d);
                i += 1;
            }
            out.push(Tok::Str(v));
        } else if ch == '`' {
            i += 1;
            let mut v = String::new();
            loop {
                if i >= c.len() {
                    return Err(());
                }
                if c[i] == '`' {
                    i += 1;
                    break;
                }
                v.push(c[i]);
                i += 1;
            }
            out.push(Tok::Back(v));
        } else if ch.is_ascii_digit()
            || (ch == '-' && i + 1 < c.len() && c[i + 1].is_ascii_digit() && !prev_is_value(&out))
        {
            let st = i;
            i += 1;
            while i < c.len() && (c[i].is_ascii_digit() || c[i] == '.') {
                i += 1;
            }
            out.push(Tok::Num(c[st..i].iter().collect()));
        } else if ch.is_alphabetic() || ch == '_' || ch == '$' || ch == '@' {
            let st = i;
            while i < c.len()
                && (c[i].is_alphanumeric()
                    || c[i] == '_'
                    || c[i] == '$'
                    || c[i] == '.'
                    || c[i] == '@')
            {
                i += 1;
            }
            out.push(Tok::Ident(c[st..i].iter().collect()));
        } else if ch == '(' {
            out.push(Tok::LParen);
            i += 1;
        } else if ch == ')' {
            out.push(Tok::RParen);
            i += 1;
        } else if ch == ',' {
            out.push(Tok::Comma);
            i += 1;
        } else if ch == '*' {
            out.push(Tok::Star);
            i += 1;
        } else if matches!(ch, '+' | '-' | '/' | '%') {
            out.push(Tok::Arith);
            i += 1;
        } else if matches!(ch, '=' | '!' | '<' | '>') {
            let mut op = String::from(ch);
            if i + 1 < c.len() && matches!(c[i + 1], '=' | '>') {
                op.push(c[i + 1]);
                i += 1;
                if op == "<=" && i + 1 < c.len() && c[i + 1] == '>' {
                    op.push('>');
                    i += 1;
                }
            }
            i += 1;
            if op == "!" {
                return Err(());
            }
            if op == "<>" {
                op = "!=".into();
            }
            out.push(Tok::Op(op));
        } else {
            return Err(());
        }
    }
    Ok(out)
}

pub fn prev_is_value(out: &[Tok]) -> bool {
    matches!(
        out.last(),
        Some(Tok::Num(_))
            | Some(Tok::Str(_))
            | Some(Tok::Ident(_))
            | Some(Tok::Back(_))
            | Some(Tok::RParen)
    )
}

// ------------------------------------------------------------------- parser

#[derive(Debug, Clone, PartialEq)]
pub enum Operand {
    Col(String, bool), // name, backticked
    Val(String, bool), // raw value, quoted
    Tuple(Vec<(String, bool)>),
    Other(String),
}

#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
    And(Box<Expr>, Box<Expr>),
    Or(Box<Expr>, Box<Expr>),
    Not(Box<Expr>),
    Paren(Box<Expr>),
    Cmp(Operand, String, Operand),
    Range(Operand, bool, Operand, Operand),
    Is,
}

#[derive(Debug, Default)]
pub struct Parsed {
    pub where_: Option<Expr>,
    pub order: Vec<(Operand, String)>,
    pub limit: Option<(i64, i64)>, // (offset, count)
}

pub struct P {
    pub t: Vec<Tok>,
    pub i: usize,
}

pub fn kw(t: &Tok, k: &str) -> bool {
    matches!(t, Tok::Ident(s) if s.eq_ignore_ascii_case(k))
}

impl P {
    pub fn peek(&self) -> Option<&Tok> {
        self.t.get(self.i)
    }
    pub fn peek_kw(&self, k: &str) -> bool {
        self.peek().map(|t| kw(t, k)).unwrap_or(false)
    }
    pub fn eat_kw(&mut self, k: &str) -> bool {
        if self.peek_kw(k) {
            self.i += 1;
            true
        } else {
            false
        }
    }
    pub fn expr(&mut self) -> Result<Expr, ()> {
        self.or()
    }
    pub fn or(&mut self) -> Result<Expr, ()> {
        let mut l = self.and()?;
        while self.eat_kw("or") {
            let r = self.and()?;
            l = Expr::Or(Box::new(l), Box::new(r));
        }
        Ok(l)
    }
    pub fn and(&mut self) -> Result<Expr, ()> {
        let mut l = self.not()?;
        while self.eat_kw("and") {
            let r = self.not()?;
            l = Expr::And(Box::new(l), Box::new(r));
        }
        Ok(l)
    }
    pub fn not(&mut self) -> Result<Expr, ()> {
        if self.eat_kw("not") {
            let e = self.not()?;
            return Ok(Expr::Not(Box::new(e)));
        }
        self.cond()
    }
    /// Arithmetic on operands parses as a binary expression in Go's parser,
    /// which the validator then rejects as a non-column left side.
    pub fn operand(&mut self) -> Result<Operand, ()> {
        let mut o = self.operand_base()?;
        while matches!(self.peek(), Some(Tok::Arith | Tok::Star)) {
            self.i += 1;
            self.operand_base()?;
            o = Operand::Other("expr".into());
        }
        Ok(o)
    }
    pub fn operand_base(&mut self) -> Result<Operand, ()> {
        match self.peek().cloned() {
            Some(Tok::Back(s)) => {
                self.i += 1;
                Ok(Operand::Col(s, true))
            }
            Some(Tok::Str(s)) => {
                self.i += 1;
                Ok(Operand::Val(s, true))
            }
            Some(Tok::Num(s)) => {
                self.i += 1;
                Ok(Operand::Val(s, false))
            }
            Some(Tok::Ident(s)) => {
                self.i += 1;
                let l = s.to_ascii_lowercase();
                if l == "null" || l == "true" || l == "false" {
                    Ok(Operand::Other(l))
                } else {
                    Ok(Operand::Col(s, false))
                }
            }
            Some(Tok::LParen) => {
                // value tuple
                self.i += 1;
                let mut items = Vec::new();
                loop {
                    match self.peek().cloned() {
                        Some(Tok::Str(s)) => items.push((s, true)),
                        Some(Tok::Num(s)) => items.push((s, false)),
                        _ => return Err(()),
                    }
                    self.i += 1;
                    match self.peek() {
                        Some(Tok::Comma) => self.i += 1,
                        Some(Tok::RParen) => {
                            self.i += 1;
                            break;
                        }
                        _ => return Err(()),
                    }
                }
                Ok(Operand::Tuple(items))
            }
            _ => Err(()),
        }
    }
    pub fn cond(&mut self) -> Result<Expr, ()> {
        if matches!(self.peek(), Some(Tok::LParen)) {
            // parenthesised expression (a tuple can only follow in/not in)
            self.i += 1;
            let e = self.expr()?;
            if !matches!(self.peek(), Some(Tok::RParen)) {
                return Err(());
            }
            self.i += 1;
            return Ok(Expr::Paren(Box::new(e)));
        }
        let l = self.operand()?;
        let neg = {
            let save = self.i;
            if self.eat_kw("not") {
                if self.peek_kw("in") || self.peek_kw("like") || self.peek_kw("between") {
                    true
                } else {
                    self.i = save;
                    return Err(());
                }
            } else {
                false
            }
        };
        if self.eat_kw("between") {
            let a = self.operand()?;
            if !self.eat_kw("and") {
                return Err(());
            }
            let b = self.operand()?;
            return Ok(Expr::Range(l, neg, a, b));
        }
        if self.eat_kw("in") {
            let r = self.operand()?;
            if !matches!(r, Operand::Tuple(_)) {
                return Err(());
            }
            return Ok(Expr::Cmp(l, if neg { "not in" } else { "in" }.into(), r));
        }
        if self.eat_kw("like") {
            let r = self.operand()?;
            return Ok(Expr::Cmp(
                l,
                if neg { "not like" } else { "like" }.into(),
                r,
            ));
        }
        if self.eat_kw("is") {
            self.eat_kw("not");
            let _ = self.operand()?;
            return Ok(Expr::Is);
        }
        if let Some(Tok::Op(op)) = self.peek().cloned() {
            self.i += 1;
            let r = self.operand()?;
            return Ok(Expr::Cmp(l, op, r));
        }
        // A bare operand is valid SQL for Go's parser; the validator then
        // rejects it as "invalid where clause".
        if self.peek().is_none()
            || matches!(self.peek(), Some(Tok::RParen))
            || self.peek_kw("and")
            || self.peek_kw("or")
            || self.peek_kw("order")
            || self.peek_kw("limit")
        {
            return Ok(Expr::Is);
        }
        Err(())
    }
}

pub fn parse_clause(s: &str) -> Result<Parsed, ()> {
    let t = tokenize(s)?;
    let mut p = P { t, i: 0 };
    let mut out = Parsed::default();
    if !p.peek_kw("order") && !p.peek_kw("limit") && p.peek().is_some() {
        out.where_ = Some(p.expr()?);
    }
    if p.eat_kw("order") {
        if !p.eat_kw("by") {
            return Err(());
        }
        loop {
            let o = p.operand()?;
            let dir = if p.eat_kw("desc") {
                "desc"
            } else {
                p.eat_kw("asc");
                "asc"
            };
            out.order.push((o, dir.into()));
            if matches!(p.peek(), Some(Tok::Comma)) {
                p.i += 1;
            } else {
                break;
            }
        }
    }
    if p.eat_kw("limit") {
        let n1 = match p.peek().cloned() {
            Some(Tok::Num(n)) => n.parse::<i64>().map_err(|_| ())?,
            _ => return Err(()),
        };
        p.i += 1;
        if matches!(p.peek(), Some(Tok::Comma)) {
            p.i += 1;
            let n2 = match p.peek().cloned() {
                Some(Tok::Num(n)) => n.parse::<i64>().map_err(|_| ())?,
                _ => return Err(()),
            };
            p.i += 1;
            out.limit = Some((n1, n2));
        } else {
            out.limit = Some((0, n1));
        }
    }
    if p.peek().is_some() {
        return Err(());
    }
    Ok(out)
}

// --------------------------------------------------------------- formatting

pub fn esc_sql(s: &str) -> String {
    let mut o = String::with_capacity(s.len() + 2);
    for c in s.chars() {
        match c {
            '\'' => o.push_str("\\'"),
            '\\' => o.push_str("\\\\"),
            '\n' => o.push_str("\\n"),
            '\r' => o.push_str("\\r"),
            '\t' => o.push_str("\\t"),
            '\0' => o.push_str("\\0"),
            c => o.push(c),
        }
    }
    o
}

pub fn fmt_col(name: &str, _back: bool) -> String {
    if name.contains('.') {
        format!("`{name}`")
    } else {
        name.to_string()
    }
}

pub fn fmt_operand(o: &Operand) -> String {
    match o {
        Operand::Col(n, b) => fmt_col(n, *b),
        Operand::Val(v, true) => format!("'{}'", esc_sql(v)),
        Operand::Val(v, false) => v.clone(),
        Operand::Tuple(items) => {
            let v: Vec<String> = items
                .iter()
                .map(|(v, q)| {
                    if *q {
                        format!("'{}'", esc_sql(v))
                    } else {
                        v.clone()
                    }
                })
                .collect();
            format!("({})", v.join(", "))
        }
        Operand::Other(s) => s.clone(),
    }
}

pub fn fmt_expr(e: &Expr) -> String {
    match e {
        Expr::And(l, r) => format!("{} and {}", fmt_expr(l), fmt_expr(r)),
        Expr::Or(l, r) => format!("{} or {}", fmt_expr(l), fmt_expr(r)),
        Expr::Not(x) => format!("not {}", fmt_expr(x)),
        Expr::Paren(x) => format!("({})", fmt_expr(x)),
        Expr::Cmp(l, op, r) => format!("{} {} {}", fmt_operand(l), op, fmt_operand(r)),
        Expr::Range(l, n, a, b) => format!(
            "{} {}between {} and {}",
            fmt_operand(l),
            if *n { "not " } else { "" },
            fmt_operand(a),
            fmt_operand(b)
        ),
        Expr::Is => "is".into(),
    }
}
