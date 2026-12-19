//! Quote-aware shell tokenizer: one simple command per entry. Port of the awk tokenizer in the
//! bash `fleet-guard`. Best effort, not a shell parser: chains, subshells, `$( )`, backticks,
//! heredoc bodies and comments are handled; expansions are not evaluated.

#[derive(Clone, Copy, PartialEq)]
enum Open {
    /// `(` opened in normal mode.
    Paren,
    /// `$(` opened inside double quotes.
    Subst,
    /// Backtick opened inside double quotes.
    Tick,
}

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Normal,
    Single,
    Double,
}

#[derive(Default)]
struct Out {
    cmds: Vec<Vec<String>>,
    seg: Vec<String>,
    tok: String,
    has: bool,
}

impl Out {
    fn end_tok(&mut self) {
        if self.has {
            self.seg.push(std::mem::take(&mut self.tok));
        }
        self.tok.clear();
        self.has = false;
    }

    fn end_seg(&mut self) {
        self.end_tok();
        if !self.seg.is_empty() {
            self.cmds.push(std::mem::take(&mut self.seg));
        }
    }

    fn push(&mut self, c: char) {
        self.tok.push(c);
        self.has = true;
    }
}

/// Split `text` into simple commands, quotes removed.
pub fn commands(text: &str) -> Vec<Vec<String>> {
    let s: Vec<char> = text.chars().collect();
    let n = s.len();
    let at = |i: usize| s.get(i).copied().unwrap_or('\0');
    let mut out = Out::default();
    let mut mode = Mode::Normal;
    let mut stack: Vec<Open> = Vec::new();
    let mut heredocs: Vec<String> = Vec::new();
    let mut i = 0;
    while i < n {
        let c = s[i];
        let d = at(i + 1);
        match mode {
            Mode::Single => {
                if c == '\'' {
                    mode = Mode::Normal;
                } else {
                    out.push(c);
                }
                i += 1;
                continue;
            }
            Mode::Double => {
                if c == '"' {
                    mode = Mode::Normal;
                    i += 1;
                } else if c == '\\' {
                    if i + 1 < n {
                        out.push(d);
                    }
                    i += 2;
                } else if c == '$' && d == '(' {
                    out.end_seg();
                    stack.push(Open::Subst);
                    mode = Mode::Normal;
                    i += 2;
                } else if c == '`' {
                    out.end_seg();
                    stack.push(Open::Tick);
                    mode = Mode::Normal;
                    i += 1;
                } else {
                    out.push(c);
                    i += 1;
                }
                continue;
            }
            Mode::Normal => {}
        }
        match c {
            '\'' => {
                mode = Mode::Single;
                out.has = true;
                i += 1;
            }
            '"' => {
                mode = Mode::Double;
                out.has = true;
                i += 1;
            }
            '\\' => {
                if d != '\n' && i + 1 < n {
                    out.push(d);
                }
                i += 2;
            }
            '$' if d == '{' => {
                let end = s[i..]
                    .iter()
                    .position(|&x| x == '}')
                    .map(|p| i + p + 1)
                    .unwrap_or(n);
                for &x in &s[i..end] {
                    out.push(x);
                }
                i = end;
            }
            '#' if out.tok.is_empty() && !out.has => {
                while i < n && s[i] != '\n' {
                    i += 1;
                }
            }
            ' ' | '\t' => {
                out.end_tok();
                i += 1;
            }
            '\n' => {
                out.end_seg();
                i += 1;
                if !heredocs.is_empty() {
                    i = skip_heredocs(&s, i, &mut heredocs);
                }
            }
            '`' => {
                out.end_seg();
                if stack.last() == Some(&Open::Tick) {
                    stack.pop();
                    mode = Mode::Double;
                }
                i += 1;
            }
            '(' => {
                out.end_seg();
                stack.push(Open::Paren);
                i += 1;
            }
            ')' => {
                out.end_seg();
                if let Some(top) = stack.pop()
                    && top == Open::Subst
                {
                    mode = Mode::Double;
                }
                i += 1;
            }
            ';' | '|' | '&' | '{' | '}' => {
                out.end_seg();
                i += 1;
            }
            '<' if d == '<' && at(i + 2) == '<' => {
                // here-string `<<<`: the word that follows is an ordinary token
                out.end_tok();
                i += 3;
            }
            '<' if d == '<' => {
                i += 2;
                if at(i) == '-' {
                    i += 1;
                }
                while matches!(at(i), ' ' | '\t') {
                    i += 1;
                }
                let mut w = String::new();
                while i < n {
                    let x = s[i];
                    if matches!(
                        x,
                        ' ' | '\t' | '\n' | ';' | '|' | '&' | '(' | ')' | '<' | '>'
                    ) {
                        break;
                    }
                    if !matches!(x, '\'' | '"' | '\\') {
                        w.push(x);
                    }
                    i += 1;
                }
                heredocs.push(w);
            }
            _ => {
                out.push(c);
                i += 1;
            }
        }
    }
    out.end_seg();
    out.cmds
}

/// Consume heredoc bodies starting at `i` (just after the newline); returns the new index.
fn skip_heredocs(s: &[char], mut i: usize, delims: &mut Vec<String>) -> usize {
    for delim in delims.drain(..) {
        while i < s.len() {
            let end = s[i..].iter().position(|&x| x == '\n').map(|p| i + p);
            let line: String = s[i..end.unwrap_or(s.len())].iter().collect();
            i = end.map(|e| e + 1).unwrap_or(s.len());
            if line.trim_start_matches('\t') == delim {
                break;
            }
        }
    }
    i
}
