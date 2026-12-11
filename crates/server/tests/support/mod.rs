pub fn strip_ansi(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut chars = line.chars();
    while let Some(character) = chars.next() {
        if character == '\u{1b}' {
            for character in chars.by_ref() {
                if ('@'..='~').contains(&character) && character != '[' {
                    break;
                }
            }
        } else {
            out.push(character);
        }
    }
    out
}
