#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthState {
    WaitingForAuth,
    WaitingForBegin,
}

#[derive(Debug)]
pub enum AuthResponse {
    AuthExternal,
    AuthExternalNoUid,
    AuthAnonymous,
    Begin,
    NegotiateUnixFd,
    Data,
}

pub fn parse_auth_line(line: &str) -> Option<AuthResponse> {
    let line = line.trim();

    match line {
        "AUTH EXTERNAL" => Some(AuthResponse::AuthExternalNoUid),
        "AUTH" => Some(AuthResponse::AuthAnonymous),
        "BEGIN" => Some(AuthResponse::Begin),
        _ if line.starts_with("AUTH EXTERNAL ") => Some(AuthResponse::AuthExternal),
        _ if line.starts_with("NEGOTIATE_UNIX_FD") => Some(AuthResponse::NegotiateUnixFd),
        _ if line.starts_with("DATA") => Some(AuthResponse::Data),
        _ => None,
    }
}
