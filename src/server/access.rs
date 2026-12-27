//! What a connection does with the users of [`crate::acl`]: who it is
//! (`AUTH`, `HELLO ... AUTH`, `RESET`), the gate every one of its commands
//! passes, the `ACL` command, and who is disconnected when a user changes.
//!
//! A child of the server's module, so that it reads a connection's state as
//! the rest of the server does.

use super::{unblock, Client, Peer, TransactionCommand, CLOSING};
use crate::acl::{self, Acl, Caller, Change, Context, Reason, User};
use crate::commands::command;
use crate::commands::table::Command;
use crate::engine::{c_str, error_from_bytes, parse_i64, wrong_arity, Engine, Reply, NOT_INTEGER, SYNTAX};
use crate::pubsub::Kind;
use crate::resp::Resp;
use crate::transaction::exec_abort;
use bytes::Bytes;
use std::sync::atomic::Ordering;
use std::sync::Arc;

/// Who a connection is, and what was known of the users when that was last
/// looked at.
pub(super) struct Session {
    /// The users of the connection's server, kept here so that a command
    /// reaches their epoch in one step.
    acl: Arc<Acl>,
    pub(super) user: Arc<User>,
    /// It has said a password, or connected when none was needed.
    authenticated: bool,
    /// [`Acl::epoch`] when the rest of this was read.
    epoch: u64,
    /// Nothing to check: it needs no password and its user may do
    /// everything. A connection for which this holds at the current epoch
    /// runs its commands without looking further.
    open: bool,
    /// It must authenticate before anything else.
    needs_auth: bool,
}

impl Session {
    /// A new connection, or one that `RESET`: the `default` user,
    /// authenticated if that user asks for no password.
    pub(super) fn new(acl: &Arc<Acl>) -> Session {
        let (user, default_open, epoch) = acl.look(b"default");
        let user = user.expect("the default user cannot be removed");
        Session {
            acl: Arc::clone(acl),
            open: default_open && user.unrestricted(),
            user,
            authenticated: default_open,
            epoch,
            needs_auth: !default_open,
        }
    }

    /// Whether the connection's commands run without a look at what its
    /// user may do: it may do everything, and nothing has changed since
    /// that was found. This is all a command of such a connection costs.
    #[inline(always)]
    pub(super) fn free(&self) -> bool {
        self.open && self.epoch == self.acl.epoch()
    }

    fn settle(&mut self, default_open: bool) {
        self.needs_auth = !self.authenticated && !default_open;
        self.open = !self.needs_auth && self.user.unrestricted();
    }

    /// Read the user again if the users have changed. `false` if it is no
    /// more: the connection is to be closed.
    fn refresh(&mut self, acl: &Acl) -> bool {
        if self.epoch == acl.epoch() {
            return true;
        }
        let (user, default_open, epoch) = acl.look(&self.user.name);
        self.epoch = epoch;
        let Some(user) = user else {
            return false;
        };
        self.user = user;
        self.settle(default_open);
        true
    }

    /// The connection has authenticated as `user`.
    fn adopt(&mut self, acl: &Acl, user: Arc<User>) {
        let (_, default_open, epoch) = acl.look(&user.name);
        self.user = user;
        self.authenticated = true;
        self.epoch = epoch;
        self.settle(default_open);
    }

    pub(super) fn needs_auth(&self) -> bool {
        self.needs_auth
    }
}

/// The connection's line of `CLIENT LIST` while it runs `cmd`, as the
/// security log keeps it.
fn client_info(client: &Client, cmd: &str) -> Bytes {
    let mut line = Vec::new();
    client.line(cmd, &mut line);
    if line.last() == Some(&b'\n') {
        line.pop();
    }
    Bytes::from(line)
}

/// What the connection is told instead of having `args` run, if it has not
/// authenticated or its user may not run it. As on the reference, a command
/// that does not exist or has the wrong number of arguments is told that
/// instead (by whoever runs it), and inside `MULTI` a refusal spoils the
/// transaction.
///
/// Only a connection that is not known to be free to do everything comes
/// here: see [`Session::open`].
#[cold]
#[inline(never)]
pub(super) fn gate(engine: &Engine, client: &mut Client, args: &[Bytes]) -> Option<Resp> {
    let acl = Arc::clone(&client.shared.acl);
    if !client.access.refresh(&acl) {
        // Its user was deleted: it is closed without another word.
        client.mode |= CLOSING;
        return Some(Resp::Several(Vec::new()));
    }
    if client.access.open {
        return None;
    }
    let row = command::describe(args).ok()?;
    let refusal = if client.access.needs_auth {
        if row.flags.contains(&"no_auth") {
            return None;
        }
        Resp::error("NOAUTH Authentication required.")
    } else {
        if row.name == "QUIT" {
            return None;
        }
        let context = if client.multi.is_some() { Context::Multi } else { Context::Toplevel };
        refusal(client, &acl, row, args, context)?
    };
    // A refused command spoils the transaction it was to be queued in, and
    // a refused EXEC is the end of one, whether there is one or not.
    if TransactionCommand::of(&args[0]) == Some(TransactionCommand::Exec) {
        client.multi = None;
        engine.unwatch(&mut client.watches);
        client.peer.queued.store(-1, Ordering::Relaxed);
        client.peer.watching.store(0, Ordering::Relaxed);
        return Some(exec_abort(&refusal));
    }
    if let Some(multi) = client.multi.as_mut() {
        multi.failed = true;
    }
    Some(refusal)
}

/// The `NOPERM` the connection's user gets for `args`, if it may not run
/// it; the refusal is logged.
fn refusal(client: &Client, acl: &Acl, row: &'static Command, args: &[Bytes], context: Context) -> Option<Resp> {
    let user = &client.access.user;
    let denied = user.check(row, args).err()?;
    let (reason, object) = denied.logged(row, args);
    acl.log(reason, context, object, user.name.clone(), client_info(client, row.spelling));
    if context == Context::Multi && client.executing.is_some() {
        return Some(Resp::error(denied.at_exec()));
    }
    Some(error_from_bytes(&[b"NOPERM ".as_slice(), &denied.text(user, row)].concat()))
}

/// What `EXEC` answers for the queued command `args` instead of running it,
/// if the connection's user may no longer run it.
#[cold]
#[inline(never)]
pub(super) fn recheck(client: &mut Client, args: &[Bytes]) -> Option<Resp> {
    let acl = Arc::clone(&client.shared.acl);
    if !client.access.refresh(&acl) || client.access.open {
        return None;
    }
    let row = command::describe(args).ok()?;
    refusal(client, &acl, row, args, Context::Multi)
}

/// Says, for as long as it lives, that the scripts this thread runs are
/// run for the connection's user: nothing, if that user may do everything.
pub(super) fn script_scope(client: &Client) -> Option<acl::Scope> {
    if client.access.open {
        return None;
    }
    Some(acl::Scope::enter(Some(Arc::new(Caller {
        acl: Arc::clone(&client.shared.acl),
        user: Arc::clone(&client.access.user),
        client: client_info(client, "eval"),
    }))))
}

/// Become `user`, if `password` is right: `AUTH` and `HELLO ... AUTH`. A
/// failure is logged under `command`, the name as the client wrote it.
pub(super) fn login(client: &mut Client, command: &[u8], user: &[u8], password: &[u8]) -> Reply {
    let acl = Arc::clone(&client.shared.acl);
    match acl.authenticate(user, password) {
        Some(user) => {
            client.access.adopt(&acl, user);
            client.changed();
            Ok(Resp::ok())
        }
        None => {
            acl.log(
                Reason::Auth,
                Context::Toplevel,
                Bytes::copy_from_slice(command),
                Bytes::copy_from_slice(user),
                client_info(client, &String::from_utf8_lossy(command).to_ascii_lowercase()),
            );
            Err(Resp::error("WRONGPASS invalid username-password pair or user is disabled."))
        }
    }
}

/// `AUTH [username] password`. The lone password is the `default` user's,
/// and is refused in other words when that user has none. The arguments are
/// never stored, logged or echoed back.
pub(super) fn auth(client: &mut Client, command: &[u8], args: &[Bytes]) -> Reply {
    match args {
        [] => Err(wrong_arity("auth")),
        [password] => {
            if !client.shared.acl.default_has_password() {
                return Err(Resp::error(
                    "ERR AUTH <password> called without any password configured for the default user. \
                     Are you sure your configuration is correct?",
                ));
            }
            login(client, command, b"default", password)
        }
        [user, password] => login(client, command, user, password),
        _ => Err(Resp::error(SYNTAX)),
    }
}

/// What `HELLO` answers a connection that has yet to authenticate and did
/// not do so with its `AUTH` option.
pub(super) const HELLO_NOAUTH: &str = "NOAUTH HELLO must be called with the client already \
    authenticated, otherwise the HELLO <proto> AUTH <user> <pass> option can be used to authenticate \
    the client and select the RESP protocol version at the same time";

const HELP: &[&str] = &[
    "ACL <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
    "CAT [<category>]",
    "    List all commands that belong to <category>, or all command categories",
    "    when no category is specified.",
    "DELUSER <username> [<username> ...]",
    "    Delete a list of users.",
    "DRYRUN <username> <command> [<arg> ...]",
    "    Returns whether the user can execute the given command without executing the command.",
    "GETUSER <username>",
    "    Get the user's details.",
    "GENPASS [<bits>]",
    "    Generate a secure 256-bit user password. The optional `bits` argument can",
    "    be used to specify a different size.",
    "LIST",
    "    Show users details in config file format.",
    "LOAD",
    "    Reload users from the ACL file.",
    "LOG [<count> | RESET]",
    "    Show the ACL log entries.",
    "SAVE",
    "    Save the current config to the ACL file.",
    "SETUSER <username> <attribute> [<attribute> ...]",
    "    Create or modify a user with the specified attributes.",
    "USERS",
    "    List all the registered usernames.",
    "WHOAMI",
    "    Return the current connection username.",
    "HELP",
    "    Print this help.",
];

/// `ACL HELP`'s reply, which a script may ask for too.
pub(super) fn help() -> Resp {
    Resp::Array(HELP.iter().map(|line| Resp::simple(line)).collect())
}

/// The `ACL` command.
pub(super) fn acl_command(engine: &Engine, client: &mut Client, args: &[Bytes]) -> Reply {
    let row = command::describe(args)?;
    let rest = &args[2..];
    let acl = Arc::clone(&client.shared.acl);
    let bulks = |items: Vec<Vec<u8>>| Resp::Array(items.into_iter().map(|item| Resp::Bulk(Bytes::from(item))).collect());
    match (row.name, rest) {
        ("ACL|WHOAMI", _) => Ok(Resp::Bulk(client.access.user.name.clone())),
        ("ACL|USERS", _) => Ok(Resp::Array(acl.names().into_iter().map(Resp::Bulk).collect())),
        ("ACL|LIST", _) => Ok(bulks(acl.list())),
        ("ACL|HELP", _) => Ok(help()),
        ("ACL|GETUSER", [name]) => Ok(acl.user(name).map_or(Resp::Null, |user| user.details())),
        ("ACL|SETUSER", [name, rules @ ..]) => {
            let rules: Vec<&[u8]> = rules.iter().map(|rule| rule.as_ref()).collect();
            let change = acl.set_user(name, &rules)?;
            enforce(engine, client, &change);
            Ok(Resp::ok())
        }
        ("ACL|DELUSER", names) => {
            let change = acl.delete(names)?;
            enforce(engine, client, &change);
            Ok(Resp::Integer(change.removed.len() as i64))
        }
        ("ACL|CAT", []) => Ok(Resp::Array(acl::CATEGORIES.iter().map(|name| Resp::bulk(*name)).collect())),
        ("ACL|CAT", [category]) => match acl::commands_in(category) {
            Some(commands) => Ok(Resp::Array(commands.into_iter().map(Resp::bulk).collect())),
            None => Err(error_from_bytes(&[b"ERR Unknown category '", c_str(category), b"'"].concat())),
        },
        ("ACL|GENPASS", []) => Ok(Resp::bulk(acl::genpass(256))),
        ("ACL|GENPASS", [bits]) => {
            let bits = parse_i64(bits).ok_or_else(|| Resp::error(NOT_INTEGER))?;
            if !(1..=4096).contains(&bits) {
                return Err(Resp::error(
                    "ERR ACL GENPASS argument must be the number of bits for the output password, a \
                     positive number up to 4096",
                ));
            }
            Ok(Resp::bulk(acl::genpass(bits as usize)))
        }
        ("ACL|LOG", []) => Ok(acl.log_entries(10)),
        ("ACL|LOG", [count]) if count.eq_ignore_ascii_case(b"RESET") => {
            acl.log_reset();
            Ok(Resp::ok())
        }
        ("ACL|LOG", [count]) => {
            let count = parse_i64(count).ok_or_else(|| Resp::error(NOT_INTEGER))?;
            Ok(acl.log_entries(usize::try_from(count).unwrap_or(0)))
        }
        ("ACL|DRYRUN", [name, command @ ..]) => {
            let Some(user) = acl.user(name) else {
                return Err(error_from_bytes(&[b"ERR User '", c_str(name), b"' not found"].concat()));
            };
            let Some(row) = acl::reference_command(command) else {
                return Err(error_from_bytes(&[b"ERR Command '", c_str(&command[0]), b"' not found"].concat()));
            };
            let (count, arity) = (command.len() as i64, i64::from(row.arity));
            if (arity >= 0 && count != arity) || count < -arity {
                return Err(wrong_arity(row.spelling));
            }
            Ok(match user.check(row, command) {
                Ok(()) => Resp::ok(),
                Err(denied) => Resp::Bulk(Bytes::from(denied.dry_run(&user, row, command))),
            })
        }
        ("ACL|SAVE", _) => acl.save().map(|()| Resp::ok()),
        ("ACL|LOAD", _) => {
            let change = acl.load()?;
            enforce(engine, client, &change);
            Ok(Resp::ok())
        }
        _ => {
            let subcommand = c_str(&args[1]);
            let subcommand = &subcommand[..subcommand.len().min(128)];
            Err(error_from_bytes(
                &[
                    b"ERR unknown subcommand or wrong number of arguments for '",
                    subcommand,
                    b"'. Try ACL HELP.",
                ]
                .concat(),
            ))
        }
    }
}

/// Hold the connections to a change of the users, as the reference does:
///
/// * those of a user that is no more are closed (the one that removed its
///   own user after its reply);
/// * a subscriber whose user may no longer hear one of its channels is
///   closed; nothing else is closed, not even for a user switched off;
/// * a connection blocked in a command its user may no longer run is told
///   `NOPERM` and stops waiting. (The reference tells it only when a key it
///   waits for would have served it; here it hears at once.)
fn enforce(engine: &Engine, client: &mut Client, change: &Change) {
    let peers: Vec<Arc<Peer>> = client.shared.clients.lock().values().cloned().collect();
    for peer in peers {
        let own = peer.id == client.id;
        let name = if own { client.access.user.name.clone() } else { peer.status.lock().user.clone() };
        let mut close = change.removed.contains(&name);
        if let (false, Some(user)) = (close, change.changed.iter().find(|user| user.name == name)) {
            close = client
                .shared
                .hub
                .subscribed_by(peer.id)
                .iter()
                .any(|(kind, channel)| !user.may_hear(channel, *kind == Kind::Pattern));
            let blocked = if close || own { None } else { peer.blocked.lock().clone() };
            if let Some(waiter) = blocked {
                let args = waiter.args();
                let denied = command::describe(args)
                    .ok()
                    .and_then(|row| user.check(row, args).err().map(|denied| (row, denied)));
                if let Some((row, denied)) = denied {
                    let (reason, object) = denied.logged(row, args);
                    let mut line = Vec::new();
                    let status = peer.status.lock().clone();
                    peer.line(
                        &status,
                        &super::Seen {
                            queued: -1,
                            watching: 0,
                            blocked: true,
                            cmd: row.spelling,
                            idle: 0,
                            net_in: 0,
                            net_out: 0,
                            commands: 0,
                        },
                        &mut line,
                    );
                    line.pop();
                    client.shared.acl.log(reason, Context::Toplevel, object, name.clone(), Bytes::from(line));
                    let reply = error_from_bytes(&[b"NOPERM ".as_slice(), &denied.text(user, row)].concat());
                    unblock(engine, client, &peer, Some(reply));
                }
            }
        }
        if !close {
            continue;
        }
        if own {
            client.mode |= CLOSING;
        } else {
            unblock(engine, client, &peer, None);
            peer.mailbox.kill();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::run_command;
    use super::*;
    use crate::commands::command::IMPLEMENTED;
    use crate::commands::table;
    use crate::store::Store;

    fn send(engine: &Engine, client: &mut Client, parts: &[&str]) -> Resp {
        let args: Vec<Bytes> = parts.iter().map(|part| Bytes::copy_from_slice(part.as_bytes())).collect();
        run_command(engine, client, &args).0
    }

    fn error_text(reply: &Resp) -> String {
        match reply {
            Resp::Error(message) => String::from_utf8_lossy(message).into_owned(),
            other => format!("{other:?}"),
        }
    }

    /// Every implemented command as a whole command with the fewest
    /// arguments its arity takes: `(row, words)`. A container is not a
    /// command of its own unless it may be sent bare (`COMMAND`).
    fn every_command() -> Vec<(&'static Command, Vec<&'static str>)> {
        let mut commands = Vec::new();
        for name in IMPLEMENTED {
            let row = table::lookup(name.as_bytes()).expect("an implemented command is in the table");
            let mut words: Vec<&'static str> = name.split('|').collect();
            if !row.subcommands.is_empty() && row.arity.unsigned_abs() as usize > words.len() {
                continue;
            }
            while words.len() < row.arity.unsigned_abs() as usize {
                words.push("x");
            }
            commands.push((row, words));
        }
        assert!(commands.len() > 200, "the list of commands is not what it was");
        commands
    }

    /// No command gets past the check: every name in `IMPLEMENTED`, sent by
    /// a user that may run nothing, is refused with `NOPERM`: sent as it is,
    /// queued in a transaction, and called by a script. (But for the
    /// commands the reference lets anyone send: `AUTH`, `HELLO`, `RESET` and
    /// `QUIT`, which are how a connection says who it is, or leaves.)
    #[test]
    fn a_user_with_no_permission_is_refused_every_command() {
        let engine = Engine::new(Store::new(4));
        let mut admin = Client::new();
        assert_eq!(send(&engine, &mut admin, &["ACL", "SETUSER", "nobody", "on", "nopass"]), Resp::ok());
        assert_eq!(send(&engine, &mut admin, &["ACL", "SETUSER", "queuer", "on", "nopass", "+multi", "+exec"]), Resp::ok());
        assert_eq!(send(&engine, &mut admin, &["ACL", "SETUSER", "scripter", "on", "nopass", "+eval"]), Resp::ok());
        let mut refused = 0;
        for (row, words) in every_command() {
            let open = row.flags.contains(&"no_auth") || row.name == "QUIT";

            // Sent as it is. (A connection for each command: one that was
            // let through may have changed what the connection is.)
            let mut client = Client::connect(&admin.shared, None);
            assert_eq!(send(&engine, &mut client, &["AUTH", "nobody", "x"]), Resp::ok());
            let reply = send(&engine, &mut client, &words);
            let expected = format!("NOPERM User nobody has no permissions to run the '{}' command", row.spelling);
            if open {
                assert!(!error_text(&reply).starts_with("NOPERM"), "{words:?}: {reply:?}");
            } else if row.name == "EXEC" {
                // A refused EXEC is told as a transaction that was discarded.
                let wrapped = format!("EXECABORT Transaction discarded because of: {expected}");
                assert_eq!(error_text(&reply), wrapped, "{words:?}");
                refused += 1;
            } else {
                assert_eq!(error_text(&reply), expected, "{words:?}");
                refused += 1;
            }

            // Queued in a transaction: refused at once, and EXEC refuses too.
            if !open && !matches!(row.name, "MULTI" | "EXEC") {
                let mut client = Client::connect(&admin.shared, None);
                assert_eq!(send(&engine, &mut client, &["AUTH", "queuer", "x"]), Resp::ok());
                assert_eq!(send(&engine, &mut client, &["MULTI"]), Resp::ok());
                let reply = send(&engine, &mut client, &words);
                assert_eq!(
                    error_text(&reply),
                    expected.replace("nobody", "queuer"),
                    "{words:?} in MULTI"
                );
                let reply = send(&engine, &mut client, &["EXEC"]);
                assert!(error_text(&reply).starts_with("EXECABORT"), "{words:?}: EXEC answered {reply:?}");
            }

            // Called by a script: refused as the script's caller is, unless
            // no script may call it at all.
            if row.name != "EVAL" {
                let mut client = Client::connect(&admin.shared, None);
                assert_eq!(send(&engine, &mut client, &["AUTH", "scripter", "x"]), Resp::ok());
                let mut eval = vec!["EVAL", "return redis.pcall(unpack(ARGV))", "0"];
                eval.extend(&words);
                let reply = error_text(&send(&engine, &mut client, &eval));
                let denied = format!(
                    "ERR ACL failure in script: User scripter has no permissions to run the '{}' command",
                    row.spelling
                );
                if row.flags.contains(&"noscript") {
                    assert_eq!(reply, "ERR This Redis command is not allowed from script", "{words:?}");
                } else if !open {
                    assert_eq!(reply, denied, "{words:?} from a script");
                }
            }
        }
        assert!(refused > 200);
        // And nothing any of them was sent was run.
        assert_eq!(send(&engine, &mut admin, &["DBSIZE"]), Resp::Integer(0));
    }

    /// A connection whose user may do everything is not looked at twice:
    /// its session is `open` at the current epoch, which is all a command
    /// reads. A change to the users makes it look again, once.
    #[test]
    fn an_unrestricted_connection_passes_on_the_epoch_alone() {
        let engine = Engine::new(Store::new(4));
        let mut client = Client::new();
        assert!(client.access.free());
        assert_eq!(send(&engine, &mut client, &["ACL", "SETUSER", "other", "on"]), Resp::ok());
        assert!(!client.access.free());
        assert_eq!(send(&engine, &mut client, &["PING"]), Resp::simple("PONG"));
        assert!(client.access.free());
        // The default user restricted: the connection hears of it at once.
        assert_eq!(send(&engine, &mut client, &["ACL", "SETUSER", "default", "-get"]), Resp::ok());
        let reply = send(&engine, &mut client, &["GET", "k"]);
        assert_eq!(error_text(&reply), "NOPERM User default has no permissions to run the 'get' command");
        assert!(!client.access.free());
    }
}
