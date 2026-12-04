//! The player BlueZ offers the pods: registered on every adapter with `Media1`, so a stem press reaches a desktop player and the pods read its status.

use std::collections::{BTreeSet, HashMap};
use std::future::poll_fn;
use std::ops::ControlFlow;
use std::pin::{Pin, pin};
use std::task::Poll;
use std::time::Duration;

use pods_core::policy::PlayerOwner;
use tokio::sync::watch;
use tokio::time::sleep;
use zbus::export::futures_core::Stream;
use zbus::export::ordered_stream::{JoinMultiple, OrderedStreamExt};
use zbus::message::Flags;
use zbus::names::{InterfaceName, MemberName, UniqueName};
use zbus::{Connection, Message, MessageStream, ObjectPath, Variant};

use super::bluez::{
    BLUEZ, ErrorLog, MEDIA_INTERFACE, MediaAdapters, SYSTEM_BUS_RETRY_MS, Signals, UNKNOWN_METHOD,
    reply,
};
use super::dbus::failure;
use super::log;
use super::media::{
    self, PLAYER_CALL_TIMEOUT_MS, PLAYER_INTERFACE, PLAYER_NAMESPACE, PLAYER_PATH, PROPERTIES,
    Playback, ask_each, owner_of, playback_of, within,
};

/// The one player, on the system bus connection that registered it.
const REMOTE_PATH: &str = "/pods/player";

/// What BlueZ calls on a press, after `media_player_play` to `media_player_previous` in its `profiles/audio/media.c`.
const COMMANDS: [&str; 5] = ["Play", "Pause", "Stop", "Next", "Previous"];

/// BlueZ sends a command only while its flag and `CanControl` read true; `Stop` needs only `CanControl`.
const FLAGS: [&str; 5] = [
    "CanControl",
    "CanPlay",
    "CanPause",
    "CanGoNext",
    "CanGoPrevious",
];

const STATUS: &str = "PlaybackStatus";

/// Registers on the adapters the BlueZ watcher finds; retries the system bus while it is out of reach.
pub(super) async fn run(session: Connection, mut media: watch::Receiver<MediaAdapters>) {
    let mut desktop = match Desktop::subscribe(session).await {
        Ok(desktop) => desktop,
        Err(error) => {
            log(&format!(
                "remote: cannot follow the session bus's players: {}; stem presses are off",
                failure(&error)
            ));
            return;
        }
    };
    let mut errors = ErrorLog::default();
    loop {
        // The BlueZ watcher already logs a system bus out of reach, with the same reason.
        if let Ok(connection) = Connection::system().await {
            let mut remote = Remote {
                connection,
                registered: BTreeSet::new(),
                losses: media.borrow().losses,
                told: None,
                errors: &mut errors,
            };
            if remote.serve(&mut desktop, &mut media).await.is_break() {
                return;
            }
        }
        sleep(Duration::from_millis(SYSTEM_BUS_RETRY_MS)).await;
    }
}

/// Subscribes to every rule, so nothing sent after this returns is missed.
async fn subscribe(connection: &Connection, rules: &[&str]) -> zbus::Result<Signals> {
    let mut streams = Vec::new();
    for rule in rules {
        let stream = MessageStream::for_match_rule(*rule, connection, None).await?;
        streams.push(stream.peekable());
    }
    Ok(JoinMultiple(streams).into_stream())
}

/// The session bus's players, followed for which one a press goes to.
struct Desktop {
    session: Connection,
    signals: Signals,
    /// The player that last read `Playing` or took a command, which a press goes to once nothing plays.
    recent: Option<PlayerOwner>,
}

/// A player on the session bus, in the order the bus listed it.
struct Player {
    listed: usize,
    owner: PlayerOwner,
    playback: Playback,
}

impl Desktop {
    /// A player's status changes, whose sender is its unique name, and players opening or closing.
    async fn subscribe(session: Connection) -> zbus::Result<Self> {
        let changes = format!(
            "type='signal',interface='{PROPERTIES}',member='PropertiesChanged',path='{PLAYER_PATH}',arg0='{PLAYER_INTERFACE}'"
        );
        let players = format!(
            "type='signal',sender='org.freedesktop.DBus',interface='org.freedesktop.DBus',member='NameOwnerChanged',arg0namespace='{PLAYER_NAMESPACE}'"
        );
        let signals = subscribe(&session, &[&changes, &players]).await?;
        Ok(Self {
            session,
            signals,
            recent: None,
        })
    }

    /// Sample input: `("org.mpris.MediaPlayer2.Player", {"PlaybackStatus": <"Playing">}, [])` from `:1.42`, or a `NameOwnerChanged`; whether the status may have changed.
    fn heard(&mut self, message: &Message) -> bool {
        let header = message.header();
        if header.member().map(MemberName::as_str) != Some("PropertiesChanged") {
            return true;
        }
        let body = message.body();
        let read = body.deserialize::<(&str, HashMap<&str, Variant<'_>>, Vec<&str>)>();
        let Ok((_, changed, invalidated)) = read else {
            return false;
        };
        let playing = changed
            .get(STATUS)
            .and_then(|status| <&str>::try_from(status).ok())
            .is_some_and(|status| Playback::read(status) == Playback::Playing);
        if playing {
            let sender = header.sender().map(UniqueName::as_str);
            self.recent = sender.and_then(PlayerOwner::new);
        }
        changed.contains_key(STATUS) || invalidated.contains(&STATUS)
    }

    /// The player a press goes to: a playing one, the recent one first; else the recent one; else the first listed; a playing one becomes the recent one.
    async fn choose(&mut self) -> Option<Player> {
        let names = match media::list_players(&self.session).await {
            Ok(names) => names,
            Err(error) => {
                log(&format!(
                    "remote: cannot list the session bus's names: {error}"
                ));
                return None;
            }
        };
        let listed = names.into_iter().enumerate().collect();
        let players = ask_each(listed, |(listed, name)| self.read(listed, name)).await;
        let recent = self.recent.as_ref();
        let chosen = players.into_iter().min_by_key(|player| {
            let playing = player.playback == Playback::Playing;
            (!playing, Some(&player.owner) != recent, player.listed)
        });
        // A player playing since before the daemon started sent no `Playing` to remember it by.
        if let Some(player) = chosen
            .as_ref()
            .filter(|player| player.playback == Playback::Playing)
        {
            self.recent = Some(player.owner.clone());
        }
        chosen
    }

    /// The player that owns `name` now, with its status; one that does not answer is left out.
    async fn read(&self, listed: usize, name: String) -> Option<Player> {
        let owner = within(owner_of(&self.session, name)).await??;
        let asked = (PLAYER_INTERFACE, STATUS);
        let call = media::call(&self.session, &owner, PROPERTIES, "Get", &asked);
        let playback = playback_of(&within(call).await?.ok()?)?;
        Some(Player {
            listed,
            owner,
            playback,
        })
    }

    /// Hands `command` to the player `choose` picks, which becomes the recent one.
    async fn command(&mut self, command: &str) {
        let Some(player) = self.choose().await else {
            log(&format!(
                "remote: {command} with no player on the session bus"
            ));
            return;
        };
        let call = media::call(&self.session, &player.owner, PLAYER_INTERFACE, command, &());
        match within(call).await {
            Some(Ok(_)) => {}
            Some(Err(error)) => log(&format!(
                "remote: the player refused {command}: {}",
                failure(&error)
            )),
            None => log(&format!(
                "remote: the player did not answer {command} within {PLAYER_CALL_TIMEOUT_MS} ms"
            )),
        }
        self.recent = Some(player.owner);
    }
}

/// What BlueZ reads for the player a press would reach; with none, a press finds nothing to play.
fn playback(player: Option<&Player>) -> Playback {
    player.map_or(Playback::Stopped, |player| player.playback)
}

enum Next {
    Call(Message),
    Desktop(Message),
    Adapters,
    Closed,
    /// The session bus or the BlueZ watcher has ended, which only a stopping daemon sees.
    Gone,
}

/// One per system bus connection; BlueZ drops the player when the connection ends.
struct Remote<'a> {
    connection: Connection,
    /// The adapters that took the player.
    registered: BTreeSet<String>,
    /// The watcher's count of BlueZ losses when `registered` was last right.
    losses: u64,
    /// The status every registered adapter holds, `None` while none is registered.
    told: Option<Playback>,
    errors: &'a mut ErrorLog,
}

impl Remote<'_> {
    /// Subscribes, then registers; `Break` once the daemon is stopping.
    async fn serve(
        &mut self,
        desktop: &mut Desktop,
        media: &mut watch::Receiver<MediaAdapters>,
    ) -> ControlFlow<()> {
        let calls_rule = format!("type='method_call',path='{REMOTE_PATH}'");
        let mut calls = match subscribe(&self.connection, &[&calls_rule]).await {
            Ok(calls) => calls,
            Err(error) => {
                self.errors.note(format!(
                    "remote: cannot take BlueZ's calls: {}",
                    failure(&error)
                ));
                return ControlFlow::Continue(());
            }
        };
        self.errors.clear();
        self.follow(media, desktop).await;
        loop {
            let next = {
                let mut adapters = pin!(media.changed());
                poll_fn(|context| {
                    match Pin::new(&mut calls).poll_next(context) {
                        Poll::Ready(Some(Ok(message))) => return Poll::Ready(Next::Call(message)),
                        // A read error ends the connection, and its streams end after it.
                        Poll::Ready(Some(Err(_)) | None) => return Poll::Ready(Next::Closed),
                        Poll::Pending => {}
                    }
                    if let Poll::Ready(changed) = adapters.as_mut().poll(context) {
                        return Poll::Ready(changed.map_or(Next::Gone, |()| Next::Adapters));
                    }
                    Pin::new(&mut desktop.signals)
                        .poll_next(context)
                        .map(|message| match message {
                            Some(Ok(message)) => Next::Desktop(message),
                            Some(Err(_)) | None => Next::Gone,
                        })
                })
                .await
            };
            match next {
                Next::Call(message) => self.called(&message, desktop).await,
                Next::Desktop(message) => {
                    if desktop.heard(&message) {
                        self.mirror(desktop).await;
                    }
                }
                Next::Adapters => self.follow(media, desktop).await,
                Next::Closed => return ControlFlow::Continue(()),
                Next::Gone => return ControlFlow::Break(()),
            }
        }
    }

    /// Registers on each adapter newly offering `Media1`; a BlueZ lost since means none still holds the player.
    async fn follow(&mut self, media: &mut watch::Receiver<MediaAdapters>, desktop: &mut Desktop) {
        let (offered, losses) = {
            let media = media.borrow_and_update();
            (media.adapters.clone(), media.losses)
        };
        if losses != self.losses {
            self.losses = losses;
            self.registered.clear();
        }
        self.registered.retain(|adapter| offered.contains(adapter));
        if self.registered.is_empty() {
            self.told = None;
        }
        let new: Vec<String> = offered.difference(&self.registered).cloned().collect();
        if new.is_empty() {
            return;
        }
        let now = playback(desktop.choose().await.as_ref());
        let earlier = self.told;
        for adapter in new {
            self.register(&adapter, now).await;
        }
        // An adapter registered before holds the status told earlier, which a change read just now may have passed.
        if earlier.is_some() {
            self.tell(now).await;
        } else if !self.registered.is_empty() {
            self.told = Some(now);
        }
    }

    /// A command is answered before it is handed on, so BlueZ never waits on a player.
    async fn called(&mut self, message: &Message, desktop: &mut Desktop) {
        let header = message.header();
        let member = header.member().map_or("", MemberName::as_str);
        let interface = header.interface().map(InterfaceName::as_str);
        let command = COMMANDS.into_iter().find(|command| *command == member);
        let command = command.filter(|_| interface == Some(PLAYER_INTERFACE));
        let answer = match command {
            Some(_) => Message::method_return(&header).build(&()),
            None => Message::error(&header, UNKNOWN_METHOD).build(&("not served by the player",)),
        };
        let wants_reply = !message
            .primary_header()
            .flags()
            .contains(Flags::NO_REPLY_EXPECTED);
        if wants_reply && let Ok(answer) = answer {
            // A send that fails is a connection that is closing, which the call stream reports.
            self.connection.send(&answer).await.ok();
        }
        if let Some(command) = command {
            desktop.command(command).await;
        }
    }

    /// Sample answer: `()`; a refused adapter is asked again only once the watcher reports it anew.
    async fn register(&mut self, adapter: &str, now: Playback) {
        let mut properties = HashMap::from([(STATUS, Variant::from(now.as_str()))]);
        properties.extend(FLAGS.map(|flag| (flag, Variant::from(true))));
        let body = (
            ObjectPath::from_static_str_unchecked(REMOTE_PATH),
            properties,
        );
        let call = self.connection.call_method(
            Some(BLUEZ),
            adapter,
            Some(MEDIA_INTERFACE),
            "RegisterPlayer",
            &body,
        );
        match reply::<()>(call).await {
            Ok(()) => {
                self.registered.insert(adapter.to_owned());
                log(&format!(
                    "remote: the stem player is registered on {adapter}"
                ));
            }
            Err(error) => log(&format!(
                "remote: {adapter} refused the stem player: {error}"
            )),
        }
    }

    /// Tells BlueZ the status of the player a press would reach, when it changed.
    async fn mirror(&mut self, desktop: &mut Desktop) {
        if self.registered.is_empty() {
            return;
        }
        let now = playback(desktop.choose().await.as_ref());
        self.tell(now).await;
    }

    /// One signal reaches the player on every adapter, as BlueZ follows it by sender and path.
    async fn tell(&mut self, status: Playback) {
        if self.told == Some(status) {
            return;
        }
        let changed = HashMap::from([(STATUS, Variant::from(status.as_str()))]);
        let body = (PLAYER_INTERFACE, changed, Vec::<&str>::new());
        let emitted = self.connection.emit_signal(
            None::<&str>,
            REMOTE_PATH,
            PROPERTIES,
            "PropertiesChanged",
            &body,
        );
        match emitted.await {
            Ok(()) => self.told = Some(status),
            Err(error) => log(&format!(
                "remote: cannot tell BlueZ the status: {}",
                failure(&error)
            )),
        }
    }
}
