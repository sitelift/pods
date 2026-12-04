//! The fake BlueZ's `org.bluez.Media1`, after `profiles/audio/media.c` of BlueZ 5.79: players registered with their properties, followed by their `PropertiesChanged`, and sent what a remote presses.

use std::collections::HashMap;
use std::time::Duration;

use zbus::message::Type;
use zbus::names::{InterfaceName, MemberName};
use zbus::{Message, OwnedObjectPath, OwnedVariant};

use super::super::wait_within;
use super::{AdapterPath, Answer, Bluez, OBJECT_MANAGER, PROPERTIES, UNKNOWN, object};

pub(super) const MEDIA_INTERFACE: &str = "org.bluez.Media1";
const PLAYER_INTERFACE: &str = "org.mpris.MediaPlayer2.Player";
const ALREADY_EXISTS: &str = "org.bluez.Error.AlreadyExists";
const DOES_NOT_EXIST: &str = "org.bluez.Error.DoesNotExist";
const INVALID_ARGUMENTS: &str = "org.bluez.Error.InvalidArguments";
/// The registrants' changes the fake follows, as `g_dbus_add_properties_watch` in `media_player_create` does.
pub(super) const PLAYER_CHANGES: &str = "type='signal',interface='org.freedesktop.DBus.Properties',member='PropertiesChanged',arg0='org.mpris.MediaPlayer2.Player'";

/// What a remote's press makes BlueZ call, after `media_player_play` to `media_player_previous`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Press {
    Play,
    Pause,
    Stop,
    Next,
    Previous,
}

#[derive(Default)]
pub(super) struct Media {
    /// The adapters that carry the interface.
    adapters: Vec<String>,
    /// In the order they registered, which is the order `target_init` of `avrcp.c` takes them in.
    players: Vec<Player>,
}

/// A registered player as BlueZ holds it: its adapter, owner and path, and the properties it registered and changed since.
#[derive(Debug, Clone)]
pub(crate) struct Player {
    pub(crate) adapter: String,
    owner: String,
    pub(crate) path: String,
    properties: HashMap<String, OwnedVariant>,
}

impl Press {
    fn member(self) -> &'static str {
        match self {
            Self::Play => "Play",
            Self::Pause => "Pause",
            Self::Stop => "Stop",
            Self::Next => "Next",
            Self::Previous => "Previous",
        }
    }

    /// The flags `media.c` checks before it sends the call; `Stop` needs only `CanControl`.
    fn flags(self) -> &'static [&'static str] {
        match self {
            Self::Play => &["CanControl", "CanPlay"],
            Self::Pause => &["CanControl", "CanPause"],
            Self::Stop => &["CanControl"],
            Self::Next => &["CanControl", "CanGoNext"],
            Self::Previous => &["CanControl", "CanGoPrevious"],
        }
    }
}

impl Player {
    /// The `PlaybackStatus` it registered or last changed, if any.
    pub(crate) fn status(&self) -> Option<String> {
        let status = self.properties.get("PlaybackStatus")?;
        String::try_from(status.try_clone().ok()?).ok()
    }

    fn flag(&self, name: &str) -> bool {
        let flag = self.properties.get(name);
        flag.is_some_and(|flag| bool::try_from(&**flag) == Ok(true))
    }
}

impl Bluez {
    /// Serves `Media1` on the adapter, as BlueZ does once its audio profiles probe it.
    pub(crate) fn add_media(&self, adapter: &AdapterPath) {
        self.lock().media.adapters.push(adapter.0.clone());
        let interfaces = HashMap::from([(
            MEDIA_INTERFACE.to_owned(),
            HashMap::<String, OwnedVariant>::new(),
        )]);
        let body = (object(&adapter.0), interfaces);
        self.emit("/", OBJECT_MANAGER, "InterfacesAdded", &body);
    }

    /// Every player registered now, in the order they registered.
    pub(crate) fn players(&self) -> Vec<Player> {
        self.lock().media.players.clone()
    }

    /// Waits until `count` players are registered, all reading `status`.
    pub(crate) fn wait_players(&self, count: usize, status: &str, within: Duration) -> Vec<Player> {
        let what = format!("{count} registered players reading {status}");
        wait_within(&what, within, || {
            let players = self.players();
            let all = players
                .iter()
                .all(|player| player.status().as_deref() == Some(status));
            (players.len() == count && all).then_some(players)
        })
    }

    /// A press on a remote of the adapter: the call goes to the adapter's first player, sent without waiting for a reply as `media_player_send` does.
    pub(crate) fn press(&self, adapter: &AdapterPath, press: Press) {
        let player = self
            .players()
            .into_iter()
            .find(|player| player.adapter == adapter.0);
        let player = player.unwrap_or_else(|| panic!("no player registered on {}", adapter.0));
        for flag in press.flags() {
            assert!(
                player.flag(flag),
                "BlueZ sends no {press:?} to a player without {flag}"
            );
        }
        let call = Message::method_call(player.path.as_str(), press.member())
            .destination(player.owner.as_str())
            .interface(PLAYER_INTERFACE)
            .build(&())
            .unwrap();
        self.send(vec![call]);
    }
}

impl Media {
    pub(super) fn serves(&self, adapter: &str) -> bool {
        self.adapters.iter().any(|path| path == adapter)
    }

    /// The interface, which has no properties, when the adapter carries it.
    pub(super) fn interface_of(
        &self,
        adapter: &str,
    ) -> Option<(String, HashMap<String, OwnedVariant>)> {
        self.serves(adapter)
            .then(|| (MEDIA_INTERFACE.to_owned(), HashMap::new()))
    }

    /// The registrations of a connection that left the bus end with it, as `media_player_exit` does.
    pub(super) fn forget(&mut self, owner: &str) {
        self.players.retain(|player| player.owner != owner);
    }

    /// bluetoothd ended, and every registration with it.
    pub(super) fn forget_all(&mut self) {
        self.players.clear();
    }

    /// Sample input: `("org.mpris.MediaPlayer2.Player", {"PlaybackStatus": <"Paused">}, [])` from a registrant at its path.
    pub(super) fn follow(&mut self, signal: &Message) {
        let header = signal.header();
        let is_change = signal.message_type() == Type::Signal
            && header.interface().map(InterfaceName::as_str) == Some(PROPERTIES)
            && header.member().map(MemberName::as_str) == Some("PropertiesChanged");
        let (Some(sender), Some(path), true) = (header.sender(), header.path(), is_change) else {
            return;
        };
        let body = signal.body();
        let read = body.deserialize::<(&str, HashMap<String, OwnedVariant>, Vec<String>)>();
        let Ok((PLAYER_INTERFACE, changed, _)) = read else {
            return;
        };
        let registrant =
            |player: &&mut Player| player.owner == sender.as_str() && player.path == path.as_str();
        for player in self.players.iter_mut().filter(registrant) {
            let values = changed
                .iter()
                .map(|(name, value)| (name.clone(), value.try_clone().unwrap()));
            player.properties.extend(values);
        }
    }

    /// The answer to `RegisterPlayer` or `UnregisterPlayer` on `adapter`, in the order `media.c` checks.
    pub(super) fn answer(&mut self, call: &Message, adapter: &str, member: &str) -> Answer {
        let header = call.header();
        let Some(owner) = header.sender().map(ToString::to_string) else {
            return refusal(call, INVALID_ARGUMENTS);
        };
        if !self.serves(adapter) {
            return refusal(call, UNKNOWN);
        }
        let registered = |path: &str| {
            self.players.iter().position(|player| {
                player.adapter == adapter && player.owner == owner && player.path == path
            })
        };
        let reply = Message::method_return(&header).build(&()).unwrap();
        match member {
            // Sample body: (/pods/player, {"PlaybackStatus": <"Playing">, "CanControl": <true>}).
            "RegisterPlayer" => {
                let body = call.body();
                let Ok((path, properties)) =
                    body.deserialize::<(OwnedObjectPath, HashMap<String, OwnedVariant>)>()
                else {
                    return refusal(call, INVALID_ARGUMENTS);
                };
                if registered(path.as_str()).is_some() {
                    return refusal(call, ALREADY_EXISTS);
                }
                self.players.push(Player {
                    adapter: adapter.to_owned(),
                    owner,
                    path: path.to_string(),
                    properties,
                });
                Answer::Send(vec![reply])
            }
            // Sample body: (/pods/player).
            "UnregisterPlayer" => {
                let Ok(path) = call.body().deserialize::<OwnedObjectPath>() else {
                    return refusal(call, INVALID_ARGUMENTS);
                };
                let Some(index) = registered(path.as_str()) else {
                    return refusal(call, DOES_NOT_EXIST);
                };
                self.players.remove(index);
                Answer::Send(vec![reply])
            }
            _ => refusal(call, UNKNOWN),
        }
    }
}

fn refusal(call: &Message, name: &str) -> Answer {
    let reply = Message::error(&call.header(), name)
        .build(&(name,))
        .unwrap();
    Answer::Send(vec![reply])
}
