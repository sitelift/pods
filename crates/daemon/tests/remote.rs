//! Stem presses through the built daemon: the player it registers with the fake BlueZ, the presses BlueZ sends it reaching the fake players on the session bus, and their status reaching BlueZ.

// Inside cfg(test) so the lint table lets helpers unwrap, as it lets the tests themselves.
#[cfg(test)]
#[expect(
    dead_code,
    reason = "each suite uses part of the shared support, so the rest goes unused here"
)]
mod support;

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::support::HANG_LIMIT;
    use super::support::bluez::media::Press;
    use super::support::players::{Asked, FakePlayer, Playback};
    use super::support::rig::Rig;

    /// Long enough for a call the daemon wrongly makes to reach a player on a private bus.
    const QUIET: Duration = Duration::from_millis(500);

    /// The daemon started with `Media1` on the one adapter, and its player registered reading `status`.
    fn registered(rig: &mut Rig, status: &str) {
        rig.bluez().add_media(rig.adapter());
        rig.start();
        rig.bluez().wait_players(1, status, HANG_LIMIT);
    }

    /// Presses once, then waits for `player` to be asked `asked`.
    fn press(rig: &Rig, press: Press, player: &FakePlayer, asked: Asked) {
        rig.bluez().press(rig.adapter(), press);
        player.wait_asked(asked, HANG_LIMIT);
    }

    #[test]
    fn each_press_reaches_the_playing_player_and_its_status_reaches_bluez() {
        let mut rig = Rig::new();
        let player = rig.player("one", Playback::Playing);
        registered(&mut rig, "Playing");
        press(&rig, Press::Pause, &player, Asked::Pause);
        rig.bluez().wait_players(1, "Paused", HANG_LIMIT);
        press(&rig, Press::Play, &player, Asked::Play);
        rig.bluez().wait_players(1, "Playing", HANG_LIMIT);
        press(&rig, Press::Next, &player, Asked::Next);
        press(&rig, Press::Previous, &player, Asked::Previous);
        press(&rig, Press::Stop, &player, Asked::Stop);
        rig.bluez().wait_players(1, "Stopped", HANG_LIMIT);
        player.leave();
        rig.finish();
    }

    #[test]
    fn a_change_made_on_the_desktop_reaches_bluez() {
        let mut rig = Rig::new();
        let player = rig.player("one", Playback::Paused);
        registered(&mut rig, "Paused");
        player.set(Playback::Playing);
        rig.bluez().wait_players(1, "Playing", HANG_LIMIT);
        player.set(Playback::Paused);
        rig.bluez().wait_players(1, "Paused", HANG_LIMIT);
        player.leave();
        rig.finish();
    }

    #[test]
    fn a_skip_goes_to_the_playing_player_of_two() {
        let mut rig = Rig::new();
        let idle = rig.player("idle", Playback::Paused);
        let playing = rig.player("playing", Playback::Playing);
        registered(&mut rig, "Playing");
        press(&rig, Press::Next, &playing, Asked::Next);
        idle.none_for(QUIET);
        idle.leave();
        playing.leave();
        rig.finish();
    }

    /// Plays then pauses `player` on the desktop, each change seen by BlueZ.
    fn played(rig: &Rig, player: &FakePlayer) {
        player.set(Playback::Playing);
        rig.bluez().wait_players(1, "Playing", HANG_LIMIT);
        player.set(Playback::Paused);
        rig.bluez().wait_players(1, "Paused", HANG_LIMIT);
    }

    #[test]
    fn a_play_goes_to_the_player_that_played_last() {
        let mut rig = Rig::new();
        let first = rig.player("first", Playback::Paused);
        let second = rig.player("second", Playback::Paused);
        registered(&mut rig, "Paused");
        for (last, other) in [(&first, &second), (&second, &first)] {
            played(&rig, last);
            press(&rig, Press::Play, last, Asked::Play);
            other.none_for(QUIET);
            last.set(Playback::Paused);
            rig.bluez().wait_players(1, "Paused", HANG_LIMIT);
        }
        first.leave();
        second.leave();
        rig.finish();
    }

    #[test]
    fn a_play_goes_to_the_player_that_was_playing_at_the_start() {
        // Two rigs, so one of them lists the paused player first whatever order the bus lists names in.
        for playing_first in [true, false] {
            let mut rig = Rig::new();
            let (playing, idle) = if playing_first {
                let playing = rig.player("first", Playback::Playing);
                (playing, rig.player("second", Playback::Paused))
            } else {
                let idle = rig.player("first", Playback::Paused);
                (rig.player("second", Playback::Playing), idle)
            };
            registered(&mut rig, "Playing");
            playing.set(Playback::Paused);
            rig.bluez().wait_players(1, "Paused", HANG_LIMIT);
            press(&rig, Press::Play, &playing, Asked::Play);
            idle.none_for(QUIET);
            playing.leave();
            idle.leave();
            rig.finish();
        }
    }

    #[test]
    fn a_change_while_a_second_adapter_registers_reaches_both() {
        let mut rig = Rig::new();
        let player = rig.player("one", Playback::Playing);
        registered(&mut rig, "Playing");
        // The daemon waits on the held skip while the change and the second adapter both arrive.
        player.hold_asked(true);
        press(&rig, Press::Next, &player, Asked::Next);
        player.set(Playback::Paused);
        let second = rig.bluez().add_adapter();
        rig.bluez().add_media(&second);
        rig.bluez().wait_players(2, "Paused", HANG_LIMIT);
        player.hold_asked(false);
        player.leave();
        rig.finish();
    }

    #[test]
    fn a_bluetoothd_restart_registers_the_player_again() {
        let mut rig = Rig::new();
        let player = rig.player("one", Playback::Playing);
        registered(&mut rig, "Playing");
        rig.bluez().drop_name();
        rig.bluez().take_name();
        rig.bluez().wait_players(1, "Playing", HANG_LIMIT);
        press(&rig, Press::Pause, &player, Asked::Pause);
        player.leave();
        rig.finish();
    }

    #[test]
    fn media_offered_after_the_start_gets_the_player() {
        let mut rig = Rig::new();
        let player = rig.player("one", Playback::Playing);
        rig.start();
        rig.bluez().add_media(rig.adapter());
        rig.bluez().wait_players(1, "Playing", HANG_LIMIT);
        press(&rig, Press::Pause, &player, Asked::Pause);
        player.leave();
        rig.finish();
    }
}
