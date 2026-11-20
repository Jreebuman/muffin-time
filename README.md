# Muffin Time Timers

A shared turn clock for Muffin Time game nights. Everyone opens the site on their own phone, joins with a name, and the clock, turn order and sounds stay in sync across the table.

- **Clock** (`clock.html`): turn timer, direction and seating order, ticking, a siren for the last 5 seconds, an explosion at zero, turn start and end sounds, and a "Pulled a card" button.
- **Referee** (`referee.html`): everything in Clock, plus a Counter / Trap / Action reaction window, turn-order card effects, card and trap counts, a shared soundboard, undo and an event log.

## Playing

1. One person opens a version and joins first. That person is the host.
2. They tap **Copy invite link** and send it to the group. The link ends in a table code, like `#K7QPM`.
3. Everyone opens the link and types their name.

If the host leaves, the next person to have joined takes over, with the clock paused.

## How the sync works

There's no server of our own. Each phone posts its state to a free public MQTT relay (`broker.emqx.io`, falling back to `broker.hivemq.com`) under the table code, and the host's phone keeps the official clock. The table code keeps groups apart but isn't a password.

To test against your own relay, add `?relay=ws://localhost:8899` to the URL.

## Files

- `index.html`: start page
- `clock.html`, `referee.html`: the two versions
- `relay.js`: the small sync layer over MQTT
- `mqtt.min.js`: MQTT.js 5.10.1 (MIT), included in the repo so the site doesn't depend on a CDN
- `*.mp3`: sound effects
