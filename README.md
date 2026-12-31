# BSM Player Activity

Optional, local player connection history and playtime statistics for Bedrock Server Manager (BSM). This is **not** a Minecraft behavior pack or resource pack.

## Version 0.2.0

- Fleet-wide dashboard independent of the selected server workspace.
- Per-server and per-player history, first/last observed events, connected duration, average and longest sessions.
- Server, Gamertag and date-range filters; browser-local timestamps and activity chart.
- Explicit server opt-in and configurable history retention (90 days by default).
- Confirmed durations require observed joins/disconnects; interrupted sessions are incomplete. Connected time includes idle time, and earlier logs are not backfilled.
- The dashboard requires unrestricted administrator access. It does not collect chat, IP addresses, inventories or world files.

## Compatibility and installation

The source in this repository is an unchanged copy of the bundled plugin tested in [x-lr8's BSM fork at c4235af56109](https://github.com/x-lr8/bedrock-server-manager/tree/c4235af561090662738fef60c72e98365cf6442c), with [frontend revision 6c5680aa3bd3](https://github.com/x-lr8/bsm-frontend/tree/6c5680aa3bd3149c97cad974efae8a5590e931d1). It uses typed player transition events, plugin-private storage, dynamic JSON UI and permissions APIs, and the fork's display-name helpers. **Standalone installation and other BSM versions (including upstream stock BSM) are not yet independently validated.** Use a disposable DEV instance for compatibility testing.

If your BSM build already bundles Player Activity, do not install another copy. Enable the bundled plugin instead.

For a compatible build without the bundled plugin:

1. Download the source archive and extract only `player_activity.py`.
2. Review the source and back up the manager's configuration and data, including any existing activity database.
3. Place the file, with its original filename, in BSM's configured plugin directory (`paths.plugins`). Do not put it in Minecraft's behavior or resource packs.
4. Refresh plugin discovery or restart BSM according to its [plugin documentation](https://bedrock-server-manager.readthedocs.io/en/latest/). Verify the plugin name and version and check the logs before enabling.
5. Enable Player Activity, select the servers to track in Plugin Settings, choose retention, and save. Confirm collection by joining and leaving a DEV server.

This plugin stores session history in its plugin-private `activity.sqlite3` database. It does not edit Minecraft world/player databases, server properties, or backup archives. Preserve plugin configuration and its data directory during upgrades; retention intentionally prunes expired history and an observation gap can mark open sessions incomplete.

## Source and verification

- [Original source, exact tested revision](https://github.com/x-lr8/bedrock-server-manager/blob/c4235af561090662738fef60c72e98365cf6442c/src/bedrock_server_manager/plugins/default/player_activity.py)
- [Backend plugin tests](https://github.com/x-lr8/bedrock-server-manager/blob/c4235af561090662738fef60c72e98365cf6442c/tests/plugins/test_player_activity.py)
- [Passing backend matrix](https://github.com/x-lr8/bedrock-server-manager/actions/runs/52848945787)
- [Passing frontend test workflow](https://github.com/x-lr8/bsm-frontend/actions/runs/52846462338)

The bundled functionality passed DEV operator tests. This independent distribution remains a preview until installation and version compatibility are validated separately.

## License

GNU Affero General Public License v3. See [LICENSE](LICENSE). Source attribution and upstream license are retained.
