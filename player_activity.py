"""Opt-in, local player connection history; never touches Bedrock world data."""

import asyncio
import sqlite3
import time
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from fastapi import APIRouter, HTTPException, Query, Request, Security
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from bedrock_server_manager import (
    ExistingServerName,
    PluginBase,
    PluginScope,
    app_event,
    require_permissions,
    task_loop,
)
from bedrock_server_manager.events.context import PluginEvent
from bedrock_server_manager.events.player import AfterPlayerChange, PlayerTransition
from bedrock_server_manager.state.display_name import (
    DISPLAY_NAME_KEY,
    display_name_or_none,
)
from bedrock_server_manager.utils.threads import run_in_thread
from bedrock_server_manager.web.schemas.users import UserResponse


class PluginSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    servers: list[ExistingServerName] = Field(
        default_factory=list,
        description="Explicitly select servers to track. Empty means no collection.",
    )
    retention_days: int = Field(default=90, ge=1, le=3650)


class ActivityStore:
    """Private, transactional session history with persistent event deduplication."""

    def __init__(self, path: Path):
        self.path = path

    def connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.path, timeout=5)
        connection.row_factory = sqlite3.Row
        return connection

    def initialize(self) -> None:
        with closing(self.connect()) as db, db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS sessions (
                    id INTEGER PRIMARY KEY,
                    server TEXT NOT NULL, generation TEXT NOT NULL,
                    xuid TEXT NOT NULL, player TEXT NOT NULL,
                    joined REAL NOT NULL, departed REAL,
                    status TEXT NOT NULL, observed REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS session_identity
                    ON sessions(server, generation, xuid, status);
                CREATE INDEX IF NOT EXISTS session_recent ON sessions(observed);
                CREATE TABLE IF NOT EXISTS watermarks (
                    server TEXT NOT NULL, generation TEXT NOT NULL,
                    xuid TEXT NOT NULL, sequence INTEGER NOT NULL,
                    observed REAL NOT NULL,
                    PRIMARY KEY(server, generation, xuid)
                );
                """)
            # A reload/restart is an observation gap, not a known disconnect time.
            db.execute("UPDATE sessions SET status='incomplete' WHERE status='online'")

    def invalidate_open(self) -> None:
        with closing(self.connect()) as db, db:
            db.execute("UPDATE sessions SET status='incomplete' WHERE status='online'")

    def maintain(
        self, db: sqlite3.Connection, settings: PluginSettings, now: float
    ) -> None:
        placeholders = ",".join("?" for _ in settings.servers)
        if placeholders:
            db.execute(
                f"UPDATE sessions SET status='incomplete' WHERE status='online' "
                f"AND server NOT IN ({placeholders})",
                tuple(settings.servers),
            )
        else:
            db.execute("UPDATE sessions SET status='incomplete' WHERE status='online'")
        cutoff = now - settings.retention_days * 86400
        db.execute(
            "DELETE FROM sessions WHERE status!='online' AND observed < ?", (cutoff,)
        )
        db.execute(
            """DELETE FROM watermarks WHERE observed < ? AND NOT EXISTS (
                SELECT 1 FROM sessions s WHERE s.server=watermarks.server
                AND s.generation=watermarks.generation AND s.xuid=watermarks.xuid
                AND s.status='online')""",
            (cutoff,),
        )

    def prune(self, settings: PluginSettings, now: float) -> None:
        with closing(self.connect()) as db, db:
            self.maintain(db, settings, now)

    def transition(
        self, event: PlayerTransition, settings: PluginSettings, now: float
    ) -> None:
        with closing(self.connect()) as db, db:
            self.maintain(db, settings, now)
            if event.server_name not in settings.servers:
                return
            identity = (event.server_name, event.generation, event.xuid)
            previous = db.execute(
                "SELECT sequence FROM watermarks WHERE server=? AND generation=? AND xuid=?",
                identity,
            ).fetchone()
            if previous and previous["sequence"] >= event.sequence:
                return
            db.execute(
                """INSERT INTO watermarks VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(server, generation, xuid) DO UPDATE SET
                sequence=excluded.sequence, observed=excluded.observed""",
                (*identity, event.sequence, now),
            )
            if event.action == "connected":
                # A new process cannot inherit an open connection from an old process.
                db.execute(
                    """UPDATE sessions SET status='incomplete' WHERE server=? AND xuid=?
                    AND generation!=? AND status='online'""",
                    (event.server_name, event.xuid, event.generation),
                )
                existing = db.execute(
                    """SELECT 1 FROM sessions WHERE server=? AND generation=? AND xuid=?
                    AND status='online'""",
                    identity,
                ).fetchone()
                if not existing:
                    db.execute(
                        """INSERT INTO sessions(server,generation,xuid,player,joined,status,observed)
                        VALUES (?, ?, ?, ?, ?, 'online', ?)""",
                        (*identity, event.name, now, now),
                    )
            else:
                db.execute(
                    """UPDATE sessions SET
                    status=CASE WHEN ?='observed' AND joined<=? THEN 'complete' ELSE 'incomplete' END,
                    departed=CASE WHEN ?='observed' AND joined<=? THEN ? ELSE NULL END,
                    observed=? WHERE server=? AND generation=? AND xuid=? AND status='online'""",
                    (event.reason, now, event.reason, now, now, now, *identity),
                )

    def reconcile(
        self, server: str, xuids: list[str], settings: PluginSettings, now: float
    ) -> None:
        """A snapshot can invalidate a missing connection, never invent a join."""
        with closing(self.connect()) as db, db:
            self.maintain(db, settings, now)
            if server not in settings.servers:
                return
            active = set(xuids)
            for row in db.execute(
                "SELECT id,xuid FROM sessions WHERE server=? AND status='online'",
                (server,),
            ):
                if row["xuid"] not in active:
                    db.execute(
                        "UPDATE sessions SET status='incomplete', observed=? WHERE id=?",
                        (now, row["id"]),
                    )

    def report(
        self,
        settings: PluginSettings,
        now: float,
        server: str,
        player: str = "",
        period: str = "all",
        zone: ZoneInfo = ZoneInfo("UTC"),
    ) -> dict[str, Any]:
        """Filter observed sessions, clipping confirmed durations to the local date range."""
        start = period_start(now, period, zone)
        chart_start = period_start(now, period if period != "all" else "30d", zone)
        with closing(self.connect()) as db, db:
            self.maintain(db, settings, now)
            servers = sorted(
                set(settings.servers)
                | {
                    row["server"]
                    for row in db.execute("SELECT DISTINCT server FROM sessions")
                }
            )
            names = [
                row["player"]
                for row in db.execute(
                    "SELECT DISTINCT player FROM sessions ORDER BY player COLLATE NOCASE LIMIT 1000"
                )
            ]
            if player and player not in names:
                names.append(player)
            conditions = []
            params: list[Any] = [start]
            if server:
                conditions.append("server=?")
                params.append(server)
            if player:
                conditions.append("player=? COLLATE NOCASE")
                params.append(player)
            if start is not None:
                conditions.append("(status='online' OR observed>=?)")
                params.append(start)
            where = " WHERE " + " AND ".join(conditions) if conditions else ""
            # Unknown end times never contribute to confirmed duration.
            cte = (
                "WITH selected AS (SELECT *, CASE WHEN status='complete' "
                "THEN MAX(0,departed-MAX(joined,COALESCE(?,joined))) ELSE NULL END AS seconds "
                "FROM sessions" + where + ") "
            )

            def query(sql: str) -> sqlite3.Cursor:
                return db.execute(cte + sql, params)

            totals = dict(
                query("""SELECT COUNT(DISTINCT xuid) AS players, COUNT(*) AS sessions,
                COUNT(DISTINCT CASE WHEN status='online' THEN xuid END) AS online,
                COALESCE(SUM(status='incomplete'),0) AS incomplete,
                COALESCE(SUM(seconds),0) AS seconds FROM selected""").fetchone()
            )
            fleet = [
                dict(row)
                for row in query(
                    """SELECT server, COUNT(DISTINCT xuid) AS players, COUNT(*) AS sessions,
                SUM(status='online') AS online, COALESCE(SUM(seconds),0) AS seconds
                FROM selected GROUP BY server ORDER BY server"""
                )
            ]
            known = {row["server"] for row in fleet}
            fleet.extend(
                dict(server=name, players=0, sessions=0, online=0, seconds=0)
                for name in servers
                if name not in known and (not server or name == server)
            )
            fleet.sort(key=lambda row: row["server"])
            players = [
                dict(row)
                for row in query(
                    """SELECT xuid, GROUP_CONCAT(DISTINCT server) AS server,
                (SELECT p.player FROM selected p WHERE p.xuid=s.xuid
                ORDER BY p.observed DESC,p.id DESC LIMIT 1) AS player,
                MIN(joined) AS first_seen, MAX(observed) AS last_seen,
                COUNT(*) AS sessions, MAX(status='online') AS online,
                AVG(seconds) AS average, MAX(seconds) AS longest,
                COALESCE(SUM(seconds),0) AS seconds
                FROM selected s GROUP BY xuid ORDER BY last_seen DESC LIMIT 200"""
                )
            ]
            # Union overlapping intervals per identity for aggregate and per-player
            # totals across servers. Individual session averages remain literal.
            seconds_by_player: dict[str, float] = {}
            last_xuid = None
            end = 0.0
            daily: dict[str, float] = {}
            chart_day = local_datetime(
                chart_start if chart_start is not None else now, zone
            ).date()
            last_day = local_datetime(now, zone).date()
            while chart_day <= last_day:
                daily[chart_day.isoformat()] = 0
                chart_day += timedelta(days=1)
            for row in query(
                "SELECT xuid,joined,departed FROM selected WHERE status='complete' ORDER BY xuid,joined"
            ):
                joined = max(
                    row["joined"], start if start is not None else row["joined"]
                )
                departed = row["departed"]
                xuid = row["xuid"]
                if xuid != last_xuid:
                    last_xuid, end = xuid, joined
                seconds_by_player[xuid] = seconds_by_player.get(xuid, 0) + max(
                    0.0, departed - max(end, joined)
                )
                end = max(end, departed)
                day = local_datetime(departed, zone).date().isoformat()
                if day in daily:
                    daily[day] += max(
                        0.0,
                        departed
                        - max(
                            joined, chart_start if chart_start is not None else joined
                        ),
                    )
            totals["seconds"] = sum(seconds_by_player.values())
            for row in players:
                row["seconds"] = seconds_by_player.get(row["xuid"], 0)
            sessions = [
                dict(row)
                for row in query(
                    """SELECT server,player,joined,departed,status,seconds FROM selected
                ORDER BY (status='online') DESC,joined DESC,id DESC LIMIT 100"""
                )
            ]
            return dict(
                totals=totals,
                fleet=fleet,
                players=players,
                sessions=sessions,
                daily=[
                    {"day": day, "minutes": round(seconds / 60, 1)}
                    for day, seconds in daily.items()
                ],
                servers=servers,
                names=names,
            )


PERIODS = {
    "all": "All retained history",
    "today": "Today",
    "7d": "Last 7 days",
    "30d": "Last 30 days",
}

UNIX_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def local_datetime(value: float, zone: ZoneInfo) -> datetime:
    """Convert without the platform C runtime's timestamp range restrictions."""
    return (UNIX_EPOCH + timedelta(seconds=value)).astimezone(zone)


def period_start(now: float, period: str, zone: ZoneInfo) -> float | None:
    if period == "all":
        return None
    days = {"today": 1, "7d": 7, "30d": 30}[period]
    local = local_datetime(now, zone)
    midnight = (
        local.replace(hour=0, minute=0, second=0, microsecond=0)
        - timedelta(days=days - 1)
    ).astimezone(timezone.utc)
    return (midnight - UNIX_EPOCH).total_seconds()


def timestamp(value: float | None, zone: ZoneInfo = ZoneInfo("UTC")) -> str:
    if value is None:
        return "—"
    return local_datetime(value, zone).strftime("%Y-%m-%d %H:%M:%S")


def duration(seconds: float | None) -> str:
    minutes = max(0, int(seconds or 0)) // 60
    return f"{minutes // 60}h {minutes % 60:02d}m"


def component(kind: str, **props: Any) -> dict[str, Any]:
    return {"type": kind, "props": props}


def card(title: str, *children: dict[str, Any]) -> dict[str, Any]:
    return {"type": "Card", "props": {"title": title}, "children": list(children)}


def dashboard(
    report: dict[str, Any],
    settings: PluginSettings,
    server: str,
    now: float,
    *,
    player: str = "",
    period: str = "all",
    zone: ZoneInfo = ZoneInfo("UTC"),
    labels: dict[str, str] | None = None,
) -> dict[str, Any]:
    totals = report["totals"]
    labels = labels or {}

    def label(name: str) -> str:
        return labels.get(name, name)

    def select(
        name: str, title: str, value: str, choices: list[dict[str, str]]
    ) -> dict[str, Any]:
        return {
            "type": "Column",
            "props": {"className": "activity-filter"},
            "children": [
                component("Text", content=title),
                component(
                    "Select",
                    id=name,
                    label=title,
                    value=value,
                    options=choices,
                    onChangeAction={"type": "navigate", "dynamicParam": name},
                ),
            ],
        }

    server_names = sorted(
        set(report["servers"]) | set(labels), key=lambda name: label(name).casefold()
    )
    if server and server not in server_names:
        server_names.append(server)
    fleet = list(report["fleet"])
    known = {row["server"] for row in fleet}
    fleet.extend(
        dict(server=name, players=0, sessions=0, online=0, seconds=0)
        for name in server_names
        if name not in known and (not server or server == name)
    )
    fleet.sort(key=lambda row: label(row["server"]).casefold())
    chart_range = "Last 30 days" if period == "all" else PERIODS[period]
    children = [
        component("Text", content="Player Activity", variant="h1"),
        component(
            "Text",
            content="Observed connection time includes idle time. Incomplete sessions are excluded from confirmed totals.",
        ),
        component(
            "Text",
            content="Tracking: "
            + (
                ", ".join(label(name) for name in settings.servers)
                or "No servers selected. Configure this plugin to begin recording."
            )
            + f" · Retention: {settings.retention_days} days · Timezone: {zone.key}",
        ),
        card(
            "Filters",
            {
                "type": "Row",
                "props": {"className": "activity-filters"},
                "children": [
                    select(
                        "activity_server",
                        "Server",
                        server,
                        [{"value": "", "label": "All servers"}]
                        + [
                            {"value": name, "label": label(name)}
                            for name in server_names
                        ],
                    ),
                    select(
                        "activity_player",
                        "Player",
                        player,
                        [{"value": "", "label": "All players"}]
                        + [{"value": name, "label": name} for name in report["names"]],
                    ),
                    select(
                        "activity_period",
                        "Date range",
                        period,
                        [
                            {"value": value, "label": title}
                            for value, title in PERIODS.items()
                        ],
                    ),
                ],
            },
        ),
        component(
            "Text",
            variant="h2",
            content=f"{label(server) if server else 'All servers'} · {player or 'All players'} · {PERIODS[period]}",
        ),
        {
            "type": "Row",
            "children": [
                component(
                    "StatCard",
                    label="Observed players",
                    value=totals["players"],
                    icon="Users",
                ),
                component(
                    "StatCard",
                    label="Observed online",
                    value=totals["online"] or 0,
                    icon="Activity",
                ),
                component(
                    "StatCard",
                    label="Confirmed connected time",
                    value=duration(totals["seconds"]),
                    icon="Clock",
                ),
                component(
                    "StatCard",
                    label="Incomplete sessions",
                    value=totals["incomplete"] or 0,
                    icon="AlertCircle",
                ),
            ],
        },
        card(
            "Server overview",
            component(
                "Table",
                className="activity-table",
                headers=[
                    "Server",
                    "Collection",
                    "Players",
                    "Observed online",
                    "Sessions",
                    "Confirmed time",
                ],
                rows=[
                    [
                        label(r["server"]),
                        (
                            "Tracking"
                            if r["server"] in settings.servers
                            else "Not tracking"
                        ),
                        r["players"],
                        r["online"],
                        r["sessions"],
                        duration(r["seconds"]),
                    ]
                    for r in fleet
                ],
            ),
        ),
        card(
            f"Completed session minutes by end date ({chart_range}, {zone.key})",
            component(
                "Chart",
                type="bar",
                data=report["daily"],
                xAxis="day",
                maxPoints=30,
                series=[
                    {
                        "dataKey": "minutes",
                        "name": "Minutes",
                        "color": "var(--bsm-success)",
                    }
                ],
            ),
        ),
        card(
            "Player history",
            component(
                "Table",
                className="activity-table activity-player-table",
                headers=[
                    "Gamertag",
                    "Servers",
                    "First observed",
                    "Last event",
                    "Sessions",
                    "Status",
                    "Confirmed time",
                    "Average",
                    "Longest",
                ],
                rows=[
                    [
                        r["player"],
                        ", ".join(
                            label(name) for name in sorted(r["server"].split(","))
                        ),
                        timestamp(r["first_seen"], zone),
                        timestamp(r["last_seen"], zone),
                        r["sessions"],
                        "Online" if r["online"] else "Not observed online",
                        duration(r["seconds"]),
                        duration(r["average"]) if r["average"] is not None else "—",
                        duration(r["longest"]) if r["longest"] is not None else "—",
                    ]
                    for r in report["players"]
                ],
            ),
        ),
        card(
            "Recent sessions",
            component(
                "Table",
                className="activity-table",
                headers=[
                    "Server",
                    "Gamertag",
                    "Joined",
                    "Left",
                    "Status",
                    "Connected time",
                ],
                rows=[
                    [
                        label(r["server"]),
                        r["player"],
                        timestamp(r["joined"], zone),
                        timestamp(r["departed"], zone),
                        r["status"],
                        (
                            duration(r["seconds"])
                            if r["status"] == "complete"
                            else (
                                duration(
                                    now
                                    - max(
                                        r["joined"],
                                        period_start(now, period, zone) or r["joined"],
                                    )
                                )
                                + " (ongoing)"
                                if r["status"] == "online"
                                else "Unknown"
                            )
                        ),
                    ]
                    for r in report["sessions"]
                ],
            ),
        ),
        component(
            "Text",
            content="Filters apply to all results. Confirmed time is clipped to the selected range; overlapping sessions for the same account are merged in combined totals. Server rows and charts sum server sessions. Up to 200 player entries and 100 recent sessions; first/last observations refer to matching sessions.",
        ),
        component(
            "Text",
            content="History begins when collection is enabled. Players already connected may not appear until reconnecting. No chat, IP addresses, inventories or world files are collected.",
        ),
    ]
    return {
        "type": "Container",
        "props": {"className": "player-activity-dashboard"},
        "refreshInterval": 30,
        "children": children,
    }


class PlayerActivityPlugin(PluginBase):
    name = "Player Activity"
    version = "0.2.0"
    author = "x-lr8"
    description = "Optional local connection history and player activity dashboard."
    settings_model = PluginSettings
    permissions = [PluginScope.SERVERS_READ]
    http_permissions = [("view", "View player activity history", ["admin"])]

    async def settings(self) -> PluginSettings:
        return PluginSettings.model_validate(await self.get_plugin_settings())

    @app_event("on_load")
    async def load(self) -> None:
        path = await self.api.runtime.get_plugin_data_path("activity.sqlite3")
        self.store = ActivityStore(path)
        self.lock = asyncio.Lock()
        self.gap = False
        await run_in_thread(self.store.initialize)
        self.api.events.observe(
            "after_server_player_connected",
            self.player_event,
            payload_model=PlayerTransition,
        )
        self.api.events.observe(
            "after_server_player_disconnected",
            self.player_event,
            payload_model=PlayerTransition,
        )
        self.api.events.observe(
            "after_server_players_change",
            self.snapshot_event,
            payload_model=AfterPlayerChange,
        )
        self.router = APIRouter()

        @self.router.get(
            "/player_activity/ui",
            name="Player Activity",
            operation_id="player_activity_native_ui",
            tags=["plugin-json-ui"],
            response_class=JSONResponse,
        )
        async def get_ui(
            request: Request,
            activity_server: str = Query(default="", max_length=80),
            activity_player: str = Query(default="", max_length=128),
            activity_period: Literal["all", "today", "7d", "30d"] = "all",
            browser_timezone: str = Query(default="UTC", max_length=128),
            user: UserResponse = Security(
                require_permissions, scopes=["plugin:player_activity:view"]
            ),
        ) -> JSONResponse:
            authorization = getattr(request.state, "authorization", None)
            if (
                user.role != "admin"
                or authorization is None
                or authorization.restricted
            ):
                raise HTTPException(403, "Unrestricted administrator access required.")
            try:
                zone = ZoneInfo(browser_timezone)
            except (ZoneInfoNotFoundError, ValueError):
                zone = ZoneInfo("UTC")
            async with self.lock:
                settings = await self.settings()
                await self.recover_gap()
                now = time.time()
                report = await run_in_thread(
                    self.store.report,
                    settings,
                    now,
                    activity_server,
                    activity_player,
                    activity_period,
                    zone,
                )
            labels = await self.server_labels()
            return JSONResponse(
                dashboard(
                    report,
                    settings,
                    activity_server,
                    now,
                    player=activity_player,
                    period=activity_period,
                    zone=zone,
                    labels=labels,
                ),
                headers={"Cache-Control": "no-store"},
            )

    async def server_labels(self) -> dict[str, str]:
        """Resolve only presentation labels via the existing read-only API."""
        labels: dict[str, str] = {}
        try:
            result = await self.api.server.get_valid_names({})
            for name in result.server_names:
                labels[name] = name
                try:
                    value = await self.api.server.get_setting(
                        {"server_name": name, "key": f"custom.{DISPLAY_NAME_KEY}"}
                    )
                    labels[name] = display_name_or_none(value.value) or name
                except Exception:
                    # A deleted/unavailable server retains its stable identifier.
                    pass
        except Exception:
            self.logger.warning("Could not resolve server display labels.")
        return labels

    async def recover_gap(self) -> None:
        if self.gap:
            await run_in_thread(self.store.invalidate_open)
            self.gap = False

    async def player_event(self, event: PluginEvent[PlayerTransition]) -> None:
        now = time.time()
        async with self.lock:
            try:
                await self.recover_gap()
                await run_in_thread(
                    self.store.transition, event.payload, await self.settings(), now
                )
            except (Exception, asyncio.CancelledError):
                self.gap = True
                raise

    async def snapshot_event(self, event: PluginEvent[AfterPlayerChange]) -> None:
        now = time.time()
        async with self.lock:
            try:
                await self.recover_gap()
                await run_in_thread(
                    self.store.reconcile,
                    event.payload.server_name,
                    [p.xuid for p in event.payload.players],
                    await self.settings(),
                    now,
                )
            except (Exception, asyncio.CancelledError):
                self.gap = True
                raise

    @task_loop(60)
    async def retention(self) -> None:
        async with self.lock:
            await self.recover_gap()
            await run_in_thread(self.store.prune, await self.settings(), time.time())
