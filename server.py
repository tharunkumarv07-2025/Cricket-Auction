import copy
import hashlib
import math
import os
import random
import secrets
import string
import threading
import time
import uuid
from contextlib import contextmanager, nullcontext
from datetime import datetime, timedelta, timezone
from functools import wraps
from xml.sax.saxutils import escape as escape_xml

from flask import Flask, jsonify, render_template, request
from flask_socketio import SocketIO, emit, join_room as socket_join_room, leave_room
from sqlalchemy.exc import SQLAlchemyError

from catalog import MODES
from database import (
    archive_rooms,
    clear_rooms,
    delete_expired_post_auction,
    expired_post_auction_codes,
    load_post_auctions,
    load_rooms,
    save_rooms,
    save_room_states,
)


app = Flask(__name__)
app.config["SECRET_KEY"] = os.environ.get("AUCTION_SECRET_KEY", secrets.token_hex(32))
socketio = SocketIO(app, async_mode="threading")

_rooms = {}
_post_auctions = {}
_rooms_lock = threading.RLock()
_room_locks = {}
_durable_rooms = {}
_persistence_context = threading.local()
_persistence_queue_lock = threading.Lock()
_pending_persistence = set()
_persistence_worker_running = False
_persistence_error_rooms = set()
_archive_cleanup_lock = threading.Lock()
_archive_cleanup_worker_running = False
_ALLOWED_TIMERS = {2, 5, 8, 10}
_ALLOWED_MAX_BIDS = {25.0, 30.0}
_MAX_UNSOLD_ROUNDS = 2
_BID_ARRIVAL_GRACE_SECONDS = 1.0
_POST_AUCTION_RETENTION_DAYS = 1


@contextmanager
def _room_lock(code):
    with _rooms_lock:
        entry = _room_locks.get(code)
        if entry is None:
            entry = {"lock": threading.RLock(), "users": 0}
            _room_locks[code] = entry
        entry["users"] += 1
    try:
        with entry["lock"]:
            yield
    finally:
        with _rooms_lock:
            entry["users"] -= 1
            if entry["users"] == 0 and _room_locks.get(code) is entry:
                del _room_locks[code]


def _room_for_code(code):
    with _rooms_lock:
        return _rooms.get(code) or _post_auctions.get(code)


def _move_to_post_auction(room):
    code = room["code"]
    room.setdefault("archived_at", datetime.now(timezone.utc).isoformat())
    retained_participants = {
        participant_id
        for participant_id, participant in room["participants"].items()
        if participant.get("active", True)
        and (
            participant.get("can_bid", False)
            or participant.get("is_spectator", False)
        )
    }
    room["removed_participant_ids"] = sorted(
        set(room.get("removed_participant_ids", []))
        | (set(room["participants"]) - retained_participants)
    )
    room["participants"] = {
        participant_id: participant
        for participant_id, participant in room["participants"].items()
        if participant_id in retained_participants
    }
    room.update({
        "timer_seconds": None,
        "max_bid": None,
        "players": [],
        "auction_players": [],
        "player_index": -1,
        "current_player": None,
        "current_bid": None,
        "leader_id": None,
        "sold_ids": set(),
        "removed_ids": set(),
        "unsold_ids": [],
        "nominations": {},
        "result": None,
        "round": "post_auction",
        "unsold_round_number": 0,
        "deadline": None,
        "advance_deadline": None,
        "remaining_seconds": None,
        "paused_from": None,
        "turn_id": 0,
        "set_order": [],
        "activity_log": [],
        "chat_messages": [],
    })
    with _rooms_lock:
        _rooms.pop(code, None)
        _post_auctions[code] = room


def _archive_expired(room, cutoff):
    archived_at = room.get("archived_at")
    if not archived_at:
        return False
    archived_at = datetime.fromisoformat(archived_at)
    if archived_at.tzinfo is None:
        archived_at = archived_at.replace(tzinfo=timezone.utc)
    return archived_at <= cutoff


def _remove_expired_archive(code, room, cutoff):
    if not room or room["status"] != "finished" or not _archive_expired(room, cutoff):
        return False
    delete_expired_post_auction(code, cutoff)
    with _rooms_lock:
        if _post_auctions.get(code) is room:
            _post_auctions.pop(code, None)
        _durable_rooms.pop(code, None)
    return True


def _cleanup_expired_post_auctions(cutoff=None):
    cutoff = cutoff or (
        datetime.now(timezone.utc)
        - timedelta(days=_POST_AUCTION_RETENTION_DAYS)
    )
    codes = set(expired_post_auction_codes(cutoff))
    with _rooms_lock:
        codes.update(
            code for code, room in _post_auctions.items()
            if _archive_expired(room, cutoff)
        )
    for code in codes:
        with _room_lock(code):
            room = _room_for_code(code)
            if room:
                _remove_expired_archive(code, room, cutoff)
            else:
                delete_expired_post_auction(code, cutoff)


def _archive_cleanup_worker():
    while True:
        socketio.sleep(60)
        try:
            _cleanup_expired_post_auctions()
        except SQLAlchemyError:
            app.logger.exception("Could not remove expired post-auction data")


def _new_code():
    alphabet = string.ascii_uppercase + string.digits
    with _rooms_lock:
        while True:
            code = "".join(secrets.choice(alphabet) for _ in range(6))
            if code not in _rooms and code not in _post_auctions:
                return code


def _mode(mode_id):
    return MODES.get(mode_id)


def _team(mode_id, team_id):
    mode = _mode(mode_id)
    if not mode:
        return None
    return next((team for team in mode["teams"] if team["id"] == team_id), None)


def _participant(room, participant_id, credential):
    participant = room["participants"].get(participant_id)
    if not participant:
        return None
    supplied_credential = str(credential or "")
    if participant.get("_credential_hashed"):
        supplied_credential = hashlib.sha256(
            supplied_credential.encode("utf-8")
        ).hexdigest()
    if not secrets.compare_digest(participant["credential"], supplied_credential):
        return None
    return participant


def _is_host(room, participant):
    return participant["id"] == room["host_id"]


def _is_overseas(mode, player, participant):
    if mode["domestic_rule"] == "India":
        domestic_country = "India"
    else:
        domestic_country = participant["team_country"]
    return player["country"] != domestic_country


def _next_increment(price):
    if price < 1:
        return 0.10
    return 0.25


def _record_activity(room, actor, action, details=None):
    room["activity_log"].append({
        "id": uuid.uuid4().hex,
        "actor": actor,
        "action": action,
        "details": details or {},
        "created_at": datetime.now(timezone.utc).isoformat(),
    })


def _set_sound(room, sound):
    room["sound_event_id"] += 1
    room["sound_event"] = {"id": room["sound_event_id"], "type": sound}


def _public_player(player, status=None):
    return {
        "id": player["id"],
        "name": player["name"],
        "country": player["country"],
        "flag": player["flag"],
        "role": player["role"],
        "base_price": player["base_price"],
        "auction_set": player["auction_set"],
        "status": status,
    }


def _available_teams(room):
    taken = {
        participant["team_id"]
        for participant in room["participants"].values()
        if participant.get("active", True) and not participant.get("is_spectator", False)
    }
    return [
        dict(team, taken=team["id"] in taken)
        for team in MODES[room["mode_id"]]["teams"]
    ]


def _public_participant(participant, mode, viewer_id=None):
    squad = []
    for item in participant["squad"]:
        squad.append({
            "id": item["id"],
            "name": item["name"],
            "country": item["country"],
            "flag": item["flag"],
            "role": item["role"],
            "price": item["price"],
            "overseas": item["overseas"],
            "stats": item.get("stats", ""),
            "batting_position": item.get("batting_position", ""),
            "batting_style": item.get("batting_style", ""),
            "bowling_style": item.get("bowling_style", ""),
            "auction_set": item.get("auction_set", ""),
        })
    lineup = participant.get("lineup") or {
        "xi_ids": [],
        "impact_player_id": None,
        "submitted": False,
        "submitted_at": None,
    }
    return {
        "id": participant["id"],
        "name": participant["name"],
        "team_id": participant["team_id"],
        "team_name": participant["team_name"],
        "team_country": participant["team_country"],
        "online": participant["online"],
        "can_bid": participant["can_bid"],
        "is_spectator": participant.get("is_spectator", False),
        "purse": round(participant["purse"], 2),
        "spent": round(participant["spent"], 2),
        "squad_count": len(squad),
        "squad": squad,
        "overseas_count": sum(1 for player in squad if player["overseas"]),
        "lineup": (
            copy.deepcopy(lineup)
            if participant["id"] == viewer_id or lineup.get("submitted")
            else None
        ),
        "is_viewer": participant["id"] == viewer_id,
        "is_host": participant["id"] == mode.get("_host_id"),
    }


def _room_state(room, viewer_id):
    mode = MODES[room["mode_id"]]
    current = room["current_player"]
    viewer_is_host = viewer_id == room["host_id"]
    participants = []
    mode_for_participant = dict(mode)
    mode_for_participant["_host_id"] = room["host_id"]
    for participant in room["participants"].values():
        if participant.get("active", True):
            participants.append(_public_participant(participant, mode_for_participant, viewer_id))
    leader = room["participants"].get(room["leader_id"]) if room["leader_id"] else None
    time_left = None
    if room["status"] == "live" and room["deadline"]:
        time_left = max(0, room["deadline"] - time.time())
    elif room["status"] == "paused" and room["paused_from"] == "live":
        time_left = round(room["remaining_seconds"], 1)
    advance_time_left = None
    if room["status"] == "closed" and room["advance_deadline"]:
        advance_time_left = max(0, round(room["advance_deadline"] - time.time(), 1))
    elif room["status"] == "paused" and room["paused_from"] == "closed":
        advance_time_left = round(room["remaining_seconds"], 1)
    player_sets = []
    for auction_set in room["set_order"]:
        set_players = []
        for player in room["auction_players"]:
            if player["auction_set"] != auction_set:
                continue
            if player["id"] in room["sold_ids"] or player["id"] in room["unsold_ids"]:
                continue
            if current and player["id"] == current["id"]:
                player_status = "current"
            elif player["id"] in room["removed_ids"]:
                player_status = "removed"
            elif room["status"] == "unsold_selection":
                player_status = "not_auctioned"
            elif room["status"] == "finished":
                player_status = "not_auctioned"
            else:
                player_status = "upcoming"
            set_players.append(_public_player(player, player_status))
        if set_players:
            player_sets.append({"name": auction_set, "players": set_players})
    nominations_by_player = {}
    for participant_id, player_ids in room["nominations"].items():
        participant = room["participants"].get(participant_id)
        if not participant:
            continue
        for player_id in player_ids:
            nominations_by_player.setdefault(player_id, []).append(participant["team_id"])
    player_catalog = {player["id"]: player for player in room["auction_players"]}
    unsold_players = [
        {
            **_public_player(player_catalog[player_id], "unsold"),
            "nominated_by": nominations_by_player.get(player_id, []),
        }
        for player_id in room["unsold_ids"]
        if player_id in player_catalog
    ]
    visible_proposals = [
        proposal for proposal in room["trade_proposals"]
        if proposal["requester_id"] == viewer_id
        or proposal["target_id"] == viewer_id
    ]
    return {
        "code": room["code"],
        "mode": {
            "id": mode["id"],
            "name": mode["name"],
            "short_name": mode["short_name"],
            "purse": mode["purse"],
            "min_squad": mode["min_squad"],
            "max_squad": mode["max_squad"],
            "max_overseas": mode["max_overseas"],
            "domestic_rule": mode["domestic_rule"],
        },
        "status": room["status"],
        "timer_seconds": room["timer_seconds"],
        "bid_grace_seconds": _BID_ARRIVAL_GRACE_SECONDS,
        "max_bid": room["max_bid"],
        "min_squad": mode.get("min_squad", 18),
        "participants": participants,
        "current_player": current,
        "current_bid": round(room["current_bid"], 2) if room["current_bid"] is not None else None,
        "leader_id": room["leader_id"],
        "leader_name": leader["team_name"] if leader else None,
        "current_set": current["auction_set"] if current else room.get("last_set"),
        "result": room.get("result"),
        "set_order": room["set_order"],
        "time_left": time_left,
        "advance_time_left": advance_time_left,
        "player_sets": player_sets,
        "unsold_players": unsold_players,
        "my_nominations": room["nominations"].get(viewer_id, []),
        "unsold_round_number": room["unsold_round_number"],
        "sold_count": len(room["sold_ids"]),
        "unsold_count": len(room["unsold_ids"]),
        "player_count": len(room["players"]),
        "player_index": room["player_index"],
        "host_id": room["host_id"],
        "viewer_id": viewer_id,
        "spectator_count": sum(
            1 for participant in room["participants"].values()
            if participant.get("active", True) and participant.get("is_spectator", False)
        ),
        "host_participates": room["host_participates"],
        "round": room["round"],
        "sound_event": room["sound_event"],
        "trade_status": room["trade_status"],
        "trade_proposals": visible_proposals,
        "trade_history": room["trade_history"],
        "activity_log": room["activity_log"] if viewer_is_host else [],
        "chat_messages": room.get("chat_messages", [])[-50:],
    }


def _emit_room_state(room):
    for participant in room["participants"].values():
        if participant["online"] and participant["sid"]:
            socketio.emit(
                "room_state",
                _room_state(room, participant["id"]),
                to=participant["sid"],
            )


def _emit_bid_update(room):
    time_left = None
    if room["status"] == "live" and room["deadline"]:
        time_left = max(0, round(room["deadline"] - time.time(), 1))
    update = {
        "code": room["code"],
        "status": room["status"],
        "current_bid": round(room["current_bid"], 2),
        "leader_id": room["leader_id"],
        "time_left": time_left,
        "sound_event": room["sound_event"],
    }
    for participant in room["participants"].values():
        if participant["online"] and participant["sid"]:
            socketio.emit("bid_update", update, to=participant["sid"])


def _serialized_room(room):
    state = dict(room)
    state.pop("auction_players", None)
    state["auction_player_ids"] = [
        player["id"] for player in room["auction_players"]
    ]
    state["players"] = [player["id"] for player in room["players"]]
    state["current_player"] = (
        room["current_player"]["id"] if room["current_player"] else None
    )
    state["sold_ids"] = sorted(room["sold_ids"])
    state["removed_ids"] = sorted(room["removed_ids"])
    participants = {}
    for participant_id, participant in room["participants"].items():
        stored_participant = dict(participant)
        credential = stored_participant.pop("credential")
        if stored_participant.pop("_credential_hashed", False):
            stored_participant["credential_hash"] = credential
        else:
            stored_participant["credential_hash"] = hashlib.sha256(
                credential.encode("utf-8")
            ).hexdigest()
        stored_participant["sid"] = None
        stored_participant["online"] = False
        participants[participant_id] = stored_participant
    state["participants"] = participants
    return state


def _persist_rooms(codes):
    room_states = [
        (code, _room_for_code(code))
        for code in sorted(set(codes))
        if _room_for_code(code)
    ]
    for _, room in room_states:
        _emit_room_state(room)
    try:
        active_states = [
            (code, _serialized_room(room))
            for code, room in room_states
            if room["status"] != "finished"
        ]
        archived_states = [
            (code, _serialized_room(room))
            for code, room in room_states
            if room["status"] == "finished"
        ]
        if active_states and archived_states:
            save_room_states(active_states, archived_states)
        elif active_states:
            save_rooms(active_states)
        else:
            archive_rooms(archived_states)
    except (SQLAlchemyError, TypeError, ValueError):
        app.logger.exception("Could not save auction room state")
        notified_sids = set()
        for code, _ in room_states:
            committed = _durable_rooms.get(code)
            if committed is None:
                _rooms.pop(code, None)
                _post_auctions.pop(code, None)
                continue
            restored = copy.deepcopy(committed)
            _rooms.pop(code, None)
            _post_auctions.pop(code, None)
            target = _post_auctions if restored["status"] == "finished" else _rooms
            target[code] = restored
            for participant in restored["participants"].values():
                sid = participant["sid"]
                if participant["online"] and sid:
                    notified_sids.add(sid)
                    socketio.emit(
                        "persistence_error",
                        {"message": "A room update could not be saved and was rolled back."},
                        to=sid,
                    )
            _emit_room_state(restored)
        return False, notified_sids

    for code, room in room_states:
        _durable_rooms[code] = copy.deepcopy(room)
    return True, set()


def _queue_room_persistence(code):
    global _persistence_worker_running
    with _persistence_queue_lock:
        _pending_persistence.add(code)
        if _persistence_worker_running:
            return
        _persistence_worker_running = True
    socketio.start_background_task(_persistence_worker)


def _persistence_worker():
    global _persistence_worker_running
    while True:
        with _persistence_queue_lock:
            if not _pending_persistence:
                _persistence_worker_running = False
                return
            code = _pending_persistence.pop()

        with _room_lock(code):
            room = _room_for_code(code)
            if not room:
                continue
            snapshot = copy.deepcopy(_serialized_room(room))

        try:
            if snapshot["status"] == "finished":
                archive_rooms([(code, snapshot)])
            else:
                save_rooms([(code, snapshot)])
        except (SQLAlchemyError, TypeError, ValueError):
            app.logger.exception("Could not save auction room state")
            with _persistence_queue_lock:
                should_notify = code not in _persistence_error_rooms
                _persistence_error_rooms.add(code)
                _pending_persistence.add(code)
            if should_notify:
                with _room_lock(code):
                    room = _room_for_code(code)
                    if room:
                        for participant in room["participants"].values():
                            if participant["online"] and participant["sid"]:
                                socketio.emit(
                                    "persistence_error",
                                    {
                                        "message": (
                                            "Room changes are not saving yet. "
                                            "They will be retried automatically."
                                        )
                                    },
                                    to=participant["sid"],
                                )
            socketio.sleep(1)
            continue

        with _persistence_queue_lock:
            _persistence_error_rooms.discard(code)


def _broadcast(room):
    pending = getattr(_persistence_context, "pending_rooms", None)
    if pending is not None:
        pending.add(room["code"])
        return True
    if app.config.get("TESTING"):
        return _persist_rooms([room["code"]])[0]
    _emit_room_state(room)
    _queue_room_persistence(room["code"])
    return True


def _persist_socket_event(handler):
    @wraps(handler)
    def wrapped(data=None):
        payload = data if isinstance(data, dict) else {}
        code = str(payload.get("code", "")).strip().upper()
        lock = _room_lock(code) if code else nullcontext()
        with lock:
            _persistence_context.pending_rooms = set()
            _persistence_context.bid_update_rooms = set()
            try:
                result = handler(data)
                pending = _persistence_context.pending_rooms
                bid_updates = _persistence_context.bid_update_rooms
                if isinstance(result, dict) and result.get("ok"):
                    code = result.get("code")
                    if _room_for_code(code):
                        pending.add(code)
                if pending:
                    if app.config.get("TESTING"):
                        saved, notified_sids = _persist_rooms(pending)
                        if not saved:
                            sid = request.sid
                            if sid not in notified_sids:
                                socketio.emit(
                                    "persistence_error",
                                    {"message": "A room update could not be saved and was rolled back."},
                                    to=sid,
                                )
                            return _ack_error(
                                "The room update could not be saved. It was rolled back; please try again."
                            )
                    else:
                        for code in pending:
                            room = _room_for_code(code)
                            if room:
                                if code in bid_updates:
                                    _emit_bid_update(room)
                                else:
                                    _emit_room_state(room)
                                _queue_room_persistence(code)
                return result
            finally:
                _persistence_context.pending_rooms = None
                _persistence_context.bid_update_rooms = None
    return wrapped


def _ack_error(message):
    return {"ok": False, "error": message}


def _ack_room(room, participant, credential):
    return {
        "ok": True,
        "code": room["code"],
        "participant_id": participant["id"],
        "credential": credential,
        "is_host": _is_host(room, participant),
        "state": _room_state(room, participant["id"]),
    }


def _ordered_players(mode_id, player_ids=None, set_order=None):
    mode = MODES[mode_id]
    included = set(player_ids) if player_ids is not None else None
    ordered = []
    for auction_set in set_order or mode["set_order"]:
        set_players = [
            player for player in mode["players"]
            if player["auction_set"] == auction_set
            and (included is None or player["id"] in included)
        ]
        catalog_order = list(set_players)
        random.SystemRandom().shuffle(set_players)
        if len(set_players) > 1 and set_players == catalog_order:
            set_players = set_players[1:] + set_players[:1]
        ordered.extend(set_players)
    return ordered


def _catalog_ordered_players(mode_id, set_order=None):
    mode = MODES[mode_id]
    return [
        player
        for auction_set in set_order or mode["set_order"]
        for player in mode["players"]
        if player["auction_set"] == auction_set
    ]


def _make_room(mode_id, timer_seconds, host_participates, max_bid=25.0):
    code = _new_code()
    set_order = list(MODES[mode_id]["set_order"])
    players = _ordered_players(mode_id, set_order=set_order)
    auction_players = _catalog_ordered_players(mode_id, set_order=set_order)
    return {
        "code": code,
        "mode_id": mode_id,
        "status": "waiting",
        "timer_seconds": timer_seconds,
        "max_bid": max_bid,
        "host_participates": host_participates,
        "set_order": set_order,
        "auction_order_version": 2,
        "host_id": None,
        "participants": {},
        "players": players,
        "auction_players": auction_players,
        "player_index": -1,
        "current_player": None,
        "current_bid": None,
        "leader_id": None,
        "sold_ids": set(),
        "removed_ids": set(),
        "unsold_ids": [],
        "nominations": {},
        "unsold_round_number": 0,
        "round": "main",
        "result": None,
        "deadline": None,
        "advance_deadline": None,
        "remaining_seconds": None,
        "paused_from": None,
        "turn_id": 0,
        "sound_event_id": 0,
        "sound_event": None,
        "trade_status": "waiting",
        "trade_proposals": [],
        "trade_history": [],
        "trade_id_counter": 0,
        "activity_log": [],
        "chat_messages": [],
    }


def _add_participant(room, name, team, sid, is_host=False, is_spectator=False):
    mode = MODES[room["mode_id"]]
    is_spectator = is_spectator or team is None
    participant_id = uuid.uuid4().hex
    credential = secrets.token_urlsafe(32)
    participant = {
        "id": participant_id,
        "credential": credential,
        "name": name.strip()[:28],
        "active": True,
        "team_id": None if is_spectator else team["id"],
        "team_name": "Spectator" if is_spectator else team["name"],
        "team_country": "" if is_spectator else team["country"],
        "sid": sid,
        "online": True,
        "can_bid": False if is_spectator else (not is_host or room["host_participates"]),
        "is_spectator": is_spectator,
        "purse": mode["purse"],
        "spent": 0.0,
        "squad": [],
        "lineup": {
            "xi_ids": [],
            "impact_player_id": None,
            "submitted": False,
            "submitted_at": None,
        },
    }
    room["participants"][participant_id] = participant
    room["nominations"][participant_id] = []
    if is_host:
        room["host_id"] = participant_id
    return participant, credential


def _get_room_action(data, allow_inactive=False):
    code = str(data.get("code", "")).strip().upper()
    room = _room_for_code(code)
    if room and room["status"] == "finished":
        cutoff = datetime.now(timezone.utc) - timedelta(
            days=_POST_AUCTION_RETENTION_DAYS
        )
        if _remove_expired_archive(code, room, cutoff):
            room = None
    if not room:
        return None, None, _ack_error("Room not found. Check the code and try again.")
    participant = _participant(room, data.get("participant_id"), data.get("credential"))
    if not participant:
        return room, None, _ack_error("Your room session is no longer valid. Rejoin using the room code.")
    if not participant.get("active", True) and not allow_inactive:
        return room, None, _ack_error("You left this auction. Continue from your dashboard to rejoin.")
    return room, participant, None


def _finish_player(room, forced=False):
    current = room["current_player"]
    if not current:
        return
    room["last_set"] = current["auction_set"]
    if room["leader_id"]:
        buyer = room["participants"][room["leader_id"]]
        overseas = _is_overseas(MODES[room["mode_id"]], current, buyer)
        buyer["purse"] = round(buyer["purse"] - room["current_bid"], 2)
        buyer["spent"] = round(buyer["spent"] + room["current_bid"], 2)
        buyer["squad"].append({
            "id": current["id"],
            "name": current["name"],
            "country": current["country"],
            "flag": current["flag"],
            "role": current["role"],
            "price": room["current_bid"],
            "overseas": overseas,
            "stats": current.get("stats", ""),
            "batting_position": current.get("batting_position", ""),
            "batting_style": current.get("batting_style", ""),
            "bowling_style": current.get("bowling_style", ""),
            "auction_set": current.get("auction_set", ""),
        })
        room["sold_ids"].add(current["id"])
        room["unsold_ids"] = [
            player_id for player_id in room["unsold_ids"]
            if player_id != current["id"]
        ]
        room["result"] = {
            "type": "sold",
            "player": current["name"],
            "team": buyer["team_name"],
            "price": room["current_bid"],
            "forced": forced,
        }
    else:
        if current["id"] not in room["unsold_ids"]:
            room["unsold_ids"].append(current["id"])
        room["result"] = {"type": "unsold", "player": current["name"], "forced": forced}
    room["status"] = "closed"
    room["deadline"] = None
    room["remaining_seconds"] = None
    room["current_player"] = None
    room["current_bid"] = None
    room["leader_id"] = None
    _set_sound(room, room["result"]["type"])
    _schedule_auto_advance(room)


def _start_timer(room):
    room["status"] = "live"
    room["deadline"] = time.time() + room["timer_seconds"]
    room["advance_deadline"] = None
    room["remaining_seconds"] = None
    room["paused_from"] = None
    room["turn_id"] += 1
    turn_id = room["turn_id"]
    code = room["code"]
    socketio.start_background_task(_timer_worker, code, turn_id)


def _schedule_auto_advance(room, delay_seconds=1):
    room["advance_deadline"] = time.time() + delay_seconds
    room["deadline"] = None
    room["remaining_seconds"] = None
    room["paused_from"] = None
    room["turn_id"] += 1
    socketio.start_background_task(
        _auto_advance_worker, room["code"], room["turn_id"]
    )


def _timer_worker(code, turn_id):
    while True:
        socketio.sleep(0.1)
        with _room_lock(code):
            room = _rooms.get(code)
            if not room or room["turn_id"] != turn_id or room["status"] != "live":
                return
            if (
                room["deadline"]
                and room["deadline"] + _BID_ARRIVAL_GRACE_SECONDS <= time.time()
            ):
                _finish_player(room)
                if not _broadcast(room):
                    return
                return


def _auto_advance_worker(code, turn_id):
    while True:
        socketio.sleep(0.1)
        with _room_lock(code):
            room = _rooms.get(code)
            if not room or room["turn_id"] != turn_id or room["status"] != "closed":
                return
            if room["advance_deadline"] and room["advance_deadline"] <= time.time():
                room["advance_deadline"] = None
                _advance(room)
                if not _broadcast(room):
                    return
                return


def _advance(room):
    if room["player_index"] + 1 < len(room["players"]):
        room["player_index"] += 1
        room["current_player"] = room["players"][room["player_index"]]
    elif room["unsold_ids"] and room["unsold_round_number"] < _MAX_UNSOLD_ROUNDS:
        room["status"] = "unsold_selection"
        room["current_player"] = None
        room["current_bid"] = None
        room["leader_id"] = None
        room["deadline"] = None
        room["advance_deadline"] = None
        room["remaining_seconds"] = None
        room["paused_from"] = None
        room["nominations"] = {
            participant_id: []
            for participant_id in room["participants"]
        }
        _record_activity(
            room,
            "system",
            "unsold_selection_opened",
            {"round": room["unsold_round_number"] + 1},
        )
        return False
    else:
        room["status"] = "finished"
        room["current_player"] = None
        room["deadline"] = None
        room["advance_deadline"] = None
        room["remaining_seconds"] = None
        room["paused_from"] = None
        _set_sound(room, "complete")
        _record_activity(room, "system", "auction_completed")
        _move_to_post_auction(room)
        return False
    room["current_bid"] = None
    room["leader_id"] = None
    room["result"] = None
    _start_timer(room)
    return True


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/google797dc38c171fe736.html")
def google_site_verification():
    return (
        "google-site-verification: google797dc38c171fe736.html",
        200,
        {"Content-Type": "text/plain; charset=utf-8"},
    )


@app.route("/sitemap.xml")
def sitemap():
    site_url = escape_xml(request.url_root)
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        f"<url><loc>{site_url}</loc></url>"
        "</urlset>",
        200,
        {"Content-Type": "application/xml; charset=utf-8"},
    )


@app.before_request
def ensure_archive_cleanup_worker():
    global _archive_cleanup_worker_running
    if app.config.get("TESTING"):
        return
    with _archive_cleanup_lock:
        if _archive_cleanup_worker_running:
            return
        _cleanup_expired_post_auctions()
        _archive_cleanup_worker_running = True
        socketio.start_background_task(_archive_cleanup_worker)


@app.route("/api/config")
def public_config():
    modes = []
    for mode in MODES.values():
        modes.append({
            "id": mode["id"],
            "name": mode["name"],
            "short_name": mode["short_name"],
            "description": mode["description"],
            "teams": mode["teams"],
            "purse": mode["purse"],
            "min_squad": mode["min_squad"],
            "max_squad": mode["max_squad"],
            "max_overseas": mode["max_overseas"],
            "player_count": len(mode["players"]),
        })
    return jsonify({"modes": modes})


@app.route("/api/catalog/<mode_id>")
def player_catalog(mode_id):
    mode = _mode(mode_id)
    if not mode:
        return jsonify({"error": "Auction category not found."}), 404
    players = [_public_player(player, "available") for player in mode["players"]]
    return jsonify({
        "mode_id": mode["id"],
        "mode_name": mode["name"],
        "player_count": len(players),
        "players": players,
    })


@app.route("/health")
def health():
    return jsonify({"ok": True})


@app.route("/api/rooms/<code>")
def room_lookup(code):
    code = code.strip().upper()
    with _room_lock(code):
        room = _room_for_code(code)
        if room and room["status"] == "finished":
            cutoff = datetime.now(timezone.utc) - timedelta(
                days=_POST_AUCTION_RETENTION_DAYS
            )
            if _remove_expired_archive(code, room, cutoff):
                room = None
        if not room:
            return jsonify({"error": "Room not found."}), 404
        mode = MODES[room["mode_id"]]
        selected = {
            participant["team_id"]
            for participant in room["participants"].values()
            if participant.get("active", True) and not participant.get("is_spectator", False)
        }
        return jsonify({
            "code": room["code"],
            "mode_id": room["mode_id"],
            "mode_name": mode["name"],
            "teams": [
                dict(team, taken=team["id"] in selected)
                for team in mode["teams"]
            ],
            "status": room["status"],
            "max_bid": room["max_bid"],
            "participants": sum(
                1 for participant in room["participants"].values()
                if participant.get("active", True) and not participant.get("is_spectator", False)
            ),
            "spectator_count": sum(
                1 for participant in room["participants"].values()
                if participant.get("active", True) and participant.get("is_spectator", False)
            ),
            "removed_participant_ids": room.get(
                "removed_participant_ids",
                [
                    participant["id"] for participant in room["participants"].values()
                    if participant.get("removed_by_host", False)
                ],
            ),
        })


@socketio.on("create_room")
@_persist_socket_event
def create_room(data):
    data = data or {}
    mode_id = str(data.get("mode_id", ""))
    name = str(data.get("name", "")).strip()
    timer_seconds = data.get("timer_seconds", 5)
    try:
        max_bid = float(data.get("max_bid", 25))
    except (TypeError, ValueError):
        return _ack_error("Choose a maximum bid of ₹25 crore or ₹30 crore.")
    if "join_as_spectator" in data:
        join_as_spectator = bool(data.get("join_as_spectator", False))
    else:
        host_participates = bool(data.get("host_participates", True))
        join_as_spectator = not host_participates
    host_participates = not join_as_spectator
    team = None if join_as_spectator else _team(mode_id, data.get("team_id"))
    if not _mode(mode_id):
        return _ack_error("Choose a valid auction format.")
    if not name or len(name) > 28:
        return _ack_error("Enter a name between 1 and 28 characters.")
    if not join_as_spectator and not team:
        return _ack_error("Choose a valid team.")
    if isinstance(timer_seconds, bool) or timer_seconds not in _ALLOWED_TIMERS:
        return _ack_error("Choose a timer of 2, 5, 8 or 10 seconds.")
    if max_bid not in _ALLOWED_MAX_BIDS:
        return _ack_error("Choose a maximum bid of ₹25 crore or ₹30 crore.")
    if any(player["base_price"] > max_bid for player in MODES[mode_id]["players"]):
        return _ack_error("The selected maximum bid is below a player’s base price.")
    with _rooms_lock:
        room = _make_room(mode_id, timer_seconds, host_participates, float(max_bid))
        participant, credential = _add_participant(
            room, name, team, request.sid, True, is_spectator=join_as_spectator
        )
        _rooms[room["code"]] = room
        socket_join_room(room["code"])
        return _ack_room(room, participant, credential)


@socketio.on("join_room")
@_persist_socket_event
def join_existing_room(data):
    data = data or {}
    code = str(data.get("code", "")).strip().upper()
    name = str(data.get("name", "")).strip()
    team_id = str(data.get("team_id", ""))
    participant_id = str(data.get("participant_id", ""))
    credential = str(data.get("credential", ""))
    is_spectator = bool(data.get("is_spectator", False))
    with _room_lock(code):
        room = _room_for_code(code)
        if room and room["status"] == "finished":
            cutoff = datetime.now(timezone.utc) - timedelta(
                days=_POST_AUCTION_RETENTION_DAYS
            )
            if _remove_expired_archive(code, room, cutoff):
                room = None
        if not room:
            return _ack_error("Room not found. Check the code and try again.")
        existing = _participant(room, participant_id, credential) if participant_id else None
        if existing:
            if existing.get("removed_by_host", False):
                return _ack_error("The host removed you from this auction.")
            if not existing.get("active", True):
                return _ack_error("Use Continue from your dashboard and choose an available team.")
            if existing["sid"]:
                leave_room(code, sid=existing["sid"])
            existing["sid"] = request.sid
            existing["online"] = True
            socket_join_room(code)
            _broadcast(room)
            return _ack_room(room, existing, credential)
        team = _team(room["mode_id"], team_id)
        if not name or len(name) > 28:
            return _ack_error("Enter a name between 1 and 28 characters.")
        if not is_spectator and not team:
            return _ack_error("Choose a valid team.")
        if room["status"] in {"finished"}:
            return _ack_error("This auction has already ended.")
        active_participants = [
            participant for participant in room["participants"].values()
            if participant.get("active", True) and not participant.get("is_spectator", False)
        ]
        if len(active_participants) >= len(MODES[room["mode_id"]]["teams"]) and not is_spectator:
            return _ack_error("This room is full (10 participants maximum).")
        if is_spectator:
            participant, credential = _add_participant(
                room, name, None, request.sid, False, is_spectator=True
            )
            socket_join_room(room["code"])
            _broadcast(room)
            return _ack_room(room, participant, credential)
        if any(p["team_id"] == team_id for p in active_participants):
            return _ack_error("That team has already been selected in this room.")
        participant, credential = _add_participant(room, name, team, request.sid)
        socket_join_room(code)
        _broadcast(room)
        return _ack_room(room, participant, credential)


@socketio.on("reconnect_room")
@_persist_socket_event
def reconnect_room(data):
    data = data or {}
    code = str(data.get("code", "")).strip().upper()
    with _room_lock(code):
        room, participant, error = _get_room_action(data, allow_inactive=True)
        if error:
            return error
        if participant.get("removed_by_host", False):
            return _ack_error("The host removed you from this auction.")
        if not participant.get("active", True):
            if room["status"] == "finished":
                return _ack_error("This auction has already ended.")
            if participant.get("is_spectator", False):
                if data.get("team_id"):
                    return _ack_error("Spectators cannot join a team.")
                participant["active"] = True
            else:
                team_id = str(data.get("team_id", ""))
                if not team_id:
                    return {
                        "ok": True,
                        "code": room["code"],
                        "needs_team": True,
                        "teams": _available_teams(room),
                        "state": _room_state(room, participant["id"]),
                    }
                team = _team(room["mode_id"], team_id)
                if not team:
                    return _ack_error("Choose a valid team.")
                if any(
                    other.get("active", True)
                    and not other.get("is_spectator", False)
                    and other["team_id"] == team_id
                    for other in room["participants"].values()
                    if other["id"] != participant["id"]
                ):
                    return _ack_error("That team has already been selected in this room.")
                participant.update({
                    "team_id": team["id"],
                    "team_name": team["name"],
                    "team_country": team["country"],
                    "is_spectator": False,
                    "can_bid": True,
                    "active": True,
                })
                if participant["id"] == room["host_id"]:
                    room["host_participates"] = True
        if participant["sid"]:
            leave_room(room["code"], sid=participant["sid"])
        participant["sid"] = request.sid
        participant["online"] = True
        socket_join_room(room["code"])
        _broadcast(room)
        return _ack_room(room, participant, str(data.get("credential", "")))


def _release_participant(room, participant):
    mode = MODES[room["mode_id"]]
    released_player_ids = [player["id"] for player in participant["squad"]]
    for player_id in released_player_ids:
        room["sold_ids"].discard(player_id)
        if player_id not in room["unsold_ids"]:
            room["unsold_ids"].append(player_id)

    participant["squad"] = []
    participant["purse"] = mode["purse"]
    participant["spent"] = 0.0
    participant["active"] = False
    participant["online"] = False
    participant["sid"] = None
    participant["team_id"] = None
    participant["team_name"] = ""
    participant["team_country"] = ""
    room["nominations"][participant["id"]] = []

    if room["leader_id"] == participant["id"] and room["status"] == "live":
        room["leader_id"] = None
        room["current_bid"] = None
        room["deadline"] = time.time() + room["timer_seconds"]
        room["turn_id"] += 1
        socketio.start_background_task(
            _timer_worker, room["code"], room["turn_id"]
        )
    elif (
        room["leader_id"] == participant["id"]
        and room["status"] == "paused"
        and room["paused_from"] == "live"
    ):
        room["leader_id"] = None
        room["current_bid"] = None
        room["remaining_seconds"] = room["timer_seconds"]
        room["turn_id"] += 1

    return released_player_ids


@socketio.on("leave_room")
@_persist_socket_event
def leave_room_event(data):
    data = data or {}
    code = str(data.get("code", "")).strip().upper()
    with _room_lock(code):
        room, participant, error = _get_room_action(data)
        if error:
            return error
        if not participant.get("active", True):
            return _ack_error("You have already left this auction.")

        if room["status"] == "finished":
            participant["online"] = False
            participant["sid"] = None
            leave_room(room["code"], sid=request.sid)
            _broadcast(room)
            return {"ok": True, "code": room["code"]}

        released_player_ids = _release_participant(room, participant)
        _record_activity(
            room,
            participant["name"],
            "participant_left",
            {"released_players": len(released_player_ids)},
        )
        leave_room(room["code"], sid=request.sid)
        _broadcast(room)
        return {"ok": True, "code": room["code"]}


def _trade_player_snapshot(player):
    return {
        "id": player["id"],
        "name": player["name"],
        "country": player["country"],
        "flag": player["flag"],
        "role": player["role"],
        "overseas": bool(player["overseas"]),
        "stats": player.get("stats", ""),
        "batting_position": player.get("batting_position", ""),
        "batting_style": player.get("batting_style", ""),
        "bowling_style": player.get("bowling_style", ""),
        "auction_set": player.get("auction_set", ""),
    }


def _evaluate_trade(room, requester, target, offered_ids, requested_ids):
    if not requester or not target:
        return None, "One of the teams is no longer available."
    if requester["id"] == target["id"]:
        return None, "Choose another team's squad."
    if not isinstance(offered_ids, list) or not isinstance(requested_ids, list):
        return None, "Select players to offer and request."
    if not offered_ids and not requested_ids:
        return None, "A trade must include at least one player."
    if not all(isinstance(player_id, str) for player_id in offered_ids + requested_ids):
        return None, "Select valid players for the trade."
    if len(set(offered_ids)) != len(offered_ids) or len(set(requested_ids)) != len(requested_ids):
        return None, "A player can only appear once in a trade."

    requester_squad = requester["squad"]
    target_squad = target["squad"]
    offered = {player["id"]: player for player in requester_squad}
    requested = {player["id"]: player for player in target_squad}
    if any(player_id not in offered for player_id in offered_ids):
        return None, "Every offered player must belong to your team."
    if any(player_id not in requested for player_id in requested_ids):
        return None, "Every requested player must belong to the selected team."

    new_requester = [
        dict(player) for player in requester_squad
        if player["id"] not in offered_ids
    ]
    new_target = [
        dict(player) for player in target_squad
        if player["id"] not in requested_ids
    ]
    mode = MODES[room["mode_id"]]
    for player_id in requested_ids:
        incoming = dict(requested[player_id])
        incoming["overseas"] = _is_overseas(mode, incoming, requester)
        new_requester.append(incoming)
    for player_id in offered_ids:
        incoming = dict(offered[player_id])
        incoming["overseas"] = _is_overseas(mode, incoming, target)
        new_target.append(incoming)

    for team, squad in ((requester, new_requester), (target, new_target)):
        if len(squad) < mode.get("min_squad", 18):
            return None, f"{team['team_name']} would have fewer than 18 players."
        if len(squad) > mode["max_squad"]:
            return None, f"{team['team_name']} would exceed the 25-player squad limit."
        overseas_count = sum(1 for player in squad if player["overseas"])
        if overseas_count > mode["max_overseas"]:
            return None, f"{team['team_name']} would exceed the overseas-player limit."

    return {
        "requester_squad": new_requester,
        "target_squad": new_target,
    }, None


def _close_trade_window(room, actor):
    room["trade_status"] = "closed"
    for proposal in room["trade_proposals"]:
        if proposal["status"] in {"host_review", "pending_response"}:
            proposal["status"] = "expired"
            proposal["reason"] = "The trade window closed before this proposal was resolved."
            proposal["updated_at"] = datetime.now(timezone.utc).isoformat()
            _record_trade_history(room, proposal, "expired", proposal["reason"])
    _record_activity(room, actor, "trade_window_closed")


@socketio.on("room_action")
@_persist_socket_event
def room_action(data):
    data = data or {}
    action = str(data.get("action", ""))
    code = str(data.get("code", "")).strip().upper()
    with _room_lock(code):
        room, participant, error = _get_room_action(data)
        if error:
            return error
        host_only = {
            "start", "pause", "end", "start_unsold_round",
            "start_trade", "close_trade", "skip_trade", "set_timer", "remove_team",
        }
        if action in host_only and not _is_host(room, participant):
            return _ack_error("Only the auction host can do that.")
        if action == "set_timer":
            timer_seconds = data.get("timer_seconds")
            if isinstance(timer_seconds, bool) or timer_seconds not in _ALLOWED_TIMERS:
                return _ack_error("Choose a timer of 2, 5, 8 or 10 seconds.")
            if room["status"] not in {"live", "closed", "paused", "unsold_selection"}:
                return _ack_error("The bidding timer can only be changed during an active auction.")
            room["timer_seconds"] = timer_seconds
            if room["status"] == "live":
                room["deadline"] = time.time() + timer_seconds
                room["turn_id"] += 1
                socketio.start_background_task(
                    _timer_worker, room["code"], room["turn_id"]
                )
            elif room["status"] == "paused" and room["paused_from"] == "live":
                room["remaining_seconds"] = float(timer_seconds)
            _record_activity(
                room, participant["name"], "bidding_timer_changed",
                {"timer_seconds": timer_seconds},
            )
        elif action == "start":
            if room["status"] != "waiting":
                return _ack_error("The auction has already started.")
            _advance(room)
            _record_activity(room, participant["name"], "auction_started")
        elif action == "pause":
            if room["status"] == "paused":
                remaining = room["remaining_seconds"]
                paused_from = room["paused_from"]
                room["remaining_seconds"] = None
                room["paused_from"] = None
                room["turn_id"] += 1
                if paused_from == "live":
                    room["status"] = "live"
                    room["deadline"] = time.time() + remaining
                    socketio.start_background_task(
                        _timer_worker, room["code"], room["turn_id"]
                    )
                elif paused_from == "closed":
                    room["status"] = "closed"
                    room["advance_deadline"] = time.time() + remaining
                    socketio.start_background_task(
                        _auto_advance_worker, room["code"], room["turn_id"]
                    )
                else:
                    return _ack_error("This auction cannot be resumed from its current state.")
                _record_activity(room, participant["name"], "auction_resumed")
            elif room["status"] == "live":
                room["remaining_seconds"] = max(0, room["deadline"] - time.time())
                room["deadline"] = None
                room["status"] = "paused"
                room["paused_from"] = "live"
                room["turn_id"] += 1
                _record_activity(room, participant["name"], "auction_paused")
            elif room["status"] == "closed" and room["advance_deadline"]:
                room["remaining_seconds"] = max(
                    0, room["advance_deadline"] - time.time()
                )
                room["advance_deadline"] = None
                room["status"] = "paused"
                room["paused_from"] = "closed"
                room["turn_id"] += 1
                _record_activity(room, participant["name"], "auction_paused")
            else:
                return _ack_error("There is no active auction timer to pause.")
        elif action == "end":
            if room["status"] == "finished":
                return _ack_error("The auction has already ended.")
            if room["current_player"]:
                if room["leader_id"]:
                    _finish_player(room, forced=True)
                elif room["current_player"]["id"] not in room["unsold_ids"]:
                    room["unsold_ids"].append(room["current_player"]["id"])
                    room["result"] = {
                        "type": "unsold",
                        "player": room["current_player"]["name"],
                        "forced": True,
                    }
            room["status"] = "finished"
            room["current_player"] = None
            room["deadline"] = None
            room["advance_deadline"] = None
            room["remaining_seconds"] = None
            room["paused_from"] = None
            room["current_bid"] = None
            room["leader_id"] = None
            room["turn_id"] += 1
            _set_sound(room, "complete")
            _record_activity(room, participant["name"], "auction_ended")
            _move_to_post_auction(room)
        elif action == "set_timer":
            try:
                timer_seconds = int(data.get("timer_seconds"))
            except (TypeError, ValueError):
                timer_seconds = None
            if timer_seconds not in _ALLOWED_TIMERS or isinstance(
                data.get("timer_seconds"), bool
            ):
                return _ack_error("Choose a timer of 2, 5, 8 or 10 seconds.")
            if room["status"] not in {"live", "paused"} or not room["current_player"]:
                return _ack_error("The bid timer can only be changed during an active player.")
            if room["status"] == "paused" and room["paused_from"] != "live":
                return _ack_error("The bid timer cannot be changed during an intermission.")
            room["timer_seconds"] = timer_seconds
            room["turn_id"] += 1
            if room["status"] == "live":
                room["deadline"] = time.time() + timer_seconds
                socketio.start_background_task(
                    _timer_worker, room["code"], room["turn_id"]
                )
            else:
                room["remaining_seconds"] = timer_seconds
            _record_activity(
                room, participant["name"], "bid_timer_changed",
                {"timer_seconds": timer_seconds},
            )
        elif action == "remove_team":
            target_id = str(data.get("target_id", ""))
            target = room["participants"].get(target_id)
            if room["status"] == "finished":
                return _ack_error("A team cannot be removed after the auction has ended.")
            if not target or not target.get("active", True) or not target.get("can_bid"):
                return _ack_error("Choose a team that is currently playing.")
            if target["id"] == participant["id"] or target["id"] == room["host_id"]:
                return _ack_error("The host cannot remove themselves.")

            target_sid = target.get("sid")
            target_team_id = target.get("team_id")
            target_team_name = target.get("team_name")
            released_player_ids = _release_participant(room, target)
            target["removed_by_host"] = True
            if target_sid:
                socketio.emit(
                    "removed_from_room",
                    {"code": room["code"], "participant_id": target["id"]},
                    to=target_sid,
                )
                leave_room(room["code"], sid=target_sid)
            _record_activity(
                room,
                participant["name"],
                "participant_removed",
                {
                    "participant_id": target["id"],
                    "team_id": target_team_id,
                    "team_name": target_team_name,
                    "released_players": len(released_player_ids),
                },
            )
        elif action == "start_unsold_round":
            if room["status"] != "unsold_selection":
                return _ack_error("The unsold-player selection phase is not open.")
            if room["unsold_round_number"] >= _MAX_UNSOLD_ROUNDS:
                return _ack_error("No more unsold rounds are available.")
            selected_ids = {
                player_id
                for player_ids in room["nominations"].values()
                for player_id in player_ids
            }
            selected_ids.intersection_update(room["unsold_ids"])
            if not selected_ids:
                return _ack_error("Teams have not selected any unsold players.")
            room["players"] = _ordered_players(
                room["mode_id"], selected_ids, room["set_order"]
            )
            room["unsold_ids"] = [
                player_id for player_id in room["unsold_ids"]
                if player_id not in selected_ids
            ]
            room["player_index"] = -1
            room["unsold_round_number"] += 1
            room["round"] = f"unsold_{room['unsold_round_number']}"
            room["result"] = None
            _record_activity(
                room,
                participant["name"],
                "unsold_round_started",
                {"round": room["unsold_round_number"], "player_count": len(selected_ids)},
            )
            _advance(room)
        elif action == "start_trade":
            if room["status"] != "finished":
                return _ack_error("Trading starts after the auction is complete.")
            if room["trade_status"] != "waiting":
                return _ack_error("The trade window has already been opened or closed.")
            room["trade_status"] = "open"
            _record_activity(room, participant["name"], "trade_window_opened")
        elif action == "close_trade":
            if room["trade_status"] != "open":
                return _ack_error("The trade window is not open.")
            _close_trade_window(room, participant["name"])
        elif action == "skip_trade":
            if room["status"] != "finished":
                return _ack_error("Trading can only be skipped after the auction ends.")
            if room["trade_status"] != "waiting":
                return _ack_error("The trade phase has already started or closed.")
            room["trade_status"] = "closed"
            _record_activity(room, participant["name"], "trade_phase_skipped")
        else:
            return _ack_error("Unknown auction control.")
        _broadcast(room)
        return {"ok": True}


@socketio.on("send_chat_message")
@_persist_socket_event
def send_chat_message(data):
    data = data or {}
    code = str(data.get("code", "")).strip().upper()
    with _room_lock(code):
        room, participant, error = _get_room_action(data)
        if error:
            return error
        message = str(data.get("message", "")).strip()
        if not message:
            return _ack_error("Enter a message.")
        message = message[:160]
        chat_messages = room.setdefault("chat_messages", [])
        chat_messages.append({
            "id": secrets.token_hex(8),
            "participant_id": participant["id"],
            "name": participant["name"],
            "team_name": participant["team_name"] or "Spectator",
            "message": message,
        })
        if len(chat_messages) > 50:
            del chat_messages[:-50]
        _broadcast(room)
        return {"ok": True}


@socketio.on("place_bid")
@_persist_socket_event
def place_bid(data):
    data = data or {}
    code = str(data.get("code", "")).strip().upper()
    with _room_lock(code):
        room, participant, error = _get_room_action(data)
        if error:
            return error
        if room["status"] != "live" or not room["current_player"]:
            return _ack_error("Bidding is not open.")
        request_player_id = data.get("player_id")
        if (
            request_player_id is not None
            and request_player_id != room["current_player"]["id"]
        ):
            return _ack_error("This bid arrived after the player changed.")
        if (
            room["deadline"]
            and room["deadline"] + _BID_ARRIVAL_GRACE_SECONDS <= time.time()
        ):
            _finish_player(room)
            _broadcast(room)
            return _ack_error("Bidding time expired.")
        if not participant["can_bid"]:
            return _ack_error("The host is observing and cannot bid in this room.")
        if room["leader_id"] == participant["id"]:
            return _ack_error("Your team already leads this bid.")
        mode = MODES[room["mode_id"]]
        player = room["current_player"]
        if len(participant["squad"]) >= mode["max_squad"]:
            return _ack_error("Your squad is full.")
        overseas_count = sum(1 for item in participant["squad"] if item["overseas"])
        overseas = _is_overseas(mode, player, participant)
        if overseas and overseas_count >= mode["max_overseas"]:
            return _ack_error("Your team has reached its overseas-player limit.")
        requested_bid = data.get("bid_amount")
        if requested_bid is None:
            bid = (
                player["base_price"]
                if room["current_bid"] is None
                else round(room["current_bid"] + _next_increment(room["current_bid"]), 2)
            )
            if room["current_bid"] is not None and bid > room["max_bid"]:
                bid = room["max_bid"]
        else:
            try:
                if isinstance(requested_bid, bool):
                    raise ValueError
                bid = float(requested_bid)
            except (TypeError, ValueError):
                return _ack_error("Choose a valid direct bid amount.")
            if not math.isfinite(bid):
                return _ack_error(
                    "Choose a direct bid in ₹5 crore increments, below the room maximum."
                )
            if bid >= room["max_bid"]:
                return _ack_error(
                    "Choose a direct bid in ₹5 crore increments, below the room maximum."
                )
            bid_cents = round(bid * 100)
            if (
                abs(bid * 100 - bid_cents) > 0.000001
                or bid_cents % 500 != 0
            ):
                return _ack_error(
                    "Choose a direct bid in ₹5 crore increments, below the room maximum."
                )
            minimum_bid = (
                player["base_price"]
                if room["current_bid"] is None
                else room["current_bid"]
            )
            if bid <= minimum_bid:
                return _ack_error("A direct bid must exceed the base price or current bid.")
        if bid > room["max_bid"]:
            return _ack_error("This player’s base price exceeds the room’s maximum bid.")
        if bid > participant["purse"] + 0.00001:
            return _ack_error("Your remaining purse is too low for this bid.")
        room["current_bid"] = bid
        room["leader_id"] = participant["id"]
        _set_sound(room, "bid")
        _record_activity(
            room, participant["name"], "bid_placed",
            {"player_id": player["id"], "bid": bid},
        )
        if bid >= room["max_bid"]:
            _broadcast(room)
            _finish_player(room)
            _broadcast(room)
            return {"ok": True, "bid": bid}
        _persistence_context.bid_update_rooms.add(room["code"])
        room["deadline"] = time.time() + room["timer_seconds"]
        room["turn_id"] += 1
        socketio.start_background_task(_timer_worker, room["code"], room["turn_id"])
        _broadcast(room)
        return {"ok": True, "bid": bid}


@socketio.on("nominate_unsold")
@_persist_socket_event
def nominate_unsold(data):
    data = data or {}
    code = str(data.get("code", "")).strip().upper()
    with _room_lock(code):
        room, participant, error = _get_room_action(data)
        if error:
            return error
        player_id = str(data.get("player_id", ""))
        selected = data.get("selected")
        if room["status"] != "unsold_selection":
            return _ack_error("Unsold players can only be selected during the selection phase.")
        if not participant["can_bid"]:
            return _ack_error("Only a team owner can nominate unsold players.")
        if player_id not in room["unsold_ids"] or player_id in room["removed_ids"]:
            return _ack_error("That player is not available in the unsold list.")
        nominations = room["nominations"].setdefault(participant["id"], [])
        if selected is True and player_id not in nominations:
            nominations.append(player_id)
        elif selected is False and player_id in nominations:
            nominations.remove(player_id)
        else:
            return {"ok": True}
        _record_activity(
            room, participant["name"], "unsold_player_nominated",
            {"player_id": player_id, "selected": selected},
        )
        _broadcast(room)
        return {"ok": True}


@socketio.on("propose_trade")
@_persist_socket_event
def propose_trade(data):
    data = data or {}
    code = str(data.get("code", "")).strip().upper()
    with _room_lock(code):
        room, requester, error = _get_room_action(data)
        if error:
            return error
        if room["trade_status"] != "open":
            return _ack_error("The trade window is not open.")
        if not requester["can_bid"]:
            return _ack_error("Only a team owner can propose trades.")
        target = room["participants"].get(str(data.get("target_id", "")))
        if not target or not target.get("can_bid"):
            return _ack_error("Choose a valid team to trade with.")
        offered_ids = data.get("offered_ids")
        requested_ids = data.get("requested_ids")
        outcome, validation_error = _evaluate_trade(
            room, requester, target, offered_ids, requested_ids
        )
        if validation_error:
            _record_activity(
                room, requester["name"], "trade_proposal_invalid",
                {"target_team": target["team_id"], "reason": validation_error},
            )
            _broadcast(room)
            return _ack_error(f"TRADE INVALID: {validation_error}")

        requester_players = {
            player["id"]: player for player in requester["squad"]
        }
        target_players = {player["id"]: player for player in target["squad"]}
        room["trade_id_counter"] += 1
        proposal = {
            "id": str(room["trade_id_counter"]),
            "requester_id": requester["id"],
            "requester_team_id": requester["team_id"],
            "requester_team_name": requester["team_name"],
            "target_id": target["id"],
            "target_team_id": target["team_id"],
            "target_team_name": target["team_name"],
            "offered": [
                _trade_player_snapshot(requester_players[player_id])
                for player_id in offered_ids
            ],
            "requested": [
                _trade_player_snapshot(target_players[player_id])
                for player_id in requested_ids
            ],
            "status": "pending_response",
            "reason": None,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        room["trade_proposals"].append(proposal)
        _record_activity(
            room, requester["name"], "trade_proposed",
            {"proposal_id": proposal["id"], "target_team": target["team_id"]},
        )
        _broadcast(room)
        return {"ok": True, "proposal_id": proposal["id"], "status": proposal["status"]}


def _record_trade_history(room, proposal, result, reason=None):
    if result != "accepted":
        return
    room["trade_history"].append({
        "proposal_id": proposal["id"],
        "requester_team_id": proposal["requester_team_id"],
        "requester_team_name": proposal["requester_team_name"],
        "target_team_id": proposal["target_team_id"],
        "target_team_name": proposal["target_team_name"],
        "offered": proposal["offered"],
        "requested": proposal["requested"],
        "result": result,
        "reason": reason,
        "created_at": proposal["created_at"],
        "completed_at": datetime.now(timezone.utc).isoformat(),
    })


@socketio.on("respond_trade")
@_persist_socket_event
def respond_trade(data):
    data = data or {}
    code = str(data.get("code", "")).strip().upper()
    with _room_lock(code):
        room, participant, error = _get_room_action(data)
        if error:
            return error
        if room["trade_status"] != "open":
            return _ack_error("The trade window is closed.")
        proposal = next(
            (item for item in room["trade_proposals"] if item["id"] == str(data.get("proposal_id"))),
            None,
        )
        if not proposal or proposal["target_id"] != participant["id"]:
            return _ack_error("That proposal was not sent to your team.")
        if proposal["status"] != "pending_response":
            return _ack_error("That proposal is no longer awaiting your response.")
        if not participant["can_bid"]:
            return _ack_error("Only a team owner can respond to trades.")
        decision = data.get("decision")
        if decision == "reject":
            reason = str(data.get("reason", "")).strip()[:240]
            proposal["status"] = "rejected"
            proposal["reason"] = reason or "Rejected by the receiving team."
            proposal["updated_at"] = datetime.now(timezone.utc).isoformat()
            _record_trade_history(room, proposal, "rejected", proposal["reason"])
            _record_activity(
                room, participant["name"], "trade_rejected",
                {"proposal_id": proposal["id"], "reason": proposal["reason"]},
            )
            _broadcast(room)
            return {"ok": True}
        if decision != "accept":
            return _ack_error("Choose accept or reject.")
        requester = room["participants"].get(proposal["requester_id"])
        target = room["participants"].get(proposal["target_id"])
        outcome, validation_error = _evaluate_trade(
            room,
            requester,
            target,
            [player["id"] for player in proposal["offered"]],
            [player["id"] for player in proposal["requested"]],
        )
        if validation_error:
            proposal["status"] = "invalid"
            proposal["reason"] = validation_error
            proposal["updated_at"] = datetime.now(timezone.utc).isoformat()
            _record_activity(
                room, "system", "trade_invalidated",
                {"proposal_id": proposal["id"], "reason": validation_error},
            )
            _broadcast(room)
            return _ack_error(f"TRADE INVALID: {validation_error}")
        requester["squad"] = outcome["requester_squad"]
        target["squad"] = outcome["target_squad"]
        proposal["status"] = "accepted"
        proposal["updated_at"] = datetime.now(timezone.utc).isoformat()
        _record_trade_history(room, proposal, "accepted")
        _record_activity(
            room, participant["name"], "trade_accepted",
            {"proposal_id": proposal["id"]},
        )
        _broadcast(room)
        return {"ok": True}


def _validate_lineup(room, participant, xi_ids, impact_player_id, submit):
    is_ipl = MODES[room["mode_id"]]["domestic_rule"] == "India"
    if not isinstance(xi_ids, list) or not all(isinstance(player_id, str) for player_id in xi_ids):
        return None, "Select valid players for your XI."
    if len(xi_ids) > 11:
        return None, "Your XI can contain no more than 11 players."
    if len(set(xi_ids)) != len(xi_ids):
        return None, "A player can only appear once in your XI."
    if not is_ipl and impact_player_id is not None:
        return None, "Impact players are not used in international formats."
    if impact_player_id is not None and not isinstance(impact_player_id, str):
        return None, "Select a valid impact player."

    squad = {player["id"]: player for player in participant["squad"]}
    if any(player_id not in squad for player_id in xi_ids):
        return None, "Every XI player must belong to your current squad."
    if impact_player_id and impact_player_id not in squad:
        return None, "The impact player must belong to your current squad."
    if impact_player_id and impact_player_id in xi_ids:
        return None, "The impact player must be different from your XI."
    if submit:
        if len(xi_ids) != 11:
            return None, "Select exactly 11 players before submitting your lineup."
        if is_ipl and not impact_player_id:
            return None, "Select one impact player before submitting your lineup."
        if is_ipl:
            overseas_count = sum(1 for player_id in xi_ids if squad[player_id]["overseas"])
            if overseas_count > 5:
                return None, "An IPL XI can have no more than five overseas players."
    return {"xi_ids": list(xi_ids), "impact_player_id": impact_player_id}, None


@socketio.on("save_lineup")
@_persist_socket_event
def save_lineup(data):
    data = data or {}
    code = str(data.get("code", "")).strip().upper()
    with _room_lock(code):
        room, participant, error = _get_room_action(data)
        if error:
            return error
        if room["status"] != "finished":
            return _ack_error("Lineups are available after the auction ends.")
        if room["trade_status"] != "closed":
            return _ack_error("Close or skip the trade phase before creating lineups.")
        if not participant["can_bid"]:
            return _ack_error("Only a playing team can create a lineup.")
        if (participant.get("lineup") or {}).get("submitted"):
            return _ack_error("Your submitted lineup is locked.")

        impact_player_id = data.get("impact_player_id")
        if impact_player_id == "":
            impact_player_id = None
        submit = data.get("submit") is True
        lineup, validation_error = _validate_lineup(
            room,
            participant,
            data.get("xi_ids"),
            impact_player_id,
            submit,
        )
        if validation_error:
            return _ack_error(validation_error)

        participant["lineup"] = {
            **lineup,
            "submitted": submit,
            "submitted_at": (
                datetime.now(timezone.utc).isoformat() if submit else None
            ),
        }
        _record_activity(
            room,
            participant["name"],
            "lineup_submitted" if submit else "lineup_updated",
            {"xi_count": len(lineup["xi_ids"])},
        )
        _broadcast(room)
        return {"ok": True}


@socketio.on("disconnect")
@_persist_socket_event
def disconnect(data=None):
    with _rooms_lock:
        codes = list(_rooms) + list(_post_auctions)
    for code in codes:
        with _room_lock(code):
            room = _room_for_code(code)
            if not room:
                continue
            for participant in room["participants"].values():
                if participant["sid"] == request.sid:
                    participant["online"] = False
                    participant["sid"] = None
                    _broadcast(room)


def _restore_persisted_rooms():
    _cleanup_expired_post_auctions()
    restored_rooms = load_rooms()
    archived_rooms = load_post_auctions()
    restored_rooms.update(archived_rooms)
    migrated_archives = []
    with _rooms_lock:
        for code, room in restored_rooms.items():
            room["sold_ids"] = set(room.get("sold_ids", []))
            room["removed_ids"] = set(room.get("removed_ids", []))
            mode_players = {
                player["id"]: player
                for player in MODES[room["mode_id"]]["players"]
            }
            player_ids = [
                player["id"] if isinstance(player, dict) else player
                for player in room["players"]
            ]
            room["players"] = [mode_players[player_id] for player_id in player_ids]
            saved_auction_player_ids = room.pop("auction_player_ids", None)
            auction_order_version = room.pop("auction_order_version", 1)
            room.pop("auction_players", None)
            if room["status"] == "finished":
                auction_player_ids = []
            elif auction_order_version >= 2 and saved_auction_player_ids is not None:
                auction_player_ids = saved_auction_player_ids
            else:
                # Older rooms used the same (shuffled) list for bidding and
                # display. Restore the side list from catalog order instead.
                auction_player_ids = [
                    player["id"]
                    for player in _catalog_ordered_players(
                        room["mode_id"], room["set_order"]
                    )
                ]
            room["auction_order_version"] = 2
            room["auction_players"] = [
                mode_players[player_id]
                for player_id in auction_player_ids
                if player_id in mode_players
            ]
            current_player_id = room["current_player"]
            if isinstance(current_player_id, dict):
                current_player_id = current_player_id["id"]
            room["current_player"] = (
                mode_players[current_player_id] if current_player_id else None
            )
            for participant in room["participants"].values():
                participant.setdefault("active", True)
                participant.setdefault("lineup", {
                    "xi_ids": [],
                    "impact_player_id": None,
                    "submitted": False,
                    "submitted_at": None,
                })
                participant["credential"] = participant.pop("credential_hash")
                participant["_credential_hashed"] = True
                participant["sid"] = None
                participant["online"] = False
            for proposal in room.get("trade_proposals", []):
                if proposal.get("status") == "host_review":
                    proposal["status"] = "pending_response"
                    proposal.pop("financial_flags", None)
                    proposal.pop("host_approved", None)
                    proposal.pop("approved_financial_flags", None)
            if room["status"] == "finished":
                _move_to_post_auction(room)
                if code in restored_rooms and code not in archived_rooms:
                    migrated_archives.append((code, _serialized_room(room)))
                _post_auctions[code] = room
            else:
                _rooms[code] = room
            _durable_rooms[code] = copy.deepcopy(room)

        if migrated_archives:
            archive_rooms(migrated_archives)

        for room in _rooms.values():
            if room["status"] == "live" and room["deadline"]:
                socketio.start_background_task(
                    _timer_worker, room["code"], room["turn_id"]
                )
            elif room["status"] == "closed" and room["advance_deadline"]:
                socketio.start_background_task(
                    _auto_advance_worker, room["code"], room["turn_id"]
                )


_restore_persisted_rooms()


if __name__ == "__main__":
    socketio.run(
        app,
        host="0.0.0.0",
        port=int(os.environ.get("PORT", "3000")),
        allow_unsafe_werkzeug=True,
    )
