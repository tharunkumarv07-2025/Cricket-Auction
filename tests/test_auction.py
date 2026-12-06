import os
import time
import unittest
from unittest.mock import patch

os.environ["DATABASE_URL"] = "sqlite://"
os.environ.pop("AUCTION_ENV", None)

import server
from sqlalchemy.exc import OperationalError


class AuctionRoomTests(unittest.TestCase):
    def setUp(self):
        server.app.config["TESTING"] = True
        server.clear_rooms()
        with server._rooms_lock:
            server._rooms.clear()
            server._post_auctions.clear()
            server._durable_rooms.clear()
        with server._persistence_queue_lock:
            server._pending_persistence.clear()
            server._persistence_error_rooms.clear()
            server._persistence_worker_running = False
        self.flask_client = server.app.test_client()
        self.host = server.socketio.test_client(
            server.app, flask_test_client=self.flask_client
        )

    def tearDown(self):
        self.host.disconnect()
        server.clear_rooms()
        with server._rooms_lock:
            server._rooms.clear()
            server._post_auctions.clear()
            server._durable_rooms.clear()
        with server._persistence_queue_lock:
            server._pending_persistence.clear()
            server._persistence_error_rooms.clear()
            server._persistence_worker_running = False

    def create_room(
        self, host_participates=True, max_bid=25, mode_id="ipl_current", team_id=None
    ):
        team_id = team_id or ("CSK" if mode_id.startswith("ipl") else "IND")
        return self.host.emit("create_room", {
            "mode_id": mode_id,
            "name": "Host",
            "team_id": team_id,
            "timer_seconds": 10,
            "max_bid": max_bid,
            "host_participates": host_participates,
        }, callback=True)

    def test_room_state_is_persisted_and_restored_offline(self):
        created = self.create_room()
        with patch.object(server.socketio, "start_background_task"):
            started = self.host.emit("room_action", {
                "code": created["code"],
                "participant_id": created["participant_id"],
                "credential": created["credential"],
                "action": "start",
            }, callback=True)
        self.assertTrue(started["ok"])

        room_before_restore = server._rooms[created["code"]]
        expected_auction_order = [player["id"] for player in room_before_restore["auction_players"]]
        expected_bidding_order = [player["id"] for player in room_before_restore["players"]]
        saved = server.load_rooms()[created["code"]]
        self.assertEqual(saved["status"], "live")
        self.assertIsInstance(saved["current_player"], str)
        self.assertNotIn("auction_players", saved)
        self.assertEqual(saved["auction_player_ids"], expected_auction_order)
        self.assertEqual(saved["auction_order_version"], 2)
        self.assertEqual(saved["players"], expected_bidding_order)
        self.assertTrue(all(isinstance(player_id, str) for player_id in saved["players"]))
        self.assertEqual(saved["host_id"], created["participant_id"])
        self.assertFalse(
            saved["participants"][created["participant_id"]]["online"]
        )
        self.assertIsNone(
            saved["participants"][created["participant_id"]]["sid"]
        )
        self.assertNotIn(
            "credential",
            saved["participants"][created["participant_id"]],
        )

        with server._rooms_lock:
            server._rooms.clear()
            server._durable_rooms.clear()
        with patch.object(server.socketio, "start_background_task"):
            server._restore_persisted_rooms()

        restored = server._rooms[created["code"]]
        self.assertEqual(restored["status"], "live")
        self.assertIsInstance(restored["sold_ids"], set)
        self.assertIsInstance(restored["current_player"], dict)
        self.assertEqual(
            len(restored["auction_players"]),
            len(server.MODES["ipl_current"]["players"]),
        )
        self.assertEqual(
            [player["id"] for player in restored["auction_players"]],
            expected_auction_order,
        )
        self.assertEqual(
            [player["id"] for player in restored["players"]],
            expected_bidding_order,
        )
        restored_state = server._room_state(restored, created["participant_id"])
        side_list_order = [
            player["id"]
            for auction_set in restored_state["player_sets"]
            for player in auction_set["players"]
        ]
        self.assertEqual(side_list_order, expected_auction_order)
        participant = restored["participants"][created["participant_id"]]
        self.assertFalse(participant["online"])
        self.assertIsNone(participant["sid"])
        self.assertIs(
            server._participant(
                restored, created["participant_id"], created["credential"]
            ),
            participant,
        )

        reconnected = self.host.emit("reconnect_room", {
            "code": created["code"],
            "participant_id": created["participant_id"],
            "credential": created["credential"],
        }, callback=True)
        self.assertTrue(reconnected["ok"])
        self.assertEqual(reconnected["credential"], created["credential"])

    def test_room_updates_are_queued_without_waiting_for_database(self):
        events = []

        def capture_emit(event, *args, **kwargs):
            events.append(event)

        def capture_save(room_states):
            events.append("database_write")

        server.app.config["TESTING"] = False
        try:
            with patch.object(server.socketio, "emit", side_effect=capture_emit):
                with patch.object(server.socketio, "start_background_task"):
                    with patch("server.save_rooms", side_effect=capture_save) as save:
                        result = self.create_room()
                        self.assertTrue(result["ok"])
                        self.assertIn("room_state", events)
                        save.assert_not_called()
                        self.assertIn(result["code"], server._pending_persistence)

                    with patch("server.save_rooms", side_effect=capture_save) as save:
                        server._persistence_worker()
                        save.assert_called_once()
        finally:
            server.app.config["TESTING"] = True

        self.assertLess(events.index("room_state"), events.index("database_write"))

    def test_room_restore_accepts_legacy_player_object_snapshots(self):
        created = self.create_room()
        with patch.object(server.socketio, "start_background_task"):
            started = self.host.emit("room_action", {
                "code": created["code"],
                "participant_id": created["participant_id"],
                "credential": created["credential"],
                "action": "start",
            }, callback=True)
        self.assertTrue(started["ok"])

        with server._rooms_lock:
            room = server._rooms[created["code"]]
            legacy_state = server._serialized_room(room)
            mode_players = {
                player["id"]: player
                for player in server.MODES[room["mode_id"]]["players"]
            }
            legacy_state["players"] = [
                dict(mode_players[player_id])
                for player_id in legacy_state["players"]
            ]
            legacy_state["auction_players"] = [
                dict(player) for player in server.MODES[room["mode_id"]]["players"]
            ]
            legacy_state["current_player"] = dict(room["current_player"])
            server._rooms.clear()
            server._durable_rooms.clear()

        with patch("server.load_rooms", return_value={created["code"]: legacy_state}):
            with patch.object(server.socketio, "start_background_task"):
                server._restore_persisted_rooms()

        restored = server._rooms[created["code"]]
        self.assertEqual(
            restored["players"][0]["id"],
            legacy_state["players"][0]["id"],
        )
        self.assertEqual(
            restored["current_player"]["id"],
            legacy_state["current_player"]["id"],
        )

    def test_room_creation_rolls_back_if_database_write_fails(self):
        with self.assertLogs("server", level="ERROR"):
            with patch(
                "server.save_rooms",
                side_effect=OperationalError(
                    "INSERT INTO auction_rooms",
                    {},
                    RuntimeError("database unavailable"),
                ),
            ):
                result = self.create_room()

        self.assertFalse(result["ok"])
        self.assertIn("could not be saved", result["error"])
        self.assertEqual(server._rooms, {})

    def join(self, code, name="Guest", team_id="MI"):
        client = server.socketio.test_client(
            server.app, flask_test_client=server.app.test_client()
        )
        response = client.emit("join_room", {
            "code": code,
            "name": name,
            "team_id": team_id,
        }, callback=True)
        return client, response

    def prepare_trade(self, created, joined):
        with server._rooms_lock:
            room = server._rooms[created["code"]]
            players = server.MODES[room["mode_id"]]["players"][:36]
            host = room["participants"][created["participant_id"]]
            guest = room["participants"][joined["participant_id"]]

            def squad_record(player, price=1.0, country="India"):
                return {
                    "id": player["id"],
                    "name": player["name"],
                    "country": country,
                    "flag": player["flag"],
                    "role": player["role"],
                    "price": price,
                    "overseas": country != "India",
                    "stats": player.get("stats", ""),
                    "batting_position": player.get("batting_position", ""),
                    "batting_style": player.get("batting_style", ""),
                    "bowling_style": player.get("bowling_style", ""),
                    "auction_set": player["auction_set"],
                }

            host["squad"] = [squad_record(player) for player in players[:18]]
            guest["squad"] = [squad_record(player) for player in players[18:36]]
            host["purse"] = 102.0
            guest["purse"] = 102.0
            host["spent"] = 18.0
            guest["spent"] = 18.0
            room["status"] = "finished"
            room["trade_status"] = "open"
            return host["squad"], guest["squad"]

    def action_payload(self, created, participant, **values):
        return {
            "code": created["code"],
            "participant_id": participant["participant_id"],
            "credential": participant["credential"],
            **values,
        }

    def test_create_and_join_room_rejects_duplicate_team(self):
        created = self.create_room()
        self.assertTrue(created["ok"])
        self.assertEqual(created["state"]["mode"]["id"], "ipl_current")

        guest, joined = self.join(created["code"])
        self.assertTrue(joined["ok"])
        self.assertEqual(len(joined["state"]["participants"]), 2)

        duplicate, rejected = self.join(created["code"], "Another", "CSK")
        self.assertFalse(rejected["ok"])
        self.assertIn("already been selected", rejected["error"])
        guest.disconnect()
        duplicate.disconnect()

    def test_room_requires_a_supported_maximum_bid(self):
        response = self.host.emit("create_room", {
            "mode_id": "ipl_current",
            "name": "Host",
            "team_id": "CSK",
            "timer_seconds": 10,
            "max_bid": 20,
            "host_participates": True,
        }, callback=True)
        self.assertFalse(response["ok"])
        self.assertIn("maximum bid", response["error"])
        with server._rooms_lock:
            self.assertEqual(server._rooms, {})

    def test_host_can_start_and_server_validates_live_bids(self):
        created = self.create_room()
        guest, joined = self.join(created["code"])

        started = self.host.emit("room_action", {
            "code": created["code"],
            "participant_id": created["participant_id"],
            "credential": created["credential"],
            "action": "start",
        }, callback=True)
        self.assertTrue(started["ok"])

        first_bid = self.host.emit("place_bid", {
            "code": created["code"],
            "participant_id": created["participant_id"],
            "credential": created["credential"],
        }, callback=True)
        self.assertTrue(first_bid["ok"])

        leading_bid = guest.emit("place_bid", {
            "code": created["code"],
            "participant_id": joined["participant_id"],
            "credential": joined["credential"],
        }, callback=True)
        self.assertTrue(leading_bid["ok"])
        self.assertGreater(leading_bid["bid"], first_bid["bid"])

        repeated_bid = guest.emit("place_bid", {
            "code": created["code"],
            "participant_id": joined["participant_id"],
            "credential": joined["credential"],
        }, callback=True)
        self.assertFalse(repeated_bid["ok"])
        self.assertIn("already leads", repeated_bid["error"])

        with server._rooms_lock:
            room = server._rooms[created["code"]]
            server._finish_player(room)
            player_id = room["participants"][joined["participant_id"]]["squad"][0]["id"]
            self.assertIn(player_id, room["sold_ids"])
            self.assertEqual(len(room["sold_ids"]), 1)
            state = server._room_state(room, created["participant_id"])
            self.assertEqual(state["result"]["type"], "sold")
            self.assertEqual(state["current_set"], "Marquee")
        guest.disconnect()

    def test_direct_bid_uses_five_crore_steps_and_respects_limits(self):
        created = self.create_room()
        guest, joined = self.join(created["code"])
        with patch.object(server.socketio, "start_background_task"):
            started = self.host.emit("room_action", self.action_payload(
                created, created, action="start"
            ), callback=True)
            self.assertTrue(started["ok"])

            invalid_step = self.host.emit("place_bid", self.action_payload(
                created, created, bid_amount=12
            ), callback=True)
            self.assertFalse(invalid_step["ok"])
            self.assertIn("₹5 crore increments", invalid_step["error"])

            at_maximum = self.host.emit("place_bid", self.action_payload(
                created, created, bid_amount=25
            ), callback=True)
            self.assertFalse(at_maximum["ok"])
            self.assertIn("below the room maximum", at_maximum["error"])

            with server._rooms_lock:
                room = server._rooms[created["code"]]
                room["participants"][created["participant_id"]]["purse"] = 4
            over_purse = self.host.emit("place_bid", self.action_payload(
                created, created, bid_amount=5
            ), callback=True)
            self.assertFalse(over_purse["ok"])
            self.assertIn("purse is too low", over_purse["error"])
            with server._rooms_lock:
                server._rooms[created["code"]]["participants"][created["participant_id"]]["purse"] = 120

            direct_bid = guest.emit("place_bid", self.action_payload(
                created, joined, bid_amount=15
            ), callback=True)
            self.assertTrue(direct_bid["ok"])
            self.assertEqual(direct_bid["bid"], 15)

            below_current = self.host.emit("place_bid", self.action_payload(
                created, created, bid_amount=10
            ), callback=True)
            self.assertFalse(below_current["ok"])
            self.assertIn("exceed the base price or current bid", below_current["error"])
    def test_host_can_change_bid_timer_during_and_between_players(self):
        created = self.create_room()
        guest, joined = self.join(created["code"])
        payload = {
            "code": created["code"],
            "participant_id": created["participant_id"],
            "credential": created["credential"],
            "action": "set_timer",
            "timer_seconds": 8,
        }

        with patch.object(server.socketio, "start_background_task"):
            started = self.host.emit("room_action", {
                **payload,
                "action": "start",
            }, callback=True)
            self.assertTrue(started["ok"])

            unauthorized = guest.emit("room_action", {
                **payload,
                "participant_id": joined["participant_id"],
                "credential": joined["credential"],
            }, callback=True)
            self.assertFalse(unauthorized["ok"])
            self.assertIn("Only the auction host", unauthorized["error"])

            changed = self.host.emit("room_action", payload, callback=True)
            self.assertTrue(changed["ok"])
            with server._rooms_lock:
                room = server._rooms[created["code"]]
                self.assertEqual(room["timer_seconds"], 8)
                self.assertAlmostEqual(room["deadline"], time.time() + 8, delta=0.1)

                server._finish_player(room)
                intermission_deadline = room["advance_deadline"]

            changed_between_players = self.host.emit("room_action", {
                **payload,
                "timer_seconds": 2,
            }, callback=True)
            self.assertTrue(changed_between_players["ok"])
            with server._rooms_lock:
                room = server._rooms[created["code"]]
                self.assertEqual(room["timer_seconds"], 2)
                self.assertEqual(room["advance_deadline"], intermission_deadline)

            invalid = self.host.emit("room_action", {
                **payload,
                "timer_seconds": 3,
            }, callback=True)
            self.assertFalse(invalid["ok"])
            self.assertIn("2, 5, 8 or 10 seconds", invalid["error"])

        guest.disconnect()

    def test_observer_host_can_control_but_not_bid(self):
        created = self.create_room(host_participates=False)
        guest, _ = self.join(created["code"])
        result = self.host.emit("room_action", {
            "code": created["code"],
            "participant_id": created["participant_id"],
            "credential": created["credential"],
            "action": "start",
        }, callback=True)
        self.assertTrue(result["ok"])
        bid = self.host.emit("place_bid", {
            "code": created["code"],
            "participant_id": created["participant_id"],
            "credential": created["credential"],
        }, callback=True)
        self.assertFalse(bid["ok"])
        self.assertIn("observing", bid["error"])
        guest.disconnect()

    def test_only_host_start_pause_and_end_controls_are_available(self):
        created = self.create_room()
        started = self.host.emit("room_action", {
            "code": created["code"],
            "participant_id": created["participant_id"],
            "credential": created["credential"],
            "action": "start",
        }, callback=True)
        self.assertTrue(started["ok"])
        for action in ("next", "select_set", "resume"):
            result = self.host.emit("room_action", {
                "code": created["code"],
                "participant_id": created["participant_id"],
                "credential": created["credential"],
                "action": action,
            }, callback=True)
            self.assertFalse(result["ok"], action)
            self.assertIn("Unknown auction control", result["error"])

        with patch.object(server.socketio, "start_background_task"):
            paused = self.host.emit("room_action", {
                "code": created["code"],
                "participant_id": created["participant_id"],
                "credential": created["credential"],
                "action": "pause",
            }, callback=True)
            self.assertTrue(paused["ok"])
            with server._rooms_lock:
                room = server._rooms[created["code"]]
                self.assertEqual(room["status"], "paused")
                self.assertEqual(room["paused_from"], "live")
            resumed = self.host.emit("room_action", {
                "code": created["code"],
                "participant_id": created["participant_id"],
                "credential": created["credential"],
                "action": "pause",
            }, callback=True)
            self.assertTrue(resumed["ok"])

            with server._rooms_lock:
                room = server._rooms[created["code"]]
                server._finish_player(room)
            paused = self.host.emit("room_action", {
                "code": created["code"],
                "participant_id": created["participant_id"],
                "credential": created["credential"],
                "action": "pause",
            }, callback=True)
            self.assertTrue(paused["ok"])
            with server._rooms_lock:
                room = server._rooms[created["code"]]
                self.assertEqual(room["status"], "paused")
                self.assertEqual(room["paused_from"], "closed")
                self.assertGreaterEqual(
                    server._room_state(room, created["participant_id"])["advance_time_left"],
                    0,
                )
            resumed = self.host.emit("room_action", {
                "code": created["code"],
                "participant_id": created["participant_id"],
                "credential": created["credential"],
                "action": "pause",
            }, callback=True)
            self.assertTrue(resumed["ok"])
            with server._rooms_lock:
                room = server._rooms[created["code"]]
                self.assertEqual(room["status"], "closed")
                self.assertGreater(room["advance_deadline"], time.time())

            ended = self.host.emit("room_action", {
                "code": created["code"],
                "participant_id": created["participant_id"],
                "credential": created["credential"],
                "action": "end",
            }, callback=True)
            self.assertTrue(ended["ok"])
            with server._rooms_lock:
                room = server._post_auctions[created["code"]]
                self.assertEqual(room["status"], "finished")
                self.assertIsNone(room["deadline"])
                self.assertIsNone(room["advance_deadline"])
                self.assertIsNone(room["current_bid"])
                self.assertIsNone(room["leader_id"])
                self.assertEqual(
                    server._room_state(room, created["participant_id"])["player_sets"],
                    [],
                )
                self.assertNotIn(created["code"], server._rooms)

    def test_host_can_end_mid_player_and_settles_the_highest_valid_bid(self):
        created = self.create_room()
        guest, joined = self.join(created["code"])
        with patch.object(server.socketio, "start_background_task"):
            started = self.host.emit("room_action", self.action_payload(
                created, created, action="start"
            ), callback=True)
            self.assertTrue(started["ok"])
            bid = guest.emit("place_bid", {
                "code": created["code"],
                "participant_id": joined["participant_id"],
                "credential": joined["credential"],
            }, callback=True)
            self.assertTrue(bid["ok"])
            ended = self.host.emit("room_action", self.action_payload(
                created, created, action="end"
            ), callback=True)
            self.assertTrue(ended["ok"])
            with server._rooms_lock:
                room = server._post_auctions[created["code"]]
                guest_team = room["participants"][joined["participant_id"]]
                self.assertEqual(room["status"], "finished")
                self.assertEqual(len(guest_team["squad"]), 1)
                self.assertEqual(guest_team["squad"][0]["price"], bid["bid"])
                self.assertEqual(room["sound_event"]["type"], "complete")
                self.assertEqual(room["chat_messages"], [])
                self.assertEqual(room["players"], [])
            self.assertNotIn(created["code"], server.load_rooms())
            archived = server.load_post_auctions()[created["code"]]
            self.assertEqual(archived["participants"][joined["participant_id"]]["squad"][0]["price"], bid["bid"])
        guest.disconnect()

    def test_players_advance_automatically_after_intermission(self):
        created = self.create_room()
        with patch.object(server.socketio, "start_background_task"):
            started = self.host.emit("room_action", {
                "code": created["code"],
                "participant_id": created["participant_id"],
                "credential": created["credential"],
                "action": "start",
            }, callback=True)
            self.assertTrue(started["ok"])
            with server._rooms_lock:
                room = server._rooms[created["code"]]
                first_player = room["current_player"]
                finished_at = time.time()
                server._finish_player(room)
                self.assertGreaterEqual(room["advance_deadline"], finished_at + 0.9)
                self.assertLessEqual(room["advance_deadline"], finished_at + 1.1)
                room["advance_deadline"] = time.time() - 1
                turn_id = room["turn_id"]

            with patch.object(server.socketio, "sleep", return_value=None):
                server._auto_advance_worker(created["code"], turn_id)

            with server._rooms_lock:
                room = server._rooms[created["code"]]
                self.assertEqual(room["status"], "live")
                self.assertEqual(room["player_index"], 1)
                self.assertNotEqual(room["current_player"]["id"], first_player["id"])

    def test_player_sets_show_full_shared_catalog_and_current_player(self):
        created = self.create_room()
        guest, joined = self.join(created["code"])
        player_sets = created["state"]["player_sets"]
        self.assertEqual(
            player_sets,
            joined["state"]["player_sets"],
        )
        self.assertEqual(
            [auction_set["name"] for auction_set in player_sets],
            created["state"]["set_order"],
        )
        all_players = [
            player
            for auction_set in player_sets
            for player in auction_set["players"]
        ]
        self.assertEqual(len(all_players), created["state"]["player_count"])
        self.assertEqual(len({player["id"] for player in all_players}), len(all_players))
        self.assertTrue(all(player["status"] == "upcoming" for player in all_players))
        with server._rooms_lock:
            first_player_id = server._rooms[created["code"]]["players"][0]["id"]

        started = self.host.emit("room_action", {
            "code": created["code"],
            "participant_id": created["participant_id"],
            "credential": created["credential"],
            "action": "start",
        }, callback=True)
        self.assertTrue(started["ok"])
        with server._rooms_lock:
            room = server._rooms[created["code"]]
            state = server._room_state(room, joined["participant_id"])
            self.assertEqual(state["current_player"]["id"], first_player_id)
            status_by_id = {
                player["id"]: player["status"]
                for auction_set in state["player_sets"]
                for player in auction_set["players"]
            }
            self.assertEqual(status_by_id[first_player_id], "current")
            self.assertEqual(
                sum(status == "upcoming" for status in status_by_id.values()),
                len(all_players) - 1,
            )
        guest.disconnect()

    def test_bid_increment_changes_at_one_crore(self):
        created = self.create_room()
        guest, joined = self.join(created["code"])
        with patch.object(server.socketio, "start_background_task"):
            started = self.host.emit("room_action", {
                "code": created["code"],
                "participant_id": created["participant_id"],
                "credential": created["credential"],
                "action": "start",
            }, callback=True)
            self.assertTrue(started["ok"])
            with server._rooms_lock:
                room = server._rooms[created["code"]]
                room["current_bid"] = 0.9
                room["leader_id"] = joined["participant_id"]
                room["deadline"] = time.time() + 10
            below_threshold = self.host.emit("place_bid", {
                "code": created["code"],
                "participant_id": created["participant_id"],
                "credential": created["credential"],
            }, callback=True)
            self.assertTrue(below_threshold["ok"])
            self.assertEqual(below_threshold["bid"], 1.0)
            with server._rooms_lock:
                room = server._rooms[created["code"]]
                room["current_bid"] = 1.0
                room["leader_id"] = joined["participant_id"]
                room["deadline"] = time.time() + 10
            at_threshold = self.host.emit("place_bid", {
                "code": created["code"],
                "participant_id": created["participant_id"],
                "credential": created["credential"],
            }, callback=True)
            self.assertTrue(at_threshold["ok"])
            self.assertEqual(at_threshold["bid"], 1.25)
        guest.disconnect()

    def test_all_formats_keep_set_order_and_shuffle_players_within_sets(self):
        class ReverseShuffle:
            def shuffle(self, items):
                items.reverse()

        with patch.object(server.random, "SystemRandom", return_value=ReverseShuffle()):
            for mode_id, mode in server.MODES.items():
                with self.subTest(mode=mode_id):
                    room = server._make_room(mode_id, 5, True)
                    self.assertEqual(room["set_order"], mode["set_order"])

                    expected_player_order = []
                    for auction_set in room["set_order"]:
                        players_in_set = [
                            player for player in mode["players"]
                            if player["auction_set"] == auction_set
                        ]
                        expected_player_order.extend(reversed(players_in_set))

                    self.assertEqual(room["players"], expected_player_order)
                    self.assertEqual(
                        room["auction_players"],
                        server._catalog_ordered_players(mode_id, room["set_order"]),
                    )
                    self.assertEqual(
                        len({player["id"] for player in room["players"]}),
                        len(mode["players"]),
                    )

    def test_selected_max_bid_caps_final_raise_and_sells_player(self):
        created = self.create_room(max_bid=30)
        guest, joined = self.join(created["code"])
        self.assertEqual(created["state"]["max_bid"], 30)
        with patch.object(server.socketio, "start_background_task"):
            started = self.host.emit("room_action", self.action_payload(
                created, created, action="start"
            ), callback=True)
            self.assertTrue(started["ok"])
            with server._rooms_lock:
                room = server._rooms[created["code"]]
                player_id = room["current_player"]["id"]
                room["current_bid"] = 29.9
                room["leader_id"] = created["participant_id"]
                room["deadline"] = time.time() + 10
            response = guest.emit("place_bid", {
                "code": created["code"],
                "participant_id": joined["participant_id"],
                "credential": joined["credential"],
            }, callback=True)
            self.assertTrue(response["ok"])
            self.assertEqual(response["bid"], 30)
            with server._rooms_lock:
                room = server._rooms[created["code"]]
                self.assertEqual(room["status"], "closed")
                self.assertIn(player_id, room["sold_ids"])
                self.assertEqual(room["result"]["price"], 30)
                self.assertNotEqual(room["sound_event"]["type"], "bid")
                state = server._room_state(room, joined["participant_id"])
                listed_ids = {
                    player["id"]
                    for auction_set in state["player_sets"]
                    for player in auction_set["players"]
                }
                self.assertNotIn(player_id, listed_ids)
        guest.disconnect()

    def test_unsold_players_are_nominated_and_get_two_shared_rounds(self):
        created = self.create_room()
        guest, joined = self.join(created["code"])
        first_id, second_id = [
            player["id"] for player in server.MODES["ipl_current"]["players"][:2]
        ]
        with patch.object(server.socketio, "start_background_task"):
            with server._rooms_lock:
                room = server._rooms[created["code"]]
                room["status"] = "unsold_selection"
                room["unsold_ids"] = [first_id, second_id]
            for client, participant, player_id in (
                (self.host, created, first_id),
                (guest, joined, second_id),
            ):
                nominated = client.emit("nominate_unsold", self.action_payload(
                    created, participant, player_id=player_id, selected=True
                ), callback=True)
                self.assertTrue(nominated["ok"])

            started = self.host.emit("room_action", self.action_payload(
                created, created, action="start_unsold_round"
            ), callback=True)
            self.assertTrue(started["ok"])
            with server._rooms_lock:
                room = server._rooms[created["code"]]
                self.assertEqual(room["unsold_round_number"], 1)
                self.assertEqual({player["id"] for player in room["players"]}, {first_id, second_id})

                server._finish_player(room)
                server._advance(room)
                server._finish_player(room)
                server._advance(room)
                self.assertEqual(room["status"], "unsold_selection")
                self.assertEqual(set(room["unsold_ids"]), {first_id, second_id})
                room["nominations"][created["participant_id"]] = [first_id]

            second_started = self.host.emit("room_action", self.action_payload(
                created, created, action="start_unsold_round"
            ), callback=True)
            self.assertTrue(second_started["ok"])
            with server._rooms_lock:
                room = server._rooms[created["code"]]
                self.assertEqual(room["unsold_round_number"], 2)
                self.assertEqual([player["id"] for player in room["players"]], [first_id])
                server._finish_player(room)
                server._advance(room)
                self.assertEqual(room["status"], "finished")
        guest.disconnect()

    def test_trade_proposal_acceptance_updates_squads_without_changing_purse(self):
        created = self.create_room()
        guest, joined = self.join(created["code"])
        host_squad, guest_squad = self.prepare_trade(created, joined)
        with server._rooms_lock:
            host = server._rooms[created["code"]]["participants"][created["participant_id"]]
            target = server._rooms[created["code"]]["participants"][joined["participant_id"]]
            host["purse"], host["spent"] = 83.25, 42.5
            target["purse"], target["spent"] = 61.75, 58.25
        host_offer = host_squad[0]["id"]
        guest_offer = guest_squad[0]["id"]
        proposal = self.host.emit("propose_trade", self.action_payload(
            created,
            created,
            target_id=joined["participant_id"],
            offered_ids=[host_offer],
            requested_ids=[guest_offer],
        ), callback=True)
        self.assertTrue(proposal["ok"])
        self.assertEqual(proposal["status"], "pending_response")
        with server._rooms_lock:
            room = server._rooms[created["code"]]
            proposal_view = server._room_state(room, joined["participant_id"])["trade_proposals"]
            self.assertEqual(len(proposal_view), 1)
            requester_squad_before = list(room["participants"][created["participant_id"]]["squad"])
            target_squad_before = list(room["participants"][joined["participant_id"]]["squad"])

        accepted = guest.emit("respond_trade", self.action_payload(
            created, joined, proposal_id=proposal["proposal_id"], decision="accept"
        ), callback=True)
        self.assertTrue(accepted["ok"])
        with server._rooms_lock:
            room = server._rooms[created["code"]]
            requester = room["participants"][created["participant_id"]]
            target = room["participants"][joined["participant_id"]]
            self.assertIn(guest_offer, {player["id"] for player in requester["squad"]})
            self.assertIn(host_offer, {player["id"] for player in target["squad"]})
            self.assertNotIn(host_offer, {player["id"] for player in requester["squad"]})
            self.assertNotIn(guest_offer, {player["id"] for player in target["squad"]})
            self.assertEqual(len(requester["squad"]), len(requester_squad_before))
            self.assertEqual(len(target["squad"]), len(target_squad_before))
            self.assertEqual(requester["purse"], 83.25)
            self.assertEqual(target["purse"], 61.75)
            self.assertEqual(requester["spent"], 42.5)
            self.assertEqual(target["spent"], 58.25)
            self.assertEqual(len(room["trade_history"]), 1)
            self.assertEqual(room["trade_history"][0]["result"], "accepted")
        guest.disconnect()

    def test_trade_cannot_leave_either_team_under_minimum_squad_size(self):
        created = self.create_room()
        guest, joined = self.join(created["code"])
        host_squad, guest_squad = self.prepare_trade(created, joined)
        response = self.host.emit("propose_trade", self.action_payload(
            created,
            created,
            target_id=joined["participant_id"],
            offered_ids=[host_squad[0]["id"]],
            requested_ids=[guest_squad[0]["id"], guest_squad[1]["id"]],
        ), callback=True)
        self.assertFalse(response["ok"])
        self.assertIn("fewer than 18", response["error"])
        with server._rooms_lock:
            self.assertEqual(server._rooms[created["code"]]["trade_proposals"], [])
        guest.disconnect()

    def test_invalid_trade_is_rejected_before_receiving_team_sees_it(self):
        created = self.create_room()
        guest, joined = self.join(created["code"])
        host_squad, guest_squad = self.prepare_trade(created, joined)
        host_squad[0]["country"] = "India"
        for player in host_squad[:8]:
            player["country"] = "Australia"
            player["overseas"] = True
        requested = guest_squad[0]
        requested["country"] = "Australia"
        invalid = self.host.emit("propose_trade", self.action_payload(
            created,
            created,
            target_id=joined["participant_id"],
            offered_ids=[host_squad[8]["id"]],
            requested_ids=[requested["id"]],
        ), callback=True)
        self.assertFalse(invalid["ok"])
        self.assertIn("overseas-player limit", invalid["error"])
        with server._rooms_lock:
            room = server._rooms[created["code"]]
            self.assertEqual(room["trade_proposals"], [])
        guest.disconnect()

    def test_one_way_player_gift_is_accepted_without_purse_changes(self):
        created = self.create_room()
        guest, joined = self.join(created["code"])
        host_squad, guest_squad = self.prepare_trade(created, joined)
        extra_player = server.MODES["ipl_current"]["players"][36]
        host_squad.append({
            "id": extra_player["id"],
            "name": extra_player["name"],
            "country": "India",
            "flag": extra_player["flag"],
            "role": extra_player["role"],
            "price": 1.0,
            "overseas": False,
        })
        proposal = self.host.emit("propose_trade", self.action_payload(
            created,
            created,
            target_id=joined["participant_id"],
            offered_ids=[host_squad[0]["id"]],
            requested_ids=[],
        ), callback=True)
        self.assertTrue(proposal["ok"])
        self.assertEqual(proposal["status"], "pending_response")
        with server._rooms_lock:
            room = server._rooms[created["code"]]
            self.assertEqual(
                len(server._room_state(room, joined["participant_id"])["trade_proposals"]),
                1,
            )
        accepted = guest.emit("respond_trade", self.action_payload(
            created, joined, proposal_id=proposal["proposal_id"], decision="accept"
        ), callback=True)
        self.assertTrue(accepted["ok"])
        with server._rooms_lock:
            room = server._rooms[created["code"]]
            requester = room["participants"][created["participant_id"]]
            target = room["participants"][joined["participant_id"]]
            self.assertNotIn(host_squad[0]["id"], {player["id"] for player in requester["squad"]})
            self.assertIn(host_squad[0]["id"], {player["id"] for player in target["squad"]})
            self.assertEqual(requester["purse"], 102)
            self.assertEqual(target["purse"], 102)
            self.assertEqual(requester["spent"], 18)
            self.assertEqual(target["spent"], 18)
        guest.disconnect()

    def test_trade_accepts_unequal_three_for_one_player_ratio(self):
        created = self.create_room()
        guest, joined = self.join(created["code"])
        host_squad, guest_squad = self.prepare_trade(created, joined)
        for extra_player in server.MODES["ipl_current"]["players"][36:38]:
            host_squad.append({
                "id": extra_player["id"],
                "name": extra_player["name"],
                "country": "India",
                "flag": extra_player["flag"],
                "role": extra_player["role"],
                "price": 1.0,
                "overseas": False,
            })
        proposal = self.host.emit("propose_trade", self.action_payload(
            created,
            created,
            target_id=joined["participant_id"],
            offered_ids=[player["id"] for player in host_squad[:3]],
            requested_ids=[guest_squad[0]["id"]],
        ), callback=True)
        self.assertTrue(proposal["ok"])
        accepted = guest.emit("respond_trade", self.action_payload(
            created, joined, proposal_id=proposal["proposal_id"], decision="accept"
        ), callback=True)
        self.assertTrue(accepted["ok"])
        with server._rooms_lock:
            room = server._rooms[created["code"]]
            requester = room["participants"][created["participant_id"]]
            target = room["participants"][joined["participant_id"]]
            self.assertEqual(len(requester["squad"]), 18)
            self.assertEqual(len(target["squad"]), 20)
        guest.disconnect()

    def test_trade_requires_at_least_one_player(self):
        created = self.create_room()
        guest, joined = self.join(created["code"])
        self.prepare_trade(created, joined)
        response = self.host.emit("propose_trade", self.action_payload(
            created,
            created,
            target_id=joined["participant_id"],
            offered_ids=[],
            requested_ids=[],
        ), callback=True)
        self.assertFalse(response["ok"])
        self.assertIn("at least one player", response["error"])
        guest.disconnect()

    def test_rejected_trade_is_not_added_to_room_trade_history(self):
        created = self.create_room()
        guest, joined = self.join(created["code"])
        host_squad, guest_squad = self.prepare_trade(created, joined)
        proposal = self.host.emit("propose_trade", self.action_payload(
            created,
            created,
            target_id=joined["participant_id"],
            offered_ids=[host_squad[0]["id"]],
            requested_ids=[guest_squad[0]["id"]],
        ), callback=True)
        self.assertTrue(proposal["ok"])
        rejected = guest.emit("respond_trade", self.action_payload(
            created,
            joined,
            proposal_id=proposal["proposal_id"],
            decision="reject",
        ), callback=True)
        self.assertTrue(rejected["ok"])
        with server._rooms_lock:
            room = server._rooms[created["code"]]
            self.assertEqual(room["trade_proposals"][0]["status"], "rejected")
            self.assertEqual(room["trade_history"], [])
        guest.disconnect()

    def test_host_manually_controls_trade_window_without_duration(self):
        created = self.create_room()
        with server._rooms_lock:
            room = server._rooms[created["code"]]
            room["status"] = "finished"
            room["trade_status"] = "waiting"

        payload = self.action_payload(created, created)
        started = self.host.emit("room_action", {
            **payload,
            "action": "start_trade",
        }, callback=True)
        self.assertTrue(started["ok"])
        with server._rooms_lock:
            room = server._rooms[created["code"]]
            self.assertEqual(room["trade_status"], "open")
            self.assertNotIn("trade_deadline", room)

        closed = self.host.emit("room_action", {
            **payload,
            "action": "close_trade",
        }, callback=True)
        self.assertTrue(closed["ok"])
        with server._rooms_lock:
            self.assertEqual(server._rooms[created["code"]]["trade_status"], "closed")

    def test_host_can_skip_trade_phase_and_submit_locked_lineup(self):
        created = self.create_room()
        with server._rooms_lock:
            room = server._rooms[created["code"]]
            participant = room["participants"][created["participant_id"]]
            players = server.MODES[room["mode_id"]]["players"][:12]
            participant["squad"] = [
                {
                    "id": player["id"],
                    "name": player["name"],
                    "country": "India",
                    "flag": player["flag"],
                    "role": player["role"],
                    "price": 1.0,
                    "overseas": False,
                }
                for player in players
            ]
            room["status"] = "finished"
            room["trade_status"] = "waiting"

        payload = self.action_payload(created, created)
        before_close = self.host.emit("save_lineup", {
            **payload,
            "xi_ids": [player["id"] for player in participant["squad"][:11]],
            "impact_player_id": participant["squad"][11]["id"],
            "submit": True,
        }, callback=True)
        self.assertFalse(before_close["ok"])
        self.assertIn("trade phase", before_close["error"])

        skipped = self.host.emit("room_action", {
            **payload,
            "action": "skip_trade",
        }, callback=True)
        self.assertTrue(skipped["ok"])
        draft = self.host.emit("save_lineup", {
            **payload,
            "xi_ids": [player["id"] for player in participant["squad"][:11]],
            "impact_player_id": participant["squad"][11]["id"],
            "submit": False,
        }, callback=True)
        self.assertTrue(draft["ok"])
        with server._rooms_lock:
            draft_view = server._room_state(
                server._rooms[created["code"]], "not-the-viewer"
            )
        self.assertIsNone(draft_view["participants"][0]["lineup"])

        short_lineup = self.host.emit("save_lineup", {
            **payload,
            "xi_ids": [player["id"] for player in participant["squad"][:10]],
            "impact_player_id": participant["squad"][11]["id"],
            "submit": True,
        }, callback=True)
        self.assertFalse(short_lineup["ok"])
        self.assertIn("exactly 11", short_lineup["error"])
        duplicate_impact = self.host.emit("save_lineup", {
            **payload,
            "xi_ids": [player["id"] for player in participant["squad"][:11]],
            "impact_player_id": participant["squad"][0]["id"],
            "submit": True,
        }, callback=True)
        self.assertFalse(duplicate_impact["ok"])
        self.assertIn("different", duplicate_impact["error"])
        submitted = self.host.emit("save_lineup", {
            **payload,
            "xi_ids": [player["id"] for player in participant["squad"][:11]],
            "impact_player_id": participant["squad"][11]["id"],
            "submit": True,
        }, callback=True)
        self.assertTrue(submitted["ok"])
        with server._rooms_lock:
            room = server._rooms[created["code"]]
            lineup = room["participants"][created["participant_id"]]["lineup"]
            self.assertTrue(lineup["submitted"])
            self.assertEqual(len(lineup["xi_ids"]), 11)
            self.assertNotIn(lineup["impact_player_id"], lineup["xi_ids"])
            self.assertEqual(
                server._room_state(room, created["participant_id"])["participants"][0]["lineup"],
                lineup,
            )
            other_state = server._room_state(room, "not-the-viewer")
            self.assertEqual(other_state["participants"][0]["lineup"], lineup)

        locked = self.host.emit("save_lineup", {
            **payload,
            "xi_ids": [player["id"] for player in participant["squad"][:11]],
            "impact_player_id": participant["squad"][11]["id"],
            "submit": False,
        }, callback=True)
        self.assertFalse(locked["ok"])
        self.assertIn("locked", locked["error"])

    def test_ipl_lineup_enforces_five_overseas_only_in_xi(self):
        created = self.create_room()
        with server._rooms_lock:
            room = server._rooms[created["code"]]
            participant = room["participants"][created["participant_id"]]
            players = server.MODES[room["mode_id"]]["players"][:12]
            participant["squad"] = [
                {
                    "id": player["id"],
                    "name": player["name"],
                    "country": "Australia" if index < 6 else "India",
                    "flag": player["flag"],
                    "role": player["role"],
                    "price": 1.0,
                    "overseas": index < 6,
                }
                for index, player in enumerate(players)
            ]
            room["status"] = "finished"
            room["trade_status"] = "closed"
        xi_ids = [player["id"] for player in participant["squad"][:11]]
        impact_id = participant["squad"][11]["id"]
        rejected = self.host.emit("save_lineup", self.action_payload(
            created,
            created,
            xi_ids=xi_ids,
            impact_player_id=impact_id,
            submit=True,
        ), callback=True)
        self.assertFalse(rejected["ok"])
        self.assertIn("five overseas", rejected["error"])

        with server._rooms_lock:
            participant["squad"][5]["overseas"] = False
            participant["squad"][11]["country"] = "Australia"
            participant["squad"][11]["overseas"] = True
        accepted = self.host.emit("save_lineup", self.action_payload(
            created,
            created,
            xi_ids=xi_ids,
            impact_player_id=impact_id,
            submit=True,
        ), callback=True)
        self.assertTrue(accepted["ok"])

    def test_international_lineup_has_no_overseas_limit(self):
        for mode_id in ("odi", "test"):
            created = self.create_room(mode_id=mode_id)
            with server._rooms_lock:
                room = server._rooms[created["code"]]
                participant = room["participants"][created["participant_id"]]
                players = server.MODES[room["mode_id"]]["players"][:12]
                participant["squad"] = [
                    {
                        "id": player["id"],
                        "name": player["name"],
                        "country": "Australia",
                        "flag": player["flag"],
                        "role": player["role"],
                        "price": 1.0,
                        "overseas": True,
                    }
                    for player in players
                ]
                room["status"] = "finished"
                room["trade_status"] = "closed"
            xi_ids = [player["id"] for player in participant["squad"][:11]]
            with_impact = self.host.emit("save_lineup", self.action_payload(
                created,
                created,
                xi_ids=xi_ids,
                impact_player_id=participant["squad"][11]["id"],
                submit=True,
            ), callback=True)
            self.assertFalse(with_impact["ok"])
            self.assertIn("not used", with_impact["error"])
            accepted = self.host.emit("save_lineup", self.action_payload(
                created,
                created,
                xi_ids=xi_ids,
                impact_player_id=None,
                submit=True,
            ), callback=True)
            self.assertTrue(accepted["ok"])
            with server._rooms_lock:
                lineup = server._rooms[created["code"]]["participants"][
                    created["participant_id"]
                ]["lineup"]
                self.assertIsNone(lineup["impact_player_id"])

    def test_trade_expiry_locks_pending_proposals(self):
        created = self.create_room()
        guest, joined = self.join(created["code"])
        host_squad, guest_squad = self.prepare_trade(created, joined)
        proposal = self.host.emit("propose_trade", self.action_payload(
            created,
            created,
            target_id=joined["participant_id"],
            offered_ids=[host_squad[0]["id"]],
            requested_ids=[guest_squad[0]["id"]],
        ), callback=True)
        self.assertTrue(proposal["ok"])
        with server._rooms_lock:
            room = server._rooms[created["code"]]
            server._close_trade_window(room, "test")
        response = guest.emit("respond_trade", self.action_payload(
            created, joined, proposal_id=proposal["proposal_id"], decision="accept"
        ), callback=True)
        self.assertFalse(response["ok"])
        with server._rooms_lock:
            room = server._rooms[created["code"]]
            self.assertEqual(room["trade_proposals"][0]["status"], "expired")
            self.assertEqual(room["trade_history"], [])
        guest.disconnect()

    def test_late_bid_is_rejected_by_server(self):
        created = self.create_room()
        with server._rooms_lock:
            room = server._rooms[created["code"]]
            room["status"] = "live"
            room["current_player"] = room["players"][0]
            room["deadline"] = time.time() - server._BID_ARRIVAL_GRACE_SECONDS - 0.25
        response = self.host.emit("place_bid", {
            "code": created["code"],
            "participant_id": created["participant_id"],
            "credential": created["credential"],
        }, callback=True)
        self.assertFalse(response["ok"])
        self.assertIn("time expired", response["error"])
        with server._rooms_lock:
            self.assertEqual(server._rooms[created["code"]]["status"], "closed")

    def test_bid_received_during_one_second_arrival_grace_is_recorded(self):
        created = self.create_room()
        with server._rooms_lock:
            room = server._rooms[created["code"]]
            room["status"] = "live"
            room["current_player"] = room["players"][0]
            room["deadline"] = time.time() - 0.5
            player_id = room["current_player"]["id"]

        with patch.object(server.socketio, "start_background_task"):
            response = self.host.emit("place_bid", {
                "code": created["code"],
                "participant_id": created["participant_id"],
                "credential": created["credential"],
                "player_id": player_id,
            }, callback=True)

        self.assertTrue(response["ok"])
        with server._rooms_lock:
            room = server._rooms[created["code"]]
            self.assertEqual(room["leader_id"], created["participant_id"])
            self.assertGreater(room["deadline"], time.time() + 4.9)
            self.assertEqual(room["status"], "live")
            room["current_player"] = room["players"][1]

        stale_bid = self.host.emit("place_bid", {
            "code": created["code"],
            "participant_id": created["participant_id"],
            "credential": created["credential"],
            "player_id": player_id,
        }, callback=True)
        self.assertFalse(stale_bid["ok"])
        self.assertIn("player changed", stale_bid["error"])

    def test_timer_closes_after_arrival_grace_then_keeps_two_second_intermission(self):
        created = self.create_room()
        with server._rooms_lock:
            room = server._rooms[created["code"]]
            room["status"] = "live"
            room["current_player"] = room["players"][0]
            room["deadline"] = 100
            room["turn_id"] += 1
            turn_id = room["turn_id"]

        current_time = [99.9]

        def advance_clock(_seconds):
            current_time[0] += 0.6

        with patch.object(server.time, "time", side_effect=lambda: current_time[0]):
            with patch.object(server.socketio, "sleep", side_effect=advance_clock):
                with patch.object(server.socketio, "start_background_task"):
                    server._timer_worker(created["code"], turn_id)

        with server._rooms_lock:
            room = server._rooms[created["code"]]
            self.assertEqual(room["status"], "closed")
            self.assertAlmostEqual(room["advance_deadline"], 102.1)

    def test_room_lookup_and_catalogs_are_separate(self):
        current = self.create_room()
        response = self.flask_client.get(f"/api/rooms/{current['code']}")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json["mode_id"], "ipl_current")

        counts = {mode: len(server.MODES[mode]["players"]) for mode in server.MODES}
        self.assertEqual(set(counts), {"ipl_current", "ipl_legends", "odi", "test"})
        self.assertEqual(counts, {
            "ipl_current": 250,
            "ipl_legends": 249,
            "odi": 250,
            "test": 250,
        })
        config = self.flask_client.get("/api/config").json
        self.assertEqual(
            {mode["id"]: mode["player_count"] for mode in config["modes"]},
            counts,
        )
        current_names = {
            player["name"] for player in server.MODES["ipl_current"]["players"]
        }
        self.assertIn("T. Natarajan", current_names)
        self.assertIn("M. Siddharth", current_names)
        self.assertNotEqual(
            {player["id"] for player in server.MODES["ipl_current"]["players"]},
            {player["id"] for player in server.MODES["ipl_legends"]["players"]},
        )

    def test_player_catalogs_are_available_without_joining_a_room(self):
        expected_counts = {
            "ipl_current": 250,
            "ipl_legends": 249,
            "odi": 250,
            "test": 250,
        }
        for mode_id, expected_count in expected_counts.items():
            with self.subTest(mode_id=mode_id):
                response = self.flask_client.get(f"/api/catalog/{mode_id}")
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.json["mode_id"], mode_id)
                self.assertEqual(response.json["player_count"], expected_count)
                self.assertEqual(len(response.json["players"]), expected_count)
                self.assertTrue(all(
                    {"id", "name", "country", "flag", "role", "base_price", "auction_set"}
                    <= player.keys()
                    for player in response.json["players"]
                ))

        invalid = self.flask_client.get("/api/catalog/not-a-category")
        self.assertEqual(invalid.status_code, 404)


if __name__ == "__main__":
    unittest.main()
