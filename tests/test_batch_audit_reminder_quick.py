#!/usr/bin/env python3
"""Tests for batch audit + dead-letter replay, reminders, quick commands
(2026-12-27): a claimed-then-vanished batch must be provable and
replayable; a due reminder fires via proactive push and a failure is
reported, never silent; quick commands are exact-match only.
"""
import contextlib
import io
import json
import os
import shutil
import sys
import tempfile
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
DATA_DIR = tempfile.mkdtemp(prefix="ilink-test-audit-")
os.environ["ILINK_DATA_DIR"] = DATA_DIR
import ilink  # noqa: E402


def _pin_paths():
    ilink.BRIDGE = DATA_DIR
    ilink.BATCH_AUDIT_FILE = os.path.join(DATA_DIR, "batch_audit.jsonl")
    ilink.DEADLETTER_DIR = os.path.join(DATA_DIR, "deadletter")
    ilink.REMINDERS_FILE = os.path.join(DATA_DIR, "reminders.json")
    ilink.REMINDER_STATE_FILE = os.path.join(DATA_DIR, "reminder_state.json")
    ilink.QUICK_COMMANDS_FILE = os.path.join(DATA_DIR, "quick-commands.json")
    ilink.CONTACTS_FILE = os.path.join(DATA_DIR, "contacts.json")


_pin_paths()


def _run(fn, *args):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        rc = fn(*args)
    return rc, buf.getvalue()


class Base(unittest.TestCase):
    def setUp(self):
        _pin_paths()
        self.state = tempfile.mkdtemp(prefix="ilink-test-state-")
        self._prev_state_env = os.environ.get("ILINK_HOOK_STATE_DIR")
        os.environ["ILINK_HOOK_STATE_DIR"] = self.state
        for name in os.listdir(DATA_DIR):
            path = os.path.join(DATA_DIR, name)
            if os.path.isdir(path):
                shutil.rmtree(path)
            else:
                os.unlink(path)

    def tearDown(self):
        shutil.rmtree(self.state, ignore_errors=True)
        # Do not leak env/module pins into later test files.
        if self._prev_state_env is None:
            os.environ.pop("ILINK_HOOK_STATE_DIR", None)
        else:
            os.environ["ILINK_HOOK_STATE_DIR"] = self._prev_state_env

    def _queue(self, name, msgs):
        path = os.path.join(self.state, name)
        with open(path, "w") as f:
            json.dump({"msgs": msgs}, f)
        return path


class BatchAuditTests(Base):
    MSGS = [{"message_id": "m1", "from_user_id": "owner",
             "text": "hello"}]

    def test_land_claim_done_lifecycle(self):
        pending = self._queue("ilink-pending.json", self.MSGS)
        rc, out = _run(ilink.cmd_batch_audit,
                       ["ilink.py", "batch-audit", "land", pending])
        self.assertEqual(rc, 0)
        batch_id = out.strip().split(":")[1]
        self.assertTrue(os.path.exists(
            os.path.join(ilink.DEADLETTER_DIR, batch_id + ".json")))
        proc = self._queue("ilink-processing.json", self.MSGS)
        _run(ilink.cmd_batch_audit,
             ["ilink.py", "batch-audit", "claim", proc])
        rc, out = _run(ilink.cmd_batch_audit,
                       ["ilink.py", "batch-audit", "done", proc])
        self.assertEqual(rc, 0)
        self.assertFalse(os.path.exists(
            os.path.join(ilink.DEADLETTER_DIR, batch_id + ".json")))
        events = [e["event"] for e in ilink._batch_audit_events()]
        self.assertEqual(events, ["landed", "claimed", "done"])

    def test_sweep_replays_stranded_batch(self):
        pending = self._queue("ilink-pending.json", self.MSGS)
        ilink.batch_audit_land(self.MSGS)
        os.unlink(pending)  # claimed, then vanished without done
        rc, out = _run(ilink.cmd_batch_audit,
                       ["ilink.py", "batch-audit", "sweep",
                        "--max-age", "0"])
        self.assertEqual(rc, 0)
        self.assertIn("DEADLETTER_REPLAYED:", out)
        self.assertEqual(ilink._read_queue_msgs(pending), self.MSGS)

    def test_sweep_skips_live_and_young_batches(self):
        pending = self._queue("ilink-pending.json", self.MSGS)
        ilink.batch_audit_land(self.MSGS)
        rc, out = _run(ilink.cmd_batch_audit,
                       ["ilink.py", "batch-audit", "sweep",
                        "--max-age", "0"])
        self.assertEqual(out, "")  # still in pending: live
        os.unlink(pending)
        rc, out = _run(ilink.cmd_batch_audit,
                       ["ilink.py", "batch-audit", "sweep"])
        self.assertEqual(out, "")  # inside grace window

    def test_sweep_stops_after_max_replays(self):
        pending = self._queue("ilink-pending.json", self.MSGS)
        ilink.batch_audit_land(self.MSGS)
        for _ in range(ilink.DEADLETTER_MAX_REPLAYS):
            os.unlink(pending)
            _run(ilink.cmd_batch_audit,
                 ["ilink.py", "batch-audit", "sweep", "--max-age", "0"])
        os.unlink(pending)
        rc, out = _run(ilink.cmd_batch_audit,
                       ["ilink.py", "batch-audit", "sweep",
                        "--max-age", "0"])
        self.assertIn("DEADLETTER_STUCK:", out)
        self.assertFalse(os.path.exists(pending))


class ReminderTests(Base):
    def setUp(self):
        super().setUp()
        with open(os.path.join(DATA_DIR, "owner.json"), "w") as f:
            json.dump({"owner_id": "owner1", "owner_ids": ["owner1"]}, f)
        with open(ilink.CONTACTS_FILE, "w") as f:
            json.dump({"owner1": {"context_token": "x",
                                  "updated_at": int(time.time())}}, f)

    def test_add_list_cancel(self):
        due = int(time.time()) + 3600
        rc, out = _run(ilink.cmd_reminder,
                       ["ilink.py", "reminder", "add", str(due), "开会"])
        self.assertEqual(rc, 0)
        rid = out.strip().split(":")[1]
        rc, out = _run(ilink.cmd_reminder, ["ilink.py", "reminder", "list"])
        self.assertIn("开会", out)
        rc, out = _run(ilink.cmd_reminder,
                       ["ilink.py", "reminder", "cancel", rid])
        self.assertEqual(rc, 0)
        rc, out = _run(ilink.cmd_reminder, ["ilink.py", "reminder", "list"])
        self.assertIn("REMINDERS_NONE", out)

    def test_fire_sends_due_and_marks_done(self):
        due = int(time.time()) - 10
        _run(ilink.cmd_reminder,
             ["ilink.py", "reminder", "add", str(due), "喝水"])
        with mock.patch.object(ilink, "cmd_proactive",
                               return_value=0) as push:
            rc, out = _run(ilink.cmd_reminder,
                           ["ilink.py", "reminder", "fire"])
        self.assertIn("REMINDER_SENT:", out)
        self.assertIn("喝水", push.call_args[0][1])
        self.assertEqual(ilink._load_reminders()[0]["status"], "done")

    def test_fire_failure_reported_and_retried_after_chat(self):
        due = int(time.time()) - 10
        _run(ilink.cmd_reminder,
             ["ilink.py", "reminder", "add", str(due), "交报告"])
        with mock.patch.object(ilink, "cmd_proactive", return_value=1):
            rc, out = _run(ilink.cmd_reminder,
                           ["ilink.py", "reminder", "fire"])
        self.assertIn("REMINDER_FAILED:", out)
        self.assertIn("交报告", out)  # text rides along for main chat
        # No newer inbound chat: no retry hammering.
        with mock.patch.object(ilink, "cmd_proactive",
                               return_value=0) as push:
            _run(ilink.cmd_reminder, ["ilink.py", "reminder", "fire"])
        push.assert_not_called()
        # Owner chats again (context_token refreshed): retry fires.
        with open(ilink.CONTACTS_FILE, "w") as f:
            json.dump({"owner1": {"context_token": "y",
                                  "updated_at": int(time.time()) + 5}}, f)
        with mock.patch.object(ilink, "cmd_proactive", return_value=0):
            rc, out = _run(ilink.cmd_reminder,
                           ["ilink.py", "reminder", "fire"])
        self.assertIn("REMINDER_SENT:", out)

    def test_context_token_aging_warns_once(self):
        due = int(time.time()) + 86400
        _run(ilink.cmd_reminder,
             ["ilink.py", "reminder", "add", str(due), "明天事"])
        old = int(time.time()) - 21 * 3600
        with open(ilink.CONTACTS_FILE, "w") as f:
            json.dump({"owner1": {"context_token": "x",
                                  "updated_at": old}}, f)
        with mock.patch.object(ilink, "cmd_proactive",
                               return_value=0) as push:
            rc, out = _run(ilink.cmd_reminder,
                           ["ilink.py", "reminder", "fire"])
            self.assertIn("CONTEXT_TOKEN_AGING:21h:warned", out)
            rc, out = _run(ilink.cmd_reminder,
                           ["ilink.py", "reminder", "fire"])
            self.assertEqual(out, "")  # once per token generation
        self.assertEqual(push.call_count, 1)


class QuickTests(Base):
    def test_exact_match_only(self):
        with open(ilink.QUICK_COMMANDS_FILE, "w") as f:
            json.dump({"状态": {"cmd": ["python3", "-c",
                                        "print('all good')"]}}, f)
        rc, out = _run(ilink.cmd_quick, ["ilink.py", "quick", "状态"])
        self.assertEqual((rc, out.strip()), (0, "all good"))
        rc, out = _run(ilink.cmd_quick, ["ilink.py", "quick", "状态如何"])
        self.assertEqual(rc, 3)
        self.assertIn("QUICK_NO_MATCH", out)

    def test_no_config_no_match(self):
        rc, out = _run(ilink.cmd_quick, ["ilink.py", "quick", "签到"])
        self.assertEqual(rc, 3)


if __name__ == "__main__":
    unittest.main()
