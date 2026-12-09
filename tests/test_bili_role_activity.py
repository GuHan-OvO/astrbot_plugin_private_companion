"""A watch lands in her own day, and a missing profile never breaks the watch."""

from datetime import datetime, timezone
from types import SimpleNamespace as NS
import unittest

from astrbot_host.native_extensions.bili.runtime import BiliRuntime
from companion_v2.foundation.refs import ScopeKind, ScopeRef


NOW = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)


def _scope():
    return ScopeRef("install-1", "qq", ScopeKind.PRIVATE, "private-1",
                    bot_id="bot-1", account_id="account-1",
                    conversation_id="conversation-1", session_id="session-1")


def _task_context():
    return NS(role_binding=NS(role=NS(subject_id="role-1")), scope=_scope(),
              key="context-key-1")


class FakeLedger:
    def __init__(self):
        self.added = []

    def add_activity(self, activity):
        self.added.append(activity)
        return activity


class BiliRoleActivityTests(unittest.TestCase):
    def runtime(self, *, application):
        controller = NS(session=NS(application=application) if application else None,
                        last_session=None)
        return BiliRuntime(NS(), {}, self.temporary.name, controller)

    def setUp(self):
        from tempfile import TemporaryDirectory

        self.temporary = TemporaryDirectory(prefix="bili-activity-")

    def tearDown(self):
        self.temporary.cleanup()

    def test_watch_becomes_a_completed_role_activity(self):
        ledger = FakeLedger()
        runtime = self.runtime(application=NS(role_life=ledger))
        activity = runtime.record_role_activity(
            _task_context(), activity_id="bili-watch:2026-12-08:BV1xx411c7mD",
            title="看了 B 站视频《标题》", summary="这条视频讲了三个步骤。", watched_at=NOW)
        self.assertIsNotNone(activity)
        self.assertEqual(len(ledger.added), 1)
        stored = ledger.added[0]
        self.assertEqual(stored.activity_id, "bili-watch:2026-12-08:BV1xx411c7mD")
        self.assertEqual(stored.role_id, "role-1")
        self.assertEqual(stored.description, "看了 B 站视频《标题》")
        self.assertEqual(stored.checkpoint, "这条视频讲了三个步骤。")
        self.assertEqual(stored.state.value, "completed")

    def test_no_profile_loaded_returns_none_instead_of_raising(self):
        runtime = self.runtime(application=None)
        self.assertIsNone(runtime.record_role_activity(
            _task_context(), activity_id="bili-watch:2026-12-08:BV1xx411c7mD",
            title="标题", summary="摘要", watched_at=NOW))

    def test_missing_task_context_returns_none(self):
        ledger = FakeLedger()
        runtime = self.runtime(application=NS(role_life=ledger))
        self.assertIsNone(runtime.record_role_activity(
            None, activity_id="bili-watch:2026-12-08:BV1xx411c7mD",
            title="标题", summary="摘要", watched_at=NOW))
        self.assertEqual(ledger.added, [])

    def test_long_text_is_bounded_to_the_ledger_limit(self):
        ledger = FakeLedger()
        runtime = self.runtime(application=NS(role_life=ledger))
        runtime.record_role_activity(
            _task_context(), activity_id="bili-watch:2026-12-08:BV1xx411c7mD",
            title="标" * 40000, summary="摘" * 40000, watched_at=NOW)
        stored = ledger.added[0]
        self.assertEqual(len(stored.description), 16384)
        self.assertEqual(len(stored.checkpoint), 16384)

    def test_application_prefers_the_live_session_over_the_last_one(self):
        live, stale = FakeLedger(), FakeLedger()
        runtime = self.runtime(application=NS(role_life=live))
        runtime.controller.last_session = NS(application=NS(role_life=stale))
        runtime.record_role_activity(
            _task_context(), activity_id="bili-watch:2026-12-08:BV1xx411c7mD",
            title="标题", summary="摘要", watched_at=NOW)
        self.assertEqual(len(live.added), 1)
        self.assertEqual(stale.added, [])
