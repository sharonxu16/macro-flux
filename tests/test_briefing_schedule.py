import unittest
from datetime import datetime, timezone, timedelta

from briefing_schedule import select_briefing


HKT = timezone(timedelta(hours=8))


class BriefingScheduleTests(unittest.TestCase):
    def test_blank_schedule_uses_afternoon_after_noon_hkt(self):
        result = select_briefing(
            event_name="schedule",
            schedule="",
            now_hkt=datetime(2026, 9, 30, 17, 35, tzinfo=HKT),
        )

        self.assertEqual(result["label"], "afternoon")
        self.assertEqual(result["target_date"], "2026-09-30")
        self.assertEqual(result["selection_reason"], "hkt_time_fallback")

    def test_blank_schedule_uses_morning_before_noon_hkt(self):
        result = select_briefing(
            event_name="schedule",
            schedule="",
            now_hkt=datetime(2026, 9, 30, 8, 5, tzinfo=HKT),
        )

        self.assertEqual(result["label"], "morning")
        self.assertEqual(result["target_date"], "2026-09-30")

    def test_known_afternoon_schedule_is_explicit(self):
        result = select_briefing(
            event_name="schedule",
            schedule="35 9 * * *",
            now_hkt=datetime(2026, 9, 30, 17, 35, tzinfo=HKT),
        )

        self.assertEqual(result["label"], "afternoon")
        self.assertEqual(result["selection_reason"], "known_afternoon_schedule")

    def test_delayed_schedules_do_not_start_todays_unfinished_window(self):
        cases = [
            ("43 2 * * *", datetime(2026, 12, 16, 6, 5, tzinfo=HKT), "morning", "08:00"),
            ("35 9 * * *", datetime(2026, 12, 15, 14, 57, tzinfo=HKT), "afternoon", "17:30"),
            ("30 11 * * *", datetime(2026, 12, 12, 12, 25, tzinfo=HKT), "afternoon", "17:30"),
        ]
        for cron, now_hkt, mode, cutoff in cases:
            with self.subTest(cron=cron):
                result = select_briefing(event_name="schedule", schedule=cron, now_hkt=now_hkt)
                self.assertEqual(result["label"], mode)
                self.assertEqual(result["target_date"], now_hkt.date().isoformat())
                self.assertEqual(result["window_to"], f"{now_hkt.date()} {cutoff}")
                self.assertEqual(result["window_ready"], "false")

    def test_cutoff_boundaries_with_known_and_blank_schedules(self):
        cases = [
            ("5 0 * * *", datetime(2026, 12, 16, 8, 0, tzinfo=HKT)),
            ("35 9 * * *", datetime(2026, 12, 16, 17, 30, tzinfo=HKT)),
        ]
        for cron, cutoff in cases:
            for schedule in (cron, ""):
                for offset, ready in ((-1, "false"), (0, "true"), (1, "true")):
                    with self.subTest(cron=cron, schedule=schedule, offset=offset):
                        result = select_briefing(
                            event_name="schedule",
                            schedule=schedule,
                            now_hkt=cutoff + timedelta(seconds=offset),
                        )
                        self.assertEqual(result["window_ready"], ready)

    def test_dispatches_cannot_start_future_windows(self):
        now_hkt = datetime(2026, 12, 16, 7, 30, tzinfo=HKT)
        for event, fields in (("repository_dispatch", {"dispatch_type": "morning"}),
                              ("workflow_dispatch", {"manual_type": "afternoon"})):
            with self.subTest(event=event):
                result = select_briefing(event_name=event, now_hkt=now_hkt, **fields)
                self.assertEqual(result["window_ready"], "false")

    def test_delayed_afternoon_can_backfill_a_closed_window_after_midnight(self):
        result = select_briefing(
            event_name="schedule",
            schedule="30 11 * * *",
            now_hkt=datetime(2026, 12, 16, 1, 0, tzinfo=HKT),
        )

        self.assertEqual(result["target_date"], "2026-12-15")
        self.assertEqual(result["window_ready"], "true")

    def test_repository_dispatch_keeps_explicit_report_id(self):
        result = select_briefing(
            event_name="repository_dispatch",
            dispatch_type="morning",
            dispatch_date="2026-09-29",
            now_hkt=datetime(2026, 9, 30, 17, 35, tzinfo=HKT),
        )

        self.assertEqual(result["label"], "morning")
        self.assertEqual(result["target_date"], "2026-09-29")
        self.assertEqual(result["window_ready"], "true")

    def test_workflow_dispatch_keeps_explicit_report_id(self):
        result = select_briefing(
            event_name="workflow_dispatch",
            manual_type="afternoon",
            manual_date="2026-09-28",
            now_hkt=datetime(2026, 9, 30, 17, 35, tzinfo=HKT),
        )

        self.assertEqual(result["label"], "afternoon")
        self.assertEqual(result["target_date"], "2026-09-28")
        self.assertEqual(result["window_ready"], "true")


if __name__ == "__main__":
    unittest.main()
