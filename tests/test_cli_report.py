from __future__ import annotations

import contextlib
import io
import json
import unittest

from lens.cli import main
from lens.report import display_width, pad, render_table


class CliTests(unittest.TestCase):
    def _run(self, argv):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(io.StringIO()):
            code = main(argv)
        return code, buf.getvalue()

    def test_no_command_prints_usage_exits_2(self):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            code = main([])
        self.assertEqual(code, 2)
        self.assertIn("usage", buf.getvalue())

    def test_demo_output(self):
        code, out = self._run(["demo"])
        self.assertEqual(code, 0)
        for needle in ("already_pending", "stale", "state_restored=True",
                       "live_requeue_pending=True", "closed"):
            self.assertIn(needle, out)
        self.assertIn("第 10 步", out)

    def test_fuzz_cli_ok(self):
        code, out = self._run(["fuzz", "--seeds", "8", "--steps", "100"])
        self.assertEqual(code, 0)
        self.assertIn("失败数", out)
        self.assertIn("OK", out)

    def test_break_cli_catches_all_three_guards(self):
        code, out = self._run(["break", "--seeds", "200", "--steps", "200"])
        self.assertEqual(code, 0, out)
        self.assertIn("3/3", out)
        for guard in ("disarm_on_withdraw", "stale_guard", "closed_rollback"):
            self.assertIn(guard, out)

    def test_bench_cli_ok(self):
        code, out = self._run(["bench", "--cycles", "200", "--seeds", "4", "--steps", "60"])
        self.assertEqual(code, 0)
        self.assertIn("µs/op", out)


class ReportTests(unittest.TestCase):
    def test_display_width_cjk(self):
        self.assertEqual(display_width("abc"), 3)
        self.assertEqual(display_width("中文"), 4)
        self.assertEqual(display_width("中a1"), 4)
        self.assertEqual(display_width(""), 0)

    def test_pad_alignment(self):
        self.assertEqual(pad("中文", 6, "left"), "中文  ")
        self.assertEqual(pad("中文", 6, "right"), "  中文")
        self.assertEqual(pad("ab", 4, "center"), " ab ")

    def test_render_table_columns_align_by_display_width(self):
        table = render_table(
            ["指标", "值"],
            [["中文行", "12"], ["ascii", "中中中"]],
            ["left", "right"],
        )
        lines = table.splitlines()
        self.assertEqual(len(lines), 4)
        # every rendered line occupies the same display width once rstripped
        widths = {display_width(line) for line in lines}
        self.assertEqual(len(widths), 1, (widths, lines))

    def test_render_table_empty_rows(self):
        table = render_table(["A", "B"], [])
        self.assertEqual(len(table.splitlines()), 2)


if __name__ == "__main__":
    unittest.main()
