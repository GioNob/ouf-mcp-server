import json
import unittest

from scripts.check_empty_start import CLI, POSTGRES, REQUIRED, check


def report(tests):
    for package, test in sorted(tests):
        for action in ("run", "pass"):
            yield json.dumps({"Package": package, "Test": test, "Action": action})
    for package in (CLI, POSTGRES):
        yield json.dumps({"Package": package, "Action": "pass"})


class EmptyStartEvidenceTest(unittest.TestCase):
    def test_complete(self):
        self.assertEqual(check(report(REQUIRED)), REQUIRED)

    def test_each_test_is_required_in_its_package(self):
        for package, test in REQUIRED:
            with self.subTest(test=test):
                other = CLI if package == POSTGRES else POSTGRES
                with self.assertRaises(ValueError):
                    check(report(REQUIRED - {(package, test)} | {(other, test)}))

    def test_skip_even_with_passing_parent_or_later_pass(self):
        for test in ("TestEmptyStartNative", "TestEmptyStartNative/restart"):
            with self.subTest(test=test), self.assertRaises(ValueError):
                skip = json.dumps({"Package": POSTGRES, "Test": test, "Action": "skip"})
                check([skip, *report(REQUIRED)])

    def test_invalid_or_unfinished(self):
        valid = list(report(REQUIRED))
        for lines in (
            [], valid[1:], valid[:-1], [*valid, "{"],
            [*valid, '{"Action":"fail"}'], [*valid, '{"Action":"run","Test":"extra"}'],
        ):
            with self.assertRaises(ValueError):
                check(lines)

    def test_failure_reports_location_only(self):
        test = {"Package": POSTGRES, "Test": "TestEmptyStartNative"}
        output = "    empty_start_integration_test.go:42: canary"
        with self.assertRaises(ValueError) as error:
            check([json.dumps(dict(test, Action="output", Output=output)),
                   json.dumps(dict(test, Action="fail"))])
        self.assertIn("empty_start_integration_test.go:42", str(error.exception))
        self.assertNotIn("canary", str(error.exception))
