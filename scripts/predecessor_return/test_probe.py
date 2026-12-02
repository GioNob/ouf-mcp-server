import json
from unittest import TestCase
from unittest.mock import patch

from scripts.predecessor_return import probe


class PredecessorReturnTest(TestCase):
    def setUp(self):
        self.predecessor = {"view": {"analysisId": "old", "revision": 2}, "requestId": "old-request"}
        self.candidate = {"view": {"analysisId": "new", "revision": 1}, "requestId": "new-request"}

    def test_candidate_csv_plan_matches_saved_view(self):
        with (
            patch.object(probe, "Path") as path,
            patch.object(probe, "read_analysis", return_value=(False, self.candidate["view"])),
        ):
            path.return_value.read_text.return_value = json.dumps(self.candidate)
            self.assertEqual(probe.verify_analysis("candidate", "predecessor-return"), self.candidate)

    def test_return_rejects_candidate_csv_refusal_or_changed_view(self):
        refusal = {"code": "ANALYSIS_NOT_FOUND_OR_SCOPE_CHANGED", "retryable": False}
        changed = {**self.candidate["view"], "revision": 2}
        tools = {"tools": [{"name": "source.analysis.read"}, {"name": "semantic.discovery.request"}]}
        status = {"module": "MCP", "status": "HEALTHY", "partial": False}
        for result, message in (
            ((True, refusal), "refused candidate legacy analysis.*ANALYSIS_NOT_FOUND_OR_SCOPE_CHANGED"),
            ((False, changed), "changed candidate legacy analysis"),
        ):
            with (
                self.subTest(result=result),
                patch.object(probe, "Path") as path,
                patch.object(probe, "rpc", return_value=tools),
                patch.object(probe, "request", return_value=status),
                patch.object(probe, "read_analysis", side_effect=[(False, self.predecessor["view"]), result]),
                patch.object(probe, "replay") as replay,
            ):
                path.return_value.read_text.side_effect = [json.dumps(self.predecessor), json.dumps(self.candidate)]
                with self.assertRaisesRegex(AssertionError, message):
                    probe.verify_return()
                replay.assert_called_once_with("predecessor", self.predecessor["requestId"])
