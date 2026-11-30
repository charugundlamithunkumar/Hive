"""Regression checks for menu selection and command-line dispatch."""
import io
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import main


class PipelineCliTests(unittest.TestCase):
    def test_list_shows_all_four_statuses_without_running_a_pipeline(self):
        output = io.StringIO()
        with redirect_stdout(output), patch.object(main, "run_pipeline") as run:
            main.main(["--list-pipelines"])
        for entry in ("MongoDB (implemented)", "Hive (implemented)", "Pig (implemented)", "MapReduce (implemented)"):
            self.assertIn(entry, output.getvalue())
        run.assert_not_called()

    def test_menu_reprompts_for_invalid_method_and_batch_size(self):
        fixture = Path(__file__).resolve().parent / "fixtures" / "edge_cases.log"
        output = io.StringIO()
        with redirect_stdout(output), patch("builtins.input", side_effect=["5", "Hive", "0", "10"]), \
                patch.object(main, "run_pipeline") as run:
            main.main(["--files", str(fixture)])
        run.assert_called_once_with("hive", 10, [fixture])
        self.assertIn("Choose a pipeline from the menu", output.getvalue())
        self.assertIn("batch size must be", output.getvalue())

    def test_noninteractive_mongodb_uses_default_batch_size_and_file_order(self):
        with tempfile.TemporaryDirectory() as directory:
            files = main.official_files(directory)
            for file in files:
                file.touch()
            with patch("builtins.input", side_effect=AssertionError("unexpected prompt")), \
                    patch.object(main, "run_pipeline") as run:
                main.main(["--pipeline", "mongodb", "--data-dir", directory])
            run.assert_called_once_with("mongodb", 50_000, files)

    def test_explicit_unregistered_pipeline_fails_before_file_validation(self):
        output = io.StringIO()
        with redirect_stderr(output), patch.object(main, "run_pipeline") as run, \
                patch.object(main.PipelineFactory, "is_implemented", return_value=False):
            with self.assertRaises(SystemExit) as failure:
                main.main(["--pipeline", "pig", "--files", "missing.log"])
        self.assertEqual(failure.exception.code, 2)
        self.assertIn("Pig is planned for Phase 2", output.getvalue())
        run.assert_not_called()


if __name__ == "__main__":
    unittest.main()
