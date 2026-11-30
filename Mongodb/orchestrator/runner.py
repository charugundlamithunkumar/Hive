"""Strategy + Factory: the orchestrator only talks to this interface."""
from abc import ABC, abstractmethod
from importlib import import_module

PIPELINE_LABELS = {
    "mongodb": "MongoDB",
    "mapreduce": "MapReduce",
    "pig": "Pig",
    "hive": "Hive",
}
PIPELINES = tuple(PIPELINE_LABELS)
_RUNNER_IMPORTS = {
    "mongodb": ("pipelines.mongodb.runner", "MongoRunner"),
    "mapreduce": ("nasa_mapreduce.runner", "MapReduceRunner"),
    "pig": ("nasa_pig.runner", "PigRunner"),
    "hive": ("nasa_hive.runner", "HiveRunner"),
}
_PACKAGE_PATHS = {"nasa_hive": "../Hive", "nasa_pig": "../Pig", "nasa_mapreduce": "../Mapreduce/MapReduce"}
QUERY_NAMES = ("q1_daily_traffic", "q2_top_resources", "q3_hourly_errors")


class PipelineRunner(ABC):
    name = "abstract"

    def __init__(self, cfg, batch_size):
        self.cfg = cfg
        self.batch_size = batch_size

    @abstractmethod
    def prepare(self):
        """Connect / reset working state. NOT timed."""

    @abstractmethod
    def load_input(self, files):
        """Hand the unchanged raw lines to the backend (Jul95 then Aug95).
        Returns the number of lines read."""

    @abstractmethod
    def parse_and_batch(self):
        """Parse inside the backend and return per-batch statistics:
        [{'batch_id', 'record_count', 'malformed_count'}, ...]."""

    @abstractmethod
    def run_query(self, query_name):
        """Return the rows of one mandatory query as a list of dicts
        (exact output columns of the assignment)."""

    def close(self):
        """Release connections."""


class PipelineFactory:
    @staticmethod
    def is_implemented(name):
        return name in _RUNNER_IMPORTS

    @staticmethod
    def resolve(name):
        if name not in PIPELINE_LABELS:
            raise ValueError("unknown pipeline '%s'" % name)
        if not PipelineFactory.is_implemented(name):
            raise NotImplementedError(f"{PIPELINE_LABELS[name]} is planned for Phase 2.")

        module, class_name = _RUNNER_IMPORTS[name]
        try:
            runner_class = getattr(import_module(module), class_name)
        except ModuleNotFoundError as exc:
            if exc.name in _PACKAGE_PATHS:
                raise RuntimeError(f"From Mongodb/, run python -m pip install -e {_PACKAGE_PATHS[exc.name]}") from exc
            if exc.name == "pymongo":
                raise RuntimeError("Install the Project dependencies with: "
                                   "python -m pip install -r requirements.txt") from exc
            raise
        return runner_class

    @staticmethod
    def create(name, cfg, batch_size):
        return PipelineFactory.resolve(name)(cfg, batch_size)
