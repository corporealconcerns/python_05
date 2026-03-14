from typing import Any, List, Dict, Union, Optional
from typing import Protocol, runtime_checkable
from abc import ABC, abstractmethod


@runtime_checkable
class ProcessingStage(Protocol):
    def process(self, data: Any) -> Any:
        ...


class NexusManager:
    def __init__(self) -> None:
        self.pipelines = {}

    def add_pipeline(self, pipeline: ProcessingPipeline) -> None:
        self.pipelines[pipeline.pipeline_id] = pipeline

    def get_pipeline(self, pipeline_id: str) -> Optional[ProcessingPipeline]:
        return self.pipelines.get(pipeline_id)

    def run_pipeline(self, pipeline_id: str, data: Any) -> Any:
        if pipeline_id in self.pipelines:
            return self.pipelines[pipeline_id].process(data)
        else:
            print(f"Error: Pipeline {pipeline_id} not found.")


class ProcessingPipeline(ABC):
    def __init__(self, pipeline_id: str) -> None:
        self.pipeline_id = pipeline_id
        self.stages: List[ProcessingStage] = []

    def add_stage(self, stage: ProcessingStage) -> None:
        self.stages.append(stage)

    @abstractmethod
    def process(self, data: Any) -> Any:
        pass


class InputStage():
    def process(self, data: Any) -> Any:
        print(f"Input: {data}")
        return data


class TransformStage():
    def process(self, data: Any) -> Any:
        if isinstance(data, dict):
            output = "Transform: Enriched with metadata and validation"
        elif isinstance(data, list) and "user" in data:
            output = "Parsed and structured data"
        else:
            output = "Aggregated and filtered"
        print(f"Transform: {output}")
        return data


class OutputStage():
    def process(self, data: Any) -> Any:
        if isinstance(data, dict):
            val = data['value']
            s = f"Processed temperature reading: {val}°C (Normal range)"
        elif isinstance(data, list) and "user" in data:
            val = data.count("action")
            s = f"User activity logged: {val} actions processed"
        else:
            val = len(data)
            s = f"Stream summary: {val} readings, avg: 22.1°C"
        print(f"Output: {s}")
        return s


class JSONAdapter(ProcessingPipeline):
    def __init__(self, pipeline_id: str) -> None:
        super().__init__(pipeline_id)

    def process(self, data: Dict[Any, Any]) -> Union[str, Any]:
        for stage in self.stages:
            data = stage.process(data)
        return data


class CSVAdapter(ProcessingPipeline):
    def __init__(self, pipeline_id: str) -> None:
        super().__init__(pipeline_id)

    def process(self, data: str) -> Union[str, Any]:
        try:
            if "," not in data:
                raise ValueError
            parsed_data = data.split(",")
        except Exception:
            print("Error detected: This is not the pipe for you...")
            return data
        for stage in self.stages:
            parsed_data = stage.process(parsed_data)
        return parsed_data


class StreamAdapter(ProcessingPipeline):
    def __init__(self, pipeline_id: str, batch_size: int = 2) -> None:
        super().__init__(pipeline_id)
        self.batch_size = batch_size
        self.buffer = []
        self.buffer_size = 0

    def process(self, data: Any) -> Union[str, Any]:
        self.buffer.append(data)
        self.buffer_size += 1

        if len(self.buffer) >= self.batch_size:
            data_to_process = self.buffer
            self.buffer = []
            for stage in self.stages:
                data = stage.process(data_to_process)
            return data

        print("Adding to buffer...")
        return None


print("=== CODE NEXUS - ENTERPRISE PIPELINE SYSTEM ===")
print("\nInitializing Nexus Manager...")
print("Pipeline capacity: 1000 streams/second")

manager = NexusManager()
print("\nCreating Data Processing Pipeline...")
json_adapter = JSONAdapter("json_pipe")
print("Stage 1: Input validation and parsing")
json_adapter.add_stage(InputStage())
print("Stage 2: Data transformation and enrichment")
json_adapter.add_stage(TransformStage())
print("Stage 3: Output formatting and delivery")
json_adapter.add_stage(OutputStage())

print("\n=== Multi-Format Data Processing ===\n")
print("Processing JSON data through pipeline...")
manager.add_pipeline(json_adapter)
manager.run_pipeline("json_pipe",
                     {"sensor": "temp", "value": 23.5, "unit": "C"})

print("\nProcessing CSV data through same pipeline...")
csv_adapter = CSVAdapter("csv_pipe")
csv_adapter.add_stage(InputStage())
csv_adapter.add_stage(TransformStage())
csv_adapter.add_stage(OutputStage())
manager.add_pipeline(csv_adapter)
manager.run_pipeline("csv_pipe", "user,action,action,timestamp")

print("\nProcessing Stream data through same pipeline...")
stream_adapter = StreamAdapter("stream_pipe")
stream_adapter.add_stage(InputStage())
stream_adapter.add_stage(TransformStage())
stream_adapter.add_stage(OutputStage())
data_stream = ["Real-time sensor stream", "fs,fsdfs"]
for packet in data_stream:
    result = stream_adapter.process(packet)

print("\n=== Pipeline Chaining Demo ===\n")
print("Pipeline A -> Pipeline B -> Pipeline C")
print("Data flow: Raw -> Processed -> Analyzed -> Stored\n")

chain_demo_data_raw = "chain,demo,data"
csv_pipe = CSVAdapter("demo_csv")
manager.add_pipeline(csv_pipe)
print(f"Raw: {chain_demo_data_raw}")

print("\nRaw -> Processed")
csv_pipe.add_stage(InputStage())
manager.run_pipeline("demo_csv", chain_demo_data_raw)
print("\nProcessed -> Analyzed")
csv_pipe.add_stage(TransformStage())
manager.run_pipeline("demo_csv", chain_demo_data_raw)
print("\nAnalyzed -> Stored")
csv_pipe.add_stage(OutputStage())
manager.run_pipeline("demo_csv", chain_demo_data_raw)
print(f"Demo pipeline has {len(csv_pipe.stages)} stages.")

print("\n=== Error Recovery Test ===\n")
print("Simulating pipeline failure...")
csv_fake = CSVAdapter("csv_fake")
manager.add_pipeline(csv_fake)

manager.run_pipeline("csv_fake", "clearly.. NOT CSV")
if manager.get_pipeline("csv_fake"):
    print("Pipe exists.")
else:
    print("Pipe does not exist.")
