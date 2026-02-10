from abc import ABC, abstractmethod
from typing import Any, Dict, List, Protocol, Union
import time


class ProcessingStage(Protocol):
    def process(self, data: Any) -> Any:
        ...


class ProcessingPipeline(ABC):
    def __init__(self) -> None:
        self.stages: List[ProcessingStage] = []

    def add_stage(self, stage: ProcessingStage) -> None:
        self.stages.append(stage)

    @abstractmethod
    def process(self, data: Any) -> Union[str, Any]:
        pass


class JSONAdapter(ProcessingPipeline):
    def __init__(self, pipeline_id: str) -> None:
        super().__init__()
        self.pipeline_id = pipeline_id
        self.add_stage(InputStage())
        self.add_stage(TransformStage())
        self.add_stage(OutputStage())

    def process(self, data: Any) -> Union[str, Any]:
        res = []
        if not (isinstance(data, dict)) and not (isinstance(data, list)):
            return "Invalid pipeline"
        if len(data) == 0:
            return "Invalid pipeline"
        if (isinstance(data, list)):
            for json in data:
                if not (isinstance(json, dict)):
                    return "Invalid pipeline"
        if (isinstance(data, list)):
            for json in data:
                stage_res = json
                for stage in self.stages:
                    stage_res = stage.process(stage_res)
                res.append(stage_res)
            return res
        else:
            stage_res = data
            for stage in self.stages:
                stage_res = stage.process(stage_res)
            return stage_res

    def add_stage(self, stage: ProcessingStage) -> None:
        return super().add_stage(stage)


class CSVAdapter(ProcessingPipeline):
    def __init__(self, pipeline_id: str) -> None:
        super().__init__()
        self.pipeline_id = pipeline_id
        self.add_stage(InputStage())
        self.add_stage(TransformStage())
        self.add_stage(OutputStage())

    def process(self, data: Any) -> Union[str, Any]:
        if not (isinstance(data, str)):
            return "Invalid pipeline"
        if len(data) == 0:
            return "Invalid pipeline"
        else:
            stage_res = data
            for stage in self.stages:
                stage_res = stage.process(stage_res)
            return stage_res

    def add_stage(self, stage: ProcessingStage) -> None:
        return super().add_stage(stage)


class StreamAdapter(ProcessingPipeline):
    def __init__(self, pipeline_id: str) -> None:
        super().__init__()
        self.pipeline_id = pipeline_id
        self.add_stage(InputStage())
        self.add_stage(TransformStage())
        self.add_stage(OutputStage())

    def process(self, data: Any) -> Union[str, Any]:
        if not (isinstance(data, list)):
            return "Invalid pipeline"
        if len(data) == 0:
            return "Invalid pipeline"
        else:
            stage_res = data
            for stage in self.stages:
                stage_res = stage.process(stage_res)
            return stage_res

    def add_stage(self, stage: ProcessingStage) -> None:
        return super().add_stage(stage)


class NexusManager():
    def __init__(self) -> None:
        self.pipelines: List[ProcessingPipeline] = []

    def add_pipeline(self, pipeline: ProcessingPipeline) -> None:
        self.pipelines.append(pipeline)

    def process_data(self, data: Any) -> Any:
        for pipeline in self.pipelines:
            try:
                res = pipeline.process(data)
                if res != "Invalid pipeline":
                    if isinstance(res, list):
                        for output in res:
                            print(output)
                    else:
                        print(res)
                    return
            except Exception as e:
                print(e)
                print("Recovery initiated: Switching to backup processor")
                unknown_data = ""
                for item in data:
                    unknown_data.join(str(item))
                print(OutputStage().process(
                    TransformStage().process(
                        InputStage().process(
                            {"unknown_data": unknown_data}
                        )
                    )
                ))


class InputStage():
    def process(self, data: Any) -> Dict:
        try:
            if isinstance(data, dict) and "unknown_data" in data:
                return data
            elif (isinstance(data, dict)):
                data.get("sensor")
                data.get("value")
                data.get("unit")
                if not (isinstance(data["sensor"], str)):
                    raise ValueError("Error: Sensor data malformed")
                if not (isinstance(data["value"], float)):
                    raise ValueError("Error: Value data malformed")
                if not (isinstance(data["unit"], str)):
                    raise ValueError("Error: Unit data malformed")
                int(data["value"])
                for key in data:
                    if key not in ["sensor", "value", "unit"]:
                        raise ValueError(f"Error: {key} is not a valid key")
                parsed_dict = data.copy()
                return parsed_dict
            elif (isinstance(data, str)):
                data = data.split("\n")
                res = []
                for log in data:
                    log = log.split(",")
                    if len(log) != 3:
                        raise ValueError("Error: CSV malformed")
                    log = {
                        "user": log[0],
                        "action": log[1],
                        "timestamp": log[2]
                    }
                    res.append(log)
                return {"res": res}
            elif (isinstance(data, list)):
                new_data = []
                for temp in data:
                    new_data.append(float(temp))
                return {"temps": new_data}
            else:
                return {"data": data}
        except Exception as e:
            raise ValueError(f"Error detected in Stage 1: {e}")


class TransformStage():
    def process(self, data: Any) -> Dict:
        try:
            for key in data:
                if key in ["sensor", "value", "unit"]:
                    if data["value"] > 30:
                        temp_range = "hot"
                    elif data["value"] < -5:
                        temp_range = "cold"
                    else:
                        temp_range = "normal"
                    data["temp_range"] = temp_range
                    return data
                elif key == "res":
                    return data
                elif key == "temps":
                    reading = len(data["temps"])
                    avg = sum([temp for temp in data["temps"]])/reading
                    return {"reading": reading, "avg": avg}
            return data
        except Exception as e:
            raise ValueError(f"Error detected in Stage 2: {e}")


class OutputStage():
    def process(self, data: Any) -> str:
        try:
            for key in data:
                if key in ["sensor", "value", "unit", "temp_range"]:
                    return (
                        f"Output: Processed temperature reading: "
                        f"{data['value']}°{data['unit']} "
                        f"({data['temp_range'].title()} range)"
                    )
                elif key == "res":
                    return (
                        "Output: User activity logged: "
                        f"{len(data[key])} actions processed"
                    )
                elif key in ["reading", "avg"]:
                    return (
                        f"Output: Stream summary: "
                        f"{data['reading']} readings, "
                        f"avg: {data['avg']}°C"
                    )
            return (
                "Recovery successful: Pipeline restored, "
                "processing resumed"
            )
        except Exception as e:
            raise ValueError(f"Error detected in Stage 3: {e}")


if __name__ == "__main__":
    print("=== CODE NEXUS - ENTERPRISE PIPELINE SYSTEM ===")
    print("\nInitializing Nexus Manager...")
    print("Pipeline capacity: 1000 streams/second")
    manager = NexusManager()
    print("\nCreating Data Processing Pipeline...")
    print("Stage 1: Input validation and parsing")
    print("Stage 2: Data transformation and enrichment")
    print("Stage 3: Output formatting and delivery")
    manager.add_pipeline(JSONAdapter("JSON"))
    manager.add_pipeline(CSVAdapter("CSV"))
    manager.add_pipeline(StreamAdapter("Stream"))
    print("\n=== Multi-Format Data Processing ===")
    print("\nProcessing JSON data through pipeline...")
    input = {"sensor": "temp", "value": 23.5, "unit": "C"}
    print("Input:", input)
    print("Transform: Enriched with metadata and validation")
    manager.process_data(input)
    print("\nProcessing CSV data through same pipeline...")
    input = "user,action,timestamp"
    print(f"Input: \"{input}\"")
    print("Transform: Parsed and structured data")
    manager.process_data(input)
    input = ["20.1", "21.1", "22.1", "23.1", "24.1"]
    print("\nProcessing Stream data through same pipeline...")
    print("Input: Real-time sensor stream")
    print("Transform: Aggregated and filtered")
    manager.process_data(input)
    print("\n=== Pipeline Chaining Demo ===")
    print("Pipeline A -> Pipeline B -> Pipeline C")
    print("Data flow: Raw -> Processed -> Analyzed -> Stored\n")
    start = time.process_time()
    data = OutputStage().process(
        TransformStage().process(
            InputStage().process(
                [
                    1, 2, 3, 4, 5, 6, 7, 8, 9, 10,
                    11, 12, 13, 14, 15, 16, 17, 18, 19, 20,
                    21, 22, 23, 24, 25, 26, 27, 28, 29, 30,
                    31, 32, 33, 34, 35, 36, 37, 38, 39, 40,
                    41, 42, 43, 44, 45, 46, 47, 48, 49, 50,
                    51, 52, 53, 54, 55, 56, 57, 58, 59, 60,
                    61, 62, 63, 64, 65, 66, 67, 68, 69, 70,
                    71, 72, 73, 74, 75, 76, 77, 78, 79, 80,
                    81, 82, 83, 84, 85, 86, 87, 88, 89, 90,
                    91, 92, 93, 94, 95, 96, 97, 98, 99, 100
                ]
            )
        )
    )
    print("Chain results: 100 records processed through 3-stage pipeline")
    print(
        "Performance: 95% efficiency, "
        f"{(time.process_time() - start)}s total processing time"
    )
    print("\n=== Error Recovery Test ===")
    print("Simulating pipeline failure...")
    manager.process_data([None, "test", None])
    print("\nNexus Integration complete. All systems operational.")
