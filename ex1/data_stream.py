from abc import ABC, abstractmethod
from typing import Any, Dict, List, Optional, Union


class DataStream(ABC):
    @abstractmethod
    def process_batch(self, data_batch: List[Any]) -> str:
        pass

    def filter_data(self, data_batch: List[Any],
                    criteria: Optional[str] = None) -> List[Any]:
        if criteria is None:
            return data_batch
        return [data for data in data_batch if criteria in data]

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        return {"data_len": len(data_batch)}


class SensorStream(DataStream):
    def __init__(self, stream_id: str) -> None:
        self.stream_id = stream_id
        self.avg_temp = 0
        self.data_nbr = 0

    def process_batch(self, data_batch: List[Any]) -> str:
        try:
            data = self.filter_data(data_batch, "temp")
            self.avg_temp = sum(
                [float(temp.split(':')[1]) for temp in data])/len(data)
            self.data_nbr = len(data_batch)
            nb = self.data_nbr
            avg = self.avg_temp
            return (
                f"Sensor analysis: {nb} readings processed, "
                f"avg temp: {avg:.1f}°C"
            )
        except Exception as e:
            raise ValueError("Error:", e)

    def filter_data(self, data_batch: List[Any],
                    criteria: Optional[str] = None) -> List[Any]:
        return super().filter_data(data_batch, criteria)

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        return {"avg": self.avg_temp, "nbr": self.data_nbr}


class TransactionStream(DataStream):
    def __init__(self, stream_id: str) -> None:
        self.stream_id = stream_id
        self.net_flow = 0
        self.data_nbr = 0

    def process_batch(self, data_batch: List[Any]) -> str:
        try:
            self.net_flow = sum(
                [
                    int(op.split(':')[1])
                    if op.split(':')[0] == "buy"
                    else -int(op.split(':')[1]) for op in data_batch
                ]
            )
            self.data_nbr = len(data_batch)
            sign = ""
            if self.net_flow > 0:
                sign = "+"
            nbr = self.data_nbr
            nf = self.net_flow
            return (
                    f"Transaction analysis: {nbr} "
                    f"operations, net flow: {sign}{nf} units"
            )
        except Exception as e:
            raise ValueError("Error:", e)

    def filter_data(self, data_batch: List[Any],
                    criteria: Optional[str] = None) -> List[Any]:
        if criteria is None:
            return data_batch
        elif '<' in criteria:
            filtered_tab = [
                int(data.split(":")[1])
                for data in data_batch
                if int(data.split(":")[1]) < int(criteria[1:])
            ]
            return filtered_tab
        else:
            filtered_tab = [
                int(data.split(":")[1])
                for data in data_batch
                if int(data.split(":")[1]) > int(criteria[1:])
            ]
            return filtered_tab

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        return {"net_flow": self.net_flow, "nbr": self.data_nbr}


class EventStream(DataStream):
    def __init__(self, stream_id: str) -> None:
        self.stream_id = stream_id
        self.errors = 0

    def process_batch(self, data_batch: List[Any]) -> str:
        try:
            self.errors = len(
                [event for event in data_batch if event == "error"]
            )
            dlen = len(data_batch)
            return (
                f"Event analysis: {dlen} events, "
                f"{self.errors} error detected"
            )
        except Exception as e:
            raise ValueError("Error:", e)

    def filter_data(self, data_batch: List[Any],
                    criteria: Optional[str] = None) -> List[Any]:
        return super().filter_data(data_batch, criteria)

    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        return {"err": self.errors}


class StreamProcessor():
    def __init__(self) -> None:
        self.alerts = 0
        self.trans = 0

    def process_batch(self,
                      data_batch: Dict[DataStream, List[Any]]) -> List[str]:
        res = []
        for data in data_batch:
            res.append(data.process_batch(data_batch[data]))
        return res

    def filter_data(self, data_batch: Dict[DataStream, List[Any]],
                    criteria: List[str]) -> Dict[str, List[str]]:
        res = {}
        i = 0
        for data in data_batch:
            if data.__class__.__name__ != "EventStream":
                res[data.__class__.__name__] = data.filter_data(
                    data_batch[data], criteria[i]
                )
                i += 1
        return res


if __name__ == "__main__":
    print("=== CODE NEXUS - POLYMORPHIC STREAM SYSTEM ===\n")
    print("Initializing Sensor Stream...")
    try:
        sens_stream = SensorStream("SENSOR_001")
        print(f"Stream ID: {sens_stream.stream_id}, Type: Environmental Data")
        data_batch = ["temp:22.5", "humidity:65", "pressure:1013"]
        print(
            "Processing sensor batch: [temp:22.5, humidity:65, pressure:1013]"
        )
        print(sens_stream.process_batch(data_batch))
    except Exception as e:
        print(e)
    try:
        print("\nInitializing Transaction Stream...")
        trans_stream = TransactionStream("TRANS_001")
        print(f"Stream ID: {trans_stream.stream_id}, Type: Financial Data")
        data_batch = ["buy:100", "sell:150", "buy:75"]
        print(
            "Processing transaction batch: [buy:100, sell:150, buy:75]")
        print(trans_stream.process_batch(data_batch))
    except Exception as e:
        print(e)
    try:
        print("\nInitializing Event Stream...")
        event_stream = EventStream("EVENT_001")
        print(f"Stream ID: {event_stream.stream_id}, Type: System Events")
        data_batch = ["login", "error", "logout"]
        print("Processing event batch: [login, error, logout]")
        print(event_stream.process_batch(data_batch))
    except Exception as e:
        print(e)

    print("\n=== Polymorphic Stream Processing ===")
    print("Processing mixed stream types through unified interface...")
    data_batch = {SensorStream("SENSOR_001"): ["temp:15", "temp:15"],
                  TransactionStream("TRANS_001"): [
                    "buy:100000", "buy:10", "sell:100", "sell:2"
                  ],
                  EventStream("EVENT_001"): ["error", "login", "logout"]}
    print("\nBatch 1 Results:")
    try:
        results = StreamProcessor().process_batch(data_batch)
        for res in results:
            formated_output = res.replace("analysis", "data").split(",")[0]
            print(
                "-", formated_output,
                "processed" if not ("processed" in formated_output) else ""
            )
        print("\nStream filtering active: High-priority data only")
        results = StreamProcessor().filter_data(data_batch, ["15", ">1000"])
        print(
            f"Filtered results: {len(results['SensorStream'])} "
            "critical sensor alerts, "
            f"{len(results['TransactionStream'])} large transaction"
        )
    except Exception as e:
        print(e)
    print("\nAll streams processed successfully. Nexus throughput optimal.")
