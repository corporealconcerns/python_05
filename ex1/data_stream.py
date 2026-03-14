"""
Method overriding
typing module


"""

from typing import Any, List, Dict, Union, Optional
from abc import ABC, abstractmethod


class DataStream(ABC):
    def __init__(self, stream_id: str, data_type: str = "unknown") -> None:
        self.stream_id = stream_id
        self.data_type = data_type

    def __repr__(self) -> str:
        return f"Stream ID: {self.stream_id}, Type: {self.data_type}"

    @abstractmethod
    def process_batch(self, data_batch: List[Any]) -> str:
        """ Process a batch of data. """
        pass

    @abstractmethod
    def filter_data(self, data_batch: List[Any],
                    criteria: Optional[str] = None) -> List[Any]:
        """ Filter data based on criteria. """
        pass

    @abstractmethod
    def get_stats(self) -> Dict[str, Union[str, int, float]]:
        """ Return stream stats. """
        pass


class StreamProcessor():
    """ Can handle any DataStream subtype. """
    def __init__(self) -> None:
        self.streams: List[DataStream] = []

    def add_stream(self, stream: DataStream) -> None:
        self.streams.append(stream)

    def proccess_all(self, batches: Dict[str, Any]) -> None:
        print("Processing mixed stream types through unified interface...\n")
        for stream in self.streams:
            data = batches.get(stream.stream_id)
            if data:
                stream.process_batch(data)
                print(f"- {stream.get_stats()}")

    def filter_all(self, batches: Dict[str, Any],
                   criteria: Optional[str] = None) -> Dict[str, Any]:
        filtered_results = {}
        for stream in self.streams:
            data = batches.get(stream.stream_id)
            if data:
                result = stream.filter_data(data, criteria)
                if result:
                    filtered_results[stream.stream_id] = result
        return filtered_results


class SensorStream(DataStream):
    def __init__(self, stream_id: str, data_type: str = "unknown") -> None:
        super().__init__(stream_id, data_type)
        self.reading_count = 0
        self.avg_temp = 0.0

    def process_batch(self, data_batch: Dict[str, Any]) -> str:
        self.reading_count = len(data_batch)
        if "temp" in data_batch:
            self.avg_temp = data_batch['temp']
        return f"Processing sensor batch: {data_batch}"

    def get_stats(self) -> str:
        count = self.reading_count
        temp = self.avg_temp
        return f"Sensor analysis: {count} readings processed, avg temp: {temp}"

    def filter_data(self, data_batch: Any,
                    criteria: Optional[str] = None) -> List[Any]:
        items = data_batch if isinstance(data_batch, list) else [data_batch]
        if criteria == "high priority":
            results = []
            humidity_check = [item['humidity'] for item in items
                              if isinstance(item, dict) and
                              item.get("humidity", 0) >= 65]
            temp_check = [item['temp'] for item in items
                          if isinstance(item, dict) and
                          item.get("temp", 0) > 20]
            if temp_check:
                results.append(temp_check)
            if humidity_check:
                results.append(humidity_check)
            return results
        return items


class TransactionStream(DataStream):
    def __init__(self, stream_id: str, data_type: str = "unknown") -> None:
        super().__init__(stream_id, data_type)
        self.reading_count = 0
        self.net_flow = 0

    def process_batch(self, data_batch: List[Any]) -> str:
        transformed_data = []
        self.reading_count = len(data_batch)
        self.net_flow = 0
        for item in data_batch:
            try:
                action, amount_str = item.split(":")
                amount = int(amount_str)
                if action == "buy":
                    self.net_flow += amount
                elif action == "sell":
                    self.net_flow -= amount
                transformed_data.append({"action": action, "amount": amount})
            except (ValueError, TypeError):
                continue
        self.reading_count = len(transformed_data)
        return f"Processing transaction batch: {data_batch}"

    def get_stats(self) -> str:
        sign = "+" if self.net_flow > 0 else ""
        net = f"{sign}{self.net_flow}"
        count = self.reading_count
        s = f"Transaction analysis: {count} operations, net flow: {net} units"
        return s

    def filter_data(self, data_batch: List[str],
                    criteria: Optional[str] = None) -> List[str]:
        if criteria == "high priority":
            high_value = []
            for item in data_batch:
                try:
                    _, amount_str = item.split(":")
                    if int(amount_str) > 100:
                        high_value.append(item)
                except ValueError:
                    continue
            return high_value
        return data_batch


class EventStream(DataStream):
    def __init__(self, stream_id: str, data_type: str = "unknown") -> None:
        super().__init__(stream_id, data_type)
        self.reading_count = 0
        self.error_count = 0

    def process_batch(self, data_batch: List[str]) -> str:
        self.reading_count = len(data_batch)
        self.error_count = data_batch.count('error')
        return f"Processing event batch: {data_batch}"

    def get_stats(self) -> str:
        count = self.reading_count
        err = self.error_count
        return f"Event analysis: {count} events, {err} error detected"

    def filter_data(self, data_batch: List[Any],
                    criteria: Optional[str] = None) -> List[str]:
        if criteria == "high priority":
            critical = [item for item in data_batch if item == "catastrophy"]
            return critical
        return data_batch


print("=== CODE NEXUS - POLYMORPHIC STREAM SYSTEM ===")

print("\nInitializing Sensor Stream...")
sensor = SensorStream("SENSO_R01", "Environamental Data")
print(sensor)
sensor_batch = {"temp": 22.5, "humidity": 65, "pressure": 1013}
print(sensor.process_batch(sensor_batch))
print(sensor.get_stats())

print("\nInitializing Transaction Stream...")
transaction = TransactionStream("TRANS_001", "Financial Data")
print(transaction)
transaction_batch = ['buy:100', 'sell:150', 'buy:75']
print(transaction.process_batch(transaction_batch))
print(transaction.get_stats())

print("\nInitializing Event Stream...")
event = EventStream("EVENT_001", "System Events")
print(event)
events_batch: List[str] = ["login", "error", "logout"]
print(event.process_batch(events_batch))
print(event.get_stats())

print("\n=== Polymorphic Processing Demo ===")
nexus = StreamProcessor()
nexus.add_stream(SensorStream("SENSOR_001", "Environmental Data"))
nexus.add_stream(TransactionStream("TRANS_001", "Financial Data"))
nexus.add_stream(EventStream("EVENT_001", "System Events"))

mixed_data = {
    "SENSOR_001": {"temp": 22.5, "humidity": 65},
    "TRANS_001": ["buy:100", "sell:150"],
    "EVENT_001": ["login", "error", "logout"]
}
nexus.proccess_all(mixed_data)

print("\nStream filtering active: High-priority data only")
filtered = nexus.filter_all(mixed_data, "high priority")
sensor_alert = len(filtered.get('SENSOR_001', []))
high_value = len(filtered.get('TRANS_001', []))
print(f"Filtered results: {sensor_alert} critical sensor alerts, "
      f"{high_value} large transaction")

print("\nFoundation systems online. Nexus ready for advanced streams.")
