
"""
New concepts:
abc allows us to use an abstractmethod decorator, which ensures that all child classes have decorated
methods of its parent class overriden, otherwise TypeError.

typing module allows for more specific type hints allowing you to document your code.
Examples:
x: Any -> x could be anything
x: List[int] -> x is a list of integers
x: Dict[str, str] -> x is a dictionary with strings as keys and values
x: Optional[bool] -> x can be bool or nothing
Same thing:
x: str | int -> x has to be one or the other (newer, preferred)
x: Union[str, int] -> x has to be one or the other (older)
"""

from typing import Any, List, Dict, Union, Optional  # noqa: F401
from abc import ABC, abstractmethod


class DataProcessor(ABC):

    @abstractmethod
    def process(self, data: Any) -> str:
        pass

    @abstractmethod
    def validate(self, data: Any) -> bool:
        pass

    def format_output(self, result: str) -> str:
        return f"Output: {result}"


class NumericProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if (isinstance(data, list) and
                all(isinstance(x, (int, float)) for x in data)):
            print("Validation: Numeric data verified")
            return True
        print("Validation: Numeric data NOT verified")
        return False

    def process(self, data: Any) -> str:
        try:
            if not self.validate(data):
                raise Exception("Invalid data signature detected.")
            total = sum(data)
            avg = total / len(data) if data else 0
            return self.format_output(f"Processed {len(data)} "
                                      f"numeric values, sum={total}, "
                                      f"avg={avg}")
        except Exception as e:
            return f"Error: {e}"


class TextProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if isinstance(data, str):
            print("Validation: Text data verified")
            return True
        print("Validation: Text data NOT verified")
        return False

    def process(self, data: Any) -> str:
        try:
            if self.validate(data):
                return self.format_output(f"Processed text: {len(data)} "
                                          f"characters, {len(data.split())} "
                                          "words")
        except Exception as e:
            return f"Error: {e}"


class LogProcessor(DataProcessor):
    def validate(self, data: Any) -> bool:
        if isinstance(data, str):
            print("Validation: Log entry verified")
            return True
        print("Validation: Log entry NOT verified")
        return False

    def process(self, data: Any) -> str:
        try:
            if not self.validate(data):
                return "Validation: Log entry failed"
            level = "UNKNOWN"
            if "ERROR" in data:
                level = "ERROR"
            elif "INFO" in data:
                level = "INFO"
            clean_msg = data.split(":", 1)[-1].strip()
            result = f"{level} level detected: {clean_msg}"
            return self.format_output(result)
        except Exception as e:
            return f"Error: {e}"

    def format_output(self, result: str) -> str:
        return super().format_output(f"[ALERT]: {result}")


print("=== CODE NEXUS - DATA PROCESSOR FOUNDATION ===")

print("\nInitializing Numeric Processor...")
numbers = [None]
print(f"Processing data: {numbers}")
numeric_proc = NumericProcessor()
print(numeric_proc.process(numbers))

print("\nInitializing Text Processor...")
text = "Hello Nexus World"
print(f"Processing data: \"{text}\"")
text_proc = TextProcessor()
print(text_proc.process(text))

print("\nInitializing Log Processor...")
log = "ERROR: Connection timeout"
print(f"Processing data: \"{log}\"")
log_proc = LogProcessor()
print(log_proc.process(log))

print("\n=== Polymorphic Processing Demo ===")
print("Processing multiple data types through same interface...")
processors = [NumericProcessor(), TextProcessor(), LogProcessor()]
data_samples = [[1, 2, 3], "Nexus Matrix", "INFO: System Ready"]
counter = 1
for proc, data in zip(processors, data_samples):
    print(f"\nResult {counter}:")
    print(proc.process(data))
    counter += 1

print("\nFoundation systems online. Nexus ready for advanced streams.")
