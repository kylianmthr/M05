from abc import ABC, abstractmethod
from typing import Any


class DataProcessor(ABC):
    @abstractmethod
    def process(self, data: Any) -> str:
        pass

    @abstractmethod
    def validate(self, data: Any) -> str:
        pass

    def format_output(self, result: str) -> str:
        return f"Output: {result}"


class NumericProcessor(DataProcessor):
    def process(self, data: Any) -> str:
        summ = sum(data)
        avg = sum(data)/len(data)
        d_len = len(data)
        return f"Processed {d_len} numeric values, sum={summ}, avg={avg:.1f}"

    def validate(self, data: Any) -> str:
        if not (isinstance(data, list)):
            return "Numeric data rejected"
        for nbr in data:
            if not (isinstance(nbr, int)):
                return "Numeric data rejected"
        return "Numeric data verified"

    def format_output(self, result: str) -> str:
        return super().format_output(result)


class TextProcessor(DataProcessor):
    def process(self, data: Any) -> str:
        d_len = len(data)
        w = len(data.split(' '))
        return f"Processed text: {d_len} characters, {w} words"

    def validate(self, data: Any) -> str:
        if isinstance(data, str):
            return "Text data verified"
        return "Text data rejected"

    def format_output(self, result: str) -> str:
        return super().format_output(result)


class LogProcessor(DataProcessor):
    def process(self, data: Any) -> str:
        words = data.split(" ")
        if words[0] == "ERROR:":
            return f"[ALERT] ERROR level detected: {' '.join(words[1:])}"
        else:
            return f"[INFO] INFO level detected: {' '.join(words[0:])}"

    def validate(self, data: Any) -> str:
        if isinstance(data, str):
            return "Log entry verified"
        return "Log entry rejected"

    def format_output(self, result: str) -> str:
        return super().format_output(result)


if __name__ == "__main__":
    print("=== CODE NEXUS - DATA PROCESSOR FOUNDATION ===\n")
    print("Initializing Numeric Processor...")
    num = [1, 2, 3, 4, 5]
    print("Processing data:", num)
    try:
        if ("verified" in NumericProcessor().validate(num)):
            print("Validation:", NumericProcessor().validate(num))
            print(NumericProcessor().format_output(
                NumericProcessor().process(num)))
        else:
            raise ValueError("Rejected")
    except ValueError as e:
        print(e)
    print("\nInitializing Text Processor...")
    text = "Hello Nexus World"
    print(f"Processing data: \"{text}\"")
    try:
        if ("verified" in TextProcessor().validate(text)):
            print("Validation:", TextProcessor().validate(text))
            print(TextProcessor().format_output(TextProcessor().process(text)))
        else:
            raise ValueError("Rejected")
    except ValueError as e:
        print(e)
    print("\nInitializing Log Processor...")
    log = "ERROR: Connection timeout"
    print(f"Processing data: \"{log}\"")
    try:
        if ("verified" in LogProcessor().validate(log)):
            print("Validation:", LogProcessor().validate(log))
            print(LogProcessor().format_output(LogProcessor().process(log)))
        else:
            raise ValueError("Rejected")
    except ValueError as e:
        print(e)
    print("\n=== Polymorphic Processing Demo ===")
    print("Processing multiple data types through same interface...")
    i = 1
    data: dict[DataProcessor, Any] = {
        NumericProcessor(): [2, 2, 2],
        TextProcessor(): "phrase avc12",
        LogProcessor(): "System ready"
    }
    for processor in data:
        print(f"Result {i}: {processor.process(data[processor])}")
        i += 1
    print("\nFoundation system online. Nexus ready for advenced streams.")
