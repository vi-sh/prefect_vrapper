"""
Custom exceptions for timeout decorator.
"""


class TimeoutError(Exception):
    """
    Raised when a Prefect flow or task exceeds its timeout limit.
    """
    
    def __init__(self, timeout_seconds: int, function_name: str):
        self.timeout_seconds = timeout_seconds
        self.function_name = function_name
        super().__init__(
            f"Function '{function_name}' exceeded timeout of {timeout_seconds} seconds"
        )


class TimeoutCancellationError(Exception):
    """
    Raised when a timeout causes flow/task cancellation.
    """
    
    def __init__(self, timeout_seconds: int, function_name: str):
        self.timeout_seconds = timeout_seconds
        self.function_name = function_name
        super().__init__(
            f"Function '{function_name}' was cancelled after exceeding timeout of {timeout_seconds} seconds"
        )
