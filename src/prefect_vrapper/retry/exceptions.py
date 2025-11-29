"""
Custom exceptions for retry decorator.
"""


class MaxRetriesExceeded(Exception):
    """
    Raised when all retry attempts are exhausted.
    """
    
    def __init__(self, attempts: int, function_name: str, last_exception: Exception):
        self.attempts = attempts
        self.function_name = function_name
        self.last_exception = last_exception
        super().__init__(
            f"Function '{function_name}' failed after {attempts} attempts. "
            f"Last error: {type(last_exception).__name__}: {last_exception}"
        )
