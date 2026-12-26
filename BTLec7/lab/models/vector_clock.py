"""Componentwise partial ordering; this class never changes replica data."""
from dataclasses import dataclass


@dataclass(frozen=True)
class VectorClock:
    values: tuple[int, ...] = (0, 0, 0)

    def __post_init__(self):
        object.__setattr__(self, "values", tuple(self.values))
        if not self.values or any(type(v) is not int or v < 0 for v in self.values):
            raise ValueError("Clock components must be nonnegative integers")

    def _check(self, other):
        if len(self.values) != len(other.values):
            raise ValueError("Vector dimensions differ")

    def dominates(self, other):
        """Return self >= other in EVERY component; equality is permitted."""
        self._check(other)
        return all(a >= b for a, b in zip(self.values, other.values))

    def precedes(self, other):
        """Strict causal precedence, with at least one strictly smaller component."""
        return other.dominates(self) and self != other

    def concurrent(self, other):
        return not self.dominates(other) and not other.dominates(self)

    def join(self, other):
        self._check(other)
        return VectorClock(tuple(max(a, b) for a, b in zip(self.values, other.values)))

    def increment(self, index):
        if not 0 <= index < len(self.values):
            raise ValueError("Invalid origin index")
        values = list(self.values)
        values[index] += 1
        return VectorClock(tuple(values))

    def __str__(self):
        return str(self.values)
