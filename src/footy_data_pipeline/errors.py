class PipelineError(Exception):
    """A validation or input problem that must stop the run. Carries every problem found."""

    def __init__(self, problems: str | list[str]):
        self.problems = [problems] if isinstance(problems, str) else list(problems)
        super().__init__("\n".join(self.problems))

    @staticmethod
    def raise_if(problems: list[str], heading: str | None = None) -> None:
        if problems:
            raise PipelineError(([heading] if heading else []) + [f"  - {p}" for p in problems])


MAX_EXAMPLES = 5


def examples(items) -> str:
    """A short list for an error message: the first few items, then how many more."""
    items = list(items)
    more = f" (+{len(items) - MAX_EXAMPLES} more)" if len(items) > MAX_EXAMPLES else ""
    return ", ".join(str(i) for i in items[:MAX_EXAMPLES]) + more
