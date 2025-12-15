class ScrubberStrategy:
    """
    Minimal base class for all scrubbers.
    Purpose:
    --------
    - Provides a consistent `.post(text=...)` API signature.
    - Allows all scrubbers to inherit from one place.
    Every scrubber class should override `.post()`.
    """

    def post(self, *, text: str) -> str:
        """Scrub the input text. Must be overridden by subclasses."""
        raise NotImplementedError("Scrubber must implement .post(text=...)")
