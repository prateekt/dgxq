"""Named sets of options for a common kind of job, so an agent does not hand-write the same steps each time.

A preset fills only the options the caller left unset: an explicit flag always wins. A preset never names a directory,
because the directory differs per machine and per checkout: give that with --cwd or --checkout.
"""

from __future__ import annotations

PRESETS = {
    "privacy": {
        "needs_stack": "docker-compose.privacy.yaml",
        "stack_project": "plato-privacy",
        "stack_wait": 900.0,
        "summary": "the Akube privacy stack: docker-compose.privacy.yaml as project plato-privacy, wait up to 900s "
                   "for healthy, taken down after if dgxq started it, container logs saved. A partial stack is "
                   "refused by default; recover with `dgxq stacks recreate plato-privacy` or submit with "
                   "`--stack-recreate` (NVML/CPU-fallback refusal means the same recreate path)",
    },
}


def apply(args) -> list[str]:
    """Fill the unset stack options of `args` from the chosen preset. Returns the names it filled, for the output."""
    name = getattr(args, "preset", None)
    if not name:
        return []
    preset = PRESETS.get(name)
    if preset is None:
        raise ValueError(f"unknown preset {name!r} (known: {', '.join(sorted(PRESETS))})")
    explicit_stack = getattr(args, "needs_stack", None)
    # An explicit --needs-stack that is not the preset's compose must not inherit the preset project.
    if (explicit_stack is not None and explicit_stack != preset.get("needs_stack")
            and getattr(args, "stack_project", None) is None):
        raise ValueError(
            f"--preset {name} uses compose {preset.get('needs_stack')!r} as project "
            f"{preset.get('stack_project')!r}; with a different --needs-stack pass "
            f"--stack-project NAME explicitly")
    filled = []
    for field in ("needs_stack", "stack_project", "stack_wait"):
        if getattr(args, field, None) is None:
            setattr(args, field, preset[field])
            filled.append(field.replace("_", "-"))
    return filled
