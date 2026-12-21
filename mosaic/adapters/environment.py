"""Separate opt-in user settings from launcher controls and credentials."""

_PROTECTED = {
    "HOME",
    "PATH",
    "BASH_ENV",
    "ENV",
    "SHELLOPTS",
    "NODE_OPTIONS",
    "NODE_PATH",
    "TMPDIR",
    "TMP",
    "TEMP",
}


def user_settings(env):
    # The daemon has already selected names using AgentSpec.env_allowlist.
    # Do not let a runtime override our MCP endpoint, executable or credentials.
    return {
        key: val
        for key, val in env.items()
        if key not in _PROTECTED
        and not key.startswith(
            (
                "MOSAIC_",
                "LD_",
                "DYLD_",
                "PYTHON",
                "CODEX_",
                "DSH_",
                "DEEPSEEK_",
                "OPENAI_",
            )
        )
    }
