from src import config

_DESCRIPTIONS = {
    13: "Graphics Engine Exception (application fault)",
    31: "GPU memory page fault (MMU)",
    32: "Invalid or corrupted push buffer stream",
    43: "GPU stopped processing (application)",
    45: "Preemptive cleanup, due to previous errors",
    48: "Double Bit ECC Error (DBE)",
    61: "Internal micro-controller breakpoint/warning",
    62: "Internal micro-controller halt",
    63: "ECC page retirement or row remapping recording event",
    64: "ECC page retirement or row remapper recording failure",
    68: "NVDEC0 Exception",
    69: "Graphics Engine class error",
    74: "NVLink Error",
    79: "GPU has fallen off the bus",
    92: "High single-bit ECC error rate",
    94: "Contained ECC error",
    95: "Uncontained ECC error",
    119: "GSP RPC Timeout",
    120: "GSP Error",
}


def is_fatal(code: int) -> bool:
    return int(code) in config.RULE_GPU_XID_FATAL_CODES


def is_warning(code: int) -> bool:
    return int(code) in config.RULE_GPU_XID_WARNING_CODES


def grade(code: int) -> str:
    code = int(code)
    if code <= 0:
        return "none"
    if is_fatal(code):
        return "fatal"
    return "warning" if is_warning(code) else "unlisted"


def describe(code: int) -> str:
    code = int(code)
    return f"Xid {code}: {_DESCRIPTIONS.get(code, 'see NVIDIA Xid catalog')}"
