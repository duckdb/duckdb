from pathlib import Path


def extension_patch_command(patch_file, patch_executable="patch", patch_options=()):
    # BSD patch can leave a zero-length file in place of a deleted file.
    with Path(patch_file).open("rb") as patch:
        if any(line.startswith((b"deleted file mode ", b"rename from ", b"+++ /dev/null")) for line in patch):
            return ["git", "apply", "--whitespace=nowarn", str(patch_file)]
    return [patch_executable, "-p1", "--forward", *patch_options, "-i", str(patch_file)]
