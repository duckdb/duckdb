import importlib.metadata
import subprocess
import sys

CLANG_FORMAT_VERSION = '23.1.5'
FORMAT_REQUIREMENTS = {
    'black': '24.*',
    'cmake-format': None,
    'clang_format': CLANG_FORMAT_VERSION,
    'ruamel.yaml': '0.18.16',
    'mdformat': '0.7.22',
    'typos': '1.45.1',
}


def missing_requirements():
    missing = []
    for package, required in FORMAT_REQUIREMENTS.items():
        requirement = package if required is None else f'{package}=={required}'
        try:
            installed = importlib.metadata.version(package)
        except importlib.metadata.PackageNotFoundError:
            missing.append(requirement)
            continue
        if required is None:
            continue
        matches = installed.startswith(required[:-1]) if required.endswith('.*') else installed == required
        if not matches:
            missing.append(requirement)
    return missing


if __name__ == '__main__':
    requirements = missing_requirements()
    if requirements:
        subprocess.check_call([sys.executable, '-m', 'pip', 'install', *requirements])
