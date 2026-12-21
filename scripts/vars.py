import os

import toml


def get_package_name() -> str:
    with open("pyproject.toml", "r") as file:
        pyproject_data = toml.load(file)
    pkg_name = pyproject_data["project"]["name"]
    assert isinstance(pkg_name, str)
    return pkg_name


def get_git_branch() -> str:
    return os.popen("git branch --show-current").read().strip()
