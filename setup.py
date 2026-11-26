"""Opt-in C++ build; portable Python installs do not require a compiler."""
import os
import sys
from setuptools import setup

extensions = []
commands = {}
if os.environ.get("DATA_PLATFORM_BUILD_CPP") == "1":
    from pybind11.setup_helpers import Pybind11Extension, build_ext
    extensions = [Pybind11Extension("realtime.compute._native", ["native/compute.cpp"], cxx_std=20,
                                   extra_compile_args=["/utf-8"] if sys.platform == "win32" else [])]
    commands = {"build_ext": build_ext}
setup(ext_modules=extensions, cmdclass=commands)
