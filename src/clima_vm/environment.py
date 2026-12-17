"""Resolución cerrada de destinos de Unity Catalog para CLIMA VM."""

import argparse
import re
from enum import StrEnum


class Environment(StrEnum):
    DEV = "dev"
    PROD = "prod"

    @property
    def prefix(self) -> str:
        return "dev_" if self is Environment.DEV else ""

    def table(self, layer: str, name: str) -> str:
        if layer not in ("bronze", "silver", "gold"):
            raise ValueError(f"Capa desconocida: {layer!r}")
        if not re.fullmatch("[a-z][a-z0-9_]*", name) or name.startswith("dev_"):
            raise ValueError(f"Se requiere un nombre base sin catálogo ni prefijo: {name!r}")
        return f"clima_vm.{layer}.{self.prefix}{name}"

    def model(self, name: str) -> str:
        return self.table("gold", name)

    @property
    def forecast_alias(self) -> str:
        # El challenger de v2 tiene otra firma. En dev solo puntuamos con el baseline.
        return "baseline" if self is Environment.DEV else "prod"

    @property
    def roca_alias(self) -> str:
        return "challenger" if self is Environment.DEV else "prod"

    def experiment(self, path: str) -> str:
        parent, name = path.rsplit("/", 1)
        return f"{parent}/{self.prefix}{name}"


class _Once(argparse.Action):
    def __call__(self, parser, namespace, values, option_string=None):
        if getattr(namespace, self.dest, None) is not None:
            parser.error("No se permite repetir --env")
        setattr(namespace, self.dest, values)


def add_env_argument(parser: argparse.ArgumentParser) -> None:
    parser.allow_abbrev = False
    parser.add_argument("--env", type=Environment, choices=list(Environment), required=True, action=_Once)
