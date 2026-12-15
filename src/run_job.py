"""Ejecuta los módulos sincronizados del bundle igual que python -m, sin instalar un wheel."""

import runpy
import sys
from pathlib import Path


def main():
    # Serverless no garantiza el directorio de trabajo ni la presencia de __file__.
    src, module, *arguments = sys.argv[1:]
    if not Path(src).is_absolute() or not module.startswith("clima_vm."):
        raise ValueError("Se requiere la ruta absoluta de src y un módulo de clima_vm")
    sys.path.insert(0, src)
    sys.argv = [module, *arguments]
    runpy.run_module(module, run_name="__main__", alter_sys=True)


if __name__ == "__main__":
    main()
