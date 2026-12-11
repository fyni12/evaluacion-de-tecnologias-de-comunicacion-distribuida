import argparse
import os
import platform
import shutil
import subprocess
import sys
from pathlib import Path
from grpc_tools import protoc

BASE_DIR = Path(__file__).resolve().parent
PROTO_DIR = BASE_DIR.parent / "proto"
PROTO_OUT_DIR = BASE_DIR / "src" / "communications" / "gRPC"
IDL_DIR = BASE_DIR.parent / "idl"
IDL_OUT_DIR = BASE_DIR / "src" / "communications" / "cyclonedds"


def generate_proto() -> None:
    """Genera los stubs Python y gRPC a partir de los archivos .proto."""
    PROTO_OUT_DIR.mkdir(parents=True, exist_ok=True)
    proto_files = sorted(PROTO_DIR.glob("*.proto"))
    if not proto_files:
        print(f"[proto] No se encontraron archivos .proto en {PROTO_DIR}")
        return

    for proto_file in proto_files:
        rc = protoc.main([
            "",
            f"-I{PROTO_DIR}",
            f"--python_out={PROTO_OUT_DIR}",
            f"--grpc_python_out={PROTO_OUT_DIR}",
            f"--pyi_out={PROTO_OUT_DIR}",
            str(proto_file),
        ])
        if rc != 0:
            raise RuntimeError(f"Error compilando {proto_file} (código {rc})")
        print(f"[proto] Generado: {proto_file.name} -> {PROTO_OUT_DIR}")


def _resolve_idlc() -> tuple[str, str, dict[str, str]]:
    """Resuelve el binario idlc, el backend Python (_idlpy) y el entorno requerido."""
    import cyclonedds
    from cyclonedds.__idlc__ import idlpy_path
    from cyclonedds.__library__ import library_path

    pkg_dir = Path(cyclonedds.__file__).resolve().parent
    idlc_name = "idlc.exe" if platform.system() == "Windows" else "idlc"
    idlc_bin = pkg_dir / ".libs" / idlc_name
    if not idlc_bin.exists():
        which_idlc = shutil.which("idlc")
        if not which_idlc:
            raise FileNotFoundError("No se encontró el ejecutable 'idlc' de CycloneDDS.")
        idlc_cmd = which_idlc
    else:
        idlc_cmd = str(idlc_bin)

    env = os.environ.copy()
    lib_dir = str(library_path.parent)
    system = platform.system()
    if system == "Windows":
        env["PATH"] = f"{lib_dir};{env.get('PATH', '')}"
    elif system == "Darwin":
        env["DYLD_LIBRARY_PATH"] = f"{lib_dir}:{env.get('DYLD_LIBRARY_PATH', '')}"
    else:
        env["LD_LIBRARY_PATH"] = f"{lib_dir}:{env.get('LD_LIBRARY_PATH', '')}"

    return idlc_cmd, str(idlpy_path), env


def generate_idl() -> None:
    """Genera las dataclasses Python de CycloneDDS a partir de los archivos .idl."""
    IDL_OUT_DIR.mkdir(parents=True, exist_ok=True)
    idl_files = sorted(IDL_DIR.glob("*.idl"))
    if not idl_files:
        print(f"[idl] No se encontraron archivos .idl en {IDL_DIR}")
        return

    idlc_cmd, idlpy_path, env = _resolve_idlc()
    for idl_file in idl_files:
        result = subprocess.run(
            [
                idlc_cmd,
                "-l",
                idlpy_path,
                "-I",
                str(IDL_DIR.resolve()),
                str(idl_file.resolve()),
            ],
            cwd=IDL_OUT_DIR,
            env=env,
        )
        if result.returncode != 0:
            raise RuntimeError(f"Error compilando {idl_file} (código {result.returncode})")
        print(f"[idl] Generado: {idl_file.name} -> {IDL_OUT_DIR}")


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Genera código Python a partir de definiciones proto e idl."
    )
    parser.add_argument(
        "targets",
        nargs="*",
        choices=["proto", "idl"],
        default=["proto", "idl"],
        help="Tipos a generar: 'proto', 'idl' o ambos (por defecto genera ambos).",
    )
    args = parser.parse_args()

    selected = list(dict.fromkeys(args.targets))
    if "proto" in selected:
        generate_proto()
    if "idl" in selected:
        generate_idl()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"Error: {exc}", file=sys.stderr)
        sys.exit(1)