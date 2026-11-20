from pathlib import Path
from grpc_tools import protoc

proto_dir = Path("../proto")
out_dir = Path("./src/communications/gRPC/")

for proto_file in proto_dir.glob("*.proto"):
    protoc.main([
        "",
        f"-I{proto_dir}",
        f"--python_out={out_dir}",
        f"--grpc_python_out={out_dir}",
        f"--pyi_out={out_dir}",
        str(proto_file),
    ])