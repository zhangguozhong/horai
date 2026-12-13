"""检查本次构建产物和程序集边界，不读取游戏环境。"""
from pathlib import Path
import json
import sys
import zipfile

root = Path("Packages")
version = json.loads((root/"com.horai.tempo/package.json").read_text())["version"]
for name in ["kcp", "ble"]:
    manifest = json.loads((root/f"com.horai.{name}/package.json").read_text())
    assert manifest["version"] == version
    if name == "kcp":
        assert manifest["dependencies"]["com.horai.tempo"] == version
assert len(list((root/"com.horai.tempo/Runtime").rglob("*.asmdef"))) == 1
with zipfile.ZipFile(Path(sys.argv[1])/f"Horai.{version}.nupkg") as package:
    files = package.namelist()
    assert [p for p in files if p.lower().endswith(".dll")] == ["lib/netstandard2.1/Horai.dll"]
    assert all(p in {"_rels/.rels","[Content_Types].xml","README.md","Horai.nuspec",
                     "build/Horai.targets","lib/netstandard2.1/Horai.dll"}
               or p.startswith("package/services/metadata/") and p.endswith(".psmdcp")
               or p.startswith("build/Server/") and p.endswith(".cs") for p in files), files
print("Horai", version, "package boundary PASS")
