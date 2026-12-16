"""Build portable release archives from a clean checkout using Go and Python 3."""
import hashlib
import os
from pathlib import Path
import subprocess
import tempfile
import zipfile


def read(*args, env=None):
    return subprocess.check_output(args, text=True, env=env).strip()


def notices(env):
    root = Path(read("go", "env", "GOROOT"))
    texts = ["Go\n" + (root / "LICENSE").read_text(encoding="utf-8")]
    template = "{{with .Module}}{{if not .Main}}{{.Path}}\t{{.Version}}\t{{.Dir}}{{end}}{{end}}"
    for line in sorted(set(read("go", "list", "-deps", "-f", template, ".", env=env).splitlines())):
        if line:
            name, version, folder = line.split("\t")
            texts.append(f"{name} {version}\n" + (Path(folder) / "LICENSE").read_text(encoding="utf-8"))
    return "\n\n".join(texts).encode()


def archive(target, system, arch, revision, docs):
    env = dict(os.environ, CGO_ENABLED="0", GOOS=system, GOARCH=arch, GOWORK="off")
    name = "cashtag-verifier" + (".exe" if system == "windows" else "")
    with tempfile.TemporaryDirectory() as tmp:
        exe = Path(tmp) / name
        subprocess.run(["go", "build", "-mod=readonly", "-trimpath", "-buildvcs=false",
                        "-ldflags", f"-s -w -X main.revision={revision}", "-o", exe, "."],
                       env=env, check=True)
        files = {name: exe.read_bytes(), "THIRD_PARTY.txt": notices(env), **docs}
    with zipfile.ZipFile(target, "w") as z:
        for path, data in files.items():
            info = zipfile.ZipInfo(path)
            info.create_system = 3
            info.external_attr = (0o100755 if path == name else 0o100644) << 16
            z.writestr(info, data, compress_type=zipfile.ZIP_DEFLATED)


def main():
    os.chdir(Path(__file__).resolve().parents[1])
    if read("git", "status", "--porcelain"):
        raise SystemExit("Build from a clean checkout")
    revision = read("git", "rev-parse", "HEAD")
    version = read("go", "run", ".", "version").split()[1]
    docs = {p: Path(p).read_bytes() for p in ("README.md", "INTEGRATION.md", "research.md",
            "RELEASE.md", "ops/alerts.yml", "ops/alerts_test.yml", "Dockerfile", ".dockerignore")}
    checks = []
    dist = Path("dist")
    dist.mkdir(exist_ok=True)
    for system, arch in [("linux", "amd64"), ("linux", "arm64"), ("windows", "amd64")]:
        target = dist / f"cashtag-verifier-{version}-{system}-{arch}.zip"
        archive(target, system, arch, revision, docs)
        checks.append(f"{hashlib.sha256(target.read_bytes()).hexdigest()}  {target.name}\n")
    (dist / "SHA256SUMS").write_bytes("".join(checks).encode())


if __name__ == "__main__":
    main()
