"""Select an existing JDK 21 or install the pinned Linux x64 build locally."""

import os
import shutil
import subprocess
import tarfile
import tempfile
from pathlib import Path
from urllib.error import URLError
from urllib.request import urlopen

from atlas.batch import ROOT, check_capacity, digest

URL = (
    "https://github.com/adoptium/temurin21-binaries/releases/download/"
    "jdk-21.0.13.1%2B2/OpenJDK21U-jdk_x64_linux_hotspot_21.0.13.1_2.tar.gz"
)
SHA256 = "bb8a93f9ae6e7a693b2b721e85dbeff26ae1a77447985a8d7afcdd9c7cf6222e"
LOCAL = ROOT / "temurin-21.0.13.1+2"


def compatible(home):
    java = home / "bin/java"
    if not java.is_file():
        return False
    result = subprocess.run(
        [java, "--add-modules=jdk.incubator.vector", "--list-modules"],
        capture_output=True,
        text=True,
        check=False,
    )
    return result.returncode == 0 and any(
        line.startswith("jdk.incubator.vector@21.")
        for line in result.stdout.splitlines()
    )


def install(target):
    check_capacity()
    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=target.parent) as tmp:
        archive = Path(tmp) / "jdk.tar.gz"
        print("Downloading Eclipse Temurin 21 for Spark (208 MB)", flush=True)
        with urlopen(URL, timeout=120) as response, archive.open("wb") as output:
            shutil.copyfileobj(response, output)
        if digest(archive) != SHA256:
            raise ValueError("Temurin SHA-256 mismatch. No JDK installed.")
        with tarfile.open(archive) as bundle:
            bundle.extractall(tmp, filter="data")
        home = Path(tmp) / "jdk-21.0.13.1+2"
        if not compatible(home):
            raise ValueError("Temurin failed the Java 21 vector module check")
        home.rename(target)


def java_home():
    for path in (
        os.environ.get("JAVA_HOME"),
        LOCAL,
        "/usr/lib/jvm/java-21-openjdk-amd64",
    ):
        if path and compatible(Path(path)):
            return Path(path).resolve()
    if LOCAL.exists():
        raise SystemExit(f"Invalid JDK at {LOCAL}. Set JAVA_HOME to a full JDK 21.")
    try:
        install(LOCAL)
    except URLError as exc:
        raise SystemExit(
            f"Temurin download failed ({exc}). Set JAVA_HOME to a full JDK 21 or retry online."
        ) from exc
    return LOCAL.resolve()


if __name__ == "__main__":
    print("Verified Java 21 with jdk.incubator.vector", java_home())
