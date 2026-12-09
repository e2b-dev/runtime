from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
CONFIGS = sorted((ROOT / "configs").glob("**/*.config"))


def config_id(config):
    return str(config.relative_to(ROOT))


def test_configs_found():
    assert CONFIGS


@pytest.mark.parametrize("config", CONFIGS, ids=config_id)
def test_vsock_reaches_only_the_host(config):
    """The host reaches envd over virtio-vsock, so the driver is built in.
    Loopback stays off, built in or as a module: it would let processes in
    the guest connect to the guest's own vsock listeners. The guest is never a
    vsock host, so vhost-vsock stays off too."""
    lines = config.read_text(encoding="utf-8").splitlines()
    assert "CONFIG_VIRTIO_VSOCKETS=y" in lines
    for symbol in ("CONFIG_VSOCKETS_LOOPBACK", "CONFIG_VHOST_VSOCK"):
        assert not [line for line in lines if line.startswith(symbol + "=")], symbol
