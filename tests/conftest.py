import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from dmverity_runtime import IntegrityService, ServiceConfig, SimulatedBlockDevice


def make_device(blocks=64, block_size=256, service_cost=0.0):
    device = SimulatedBlockDevice(
        blocks=blocks, block_size=block_size, service_cost=service_cost
    )
    for block in range(blocks):
        device.write(block, bytes([block % 256]) * block_size)
    return device


def make_service(**config_kwargs):
    return IntegrityService(ServiceConfig(**config_kwargs))


def make_active_service(volume="v1", blocks=64, block_size=256, **config_kwargs):
    service = make_service(**config_kwargs)
    device = make_device(blocks, block_size)
    service.attach(volume, device)
    assert service.wait_until_active(volume, timeout=5)
    return service, device
