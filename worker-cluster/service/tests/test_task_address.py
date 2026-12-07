"""Tests for how a worker finds its own address for the placement table."""

import pytest

from app.task_address import own_address

METADATA_URI = "http://169.254.170.2/v4/abc"


def test_explicit_address_wins():
    env = {"WORKER_ADDR": "worker:8080", "ECS_CONTAINER_METADATA_URI_V4": METADATA_URI}
    assert own_address(8080, env=env, fetch_json=pytest.fail) == "worker:8080"


def test_ecs_metadata_gives_private_ip():
    metadata = {"Networks": [{"NetworkMode": "awsvpc", "IPv4Addresses": ["10.0.0.12"]}]}
    env = {"ECS_CONTAINER_METADATA_URI_V4": METADATA_URI}
    assert own_address(8080, env=env, fetch_json=lambda uri: metadata) == "10.0.0.12:8080"


def test_on_ecs_without_an_address_fails_at_startup():
    env = {"ECS_CONTAINER_METADATA_URI_V4": METADATA_URI}
    with pytest.raises(RuntimeError):
        own_address(8080, env=env, fetch_json=lambda uri: {"Networks": []})


def test_off_ecs_is_none():
    assert own_address(8080, env={}) is None
