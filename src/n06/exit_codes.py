"""Bảng mã thoát dùng chung cho CLI và job Spark.

Module không phụ thuộc gì ngoài thư viện chuẩn: job chạy trong image Spark import được mà không
kéo theo `n06.cli` (và các thư viện chỉ có trên host như `confluent_kafka`).
"""

from __future__ import annotations

from enum import IntEnum


class ExitCode(IntEnum):
    """Bảng mã thoát chuẩn của CLI `n06` (đặc tả Phần I mục 10, mục 12 M0)."""

    OK = 0
    CLI_USAGE_ERROR = 2
    CONFIG_ERROR = 10
    PYTHON_ENV_ERROR = 11
    RESOURCE_ERROR = 12
    DOCKER_ERROR = 13
    SERVICE_ERROR = 14
    KAFKA_DELIVERY_ERROR = 15
    CAPACITY_ERROR = 16
    WORKLOAD_UNAVAILABLE = 17
    EARLIER_AS_OF_ERROR = 18
