"""Known-bug tests, all strict xfail. When fixed → XPASS → review."""

import asyncio
import time

import pytest

from suze.management.protocol import Trigger
from suze.management.scheduler import Scheduler
