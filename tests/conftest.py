"""Shared pytest fixtures and Hypothesis profiles."""

from hypothesis import HealthCheck, settings

# CI profile: more examples for thorough testing
settings.register_profile("ci", max_examples=200)

# Local development profile: fewer examples for fast iteration
settings.register_profile("dev", max_examples=50, suppress_health_check=[HealthCheck.too_slow])

# Default to dev profile
settings.load_profile("dev")
