#!/usr/bin/env python3
"""Generate the deterministic CoreML workload model used by CoreAIProbe."""

from pathlib import Path

import coremltools as ct
from coremltools.models import datatypes
from coremltools.models.neural_network import NeuralNetworkBuilder
import numpy as np

out = Path(__file__).with_name("CoreAIProbe.mlmodel")
rng = np.random.default_rng(7)
builder = NeuralNetworkBuilder(
    [("x", datatypes.Array(256))],
    [("y", datatypes.Array(32))],
)
previous = "x"
channels = 256
for index in range(6):
    weights = rng.normal(0, 0.03, (256, channels)).astype(np.float32)
    name = f"fc{index}"
    builder.add_inner_product(
        name,
        weights,
        np.zeros(256, dtype=np.float32),
        channels,
        256,
        True,
        input_name=previous,
        output_name=name,
    )
    builder.add_activation(f"relu{index}", "RELU", name, f"a{index}")
    previous = f"a{index}"
    channels = 256
weights = rng.normal(0, 0.03, (32, channels)).astype(np.float32)
builder.add_inner_product(
    "out",
    weights,
    np.zeros(32, dtype=np.float32),
    channels,
    32,
    True,
    input_name=previous,
    output_name="y",
)
ct.models.MLModel(builder.spec).save(out)
print(out)
